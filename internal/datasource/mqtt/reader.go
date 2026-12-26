// Package mqtt reads values from the topics of an MQTT v5 broker: every message is one
// reading of the points of its topic.
package mqtt

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/rs/zerolog"

	"github.com/dombyte/datalogger/internal/clock"
	"github.com/dombyte/datalogger/internal/datasource"
	"github.com/dombyte/datalogger/internal/datasource/payload"
	"github.com/dombyte/datalogger/internal/datasource/poll"
)

const (
	// maxPayloadSize bounds a message, like the body of an HTTP response.
	maxPayloadSize = 10 << 20

	// doNotSendRetained is the MQTT v5 retain handling that skips retained messages.
	doNotSendRetained = 2

	// reasonCodeFailure is the first MQTT v5 reason code that reports an error.
	reasonCodeFailure = 0x80

	// stableAfter is how long a connection without a message must last to end the run
	// of failures; a broker that drops every connection at once keeps backing off.
	stableAfter = 30 * time.Second
)

var (
	// ErrMissingDependency is returned by New when a required dependency is missing.
	ErrMissingDependency = errors.New("mqtt: missing dependency")

	// ErrInvalidSettings is returned by New for settings the reader cannot work with.
	ErrInvalidSettings = errors.New("mqtt: invalid settings")

	// errSubscriptionRejected fails a session in which the broker accepted no topic.
	errSubscriptionRejected = errors.New("broker rejected the subscription")

	// errConnectionLost ends a session whose connection broke.
	errConnectionLost = errors.New("connection lost")
)

// Settings configures a Reader.
type Settings struct {
	Name   string
	Points []Point
}

// Point is one value taken from the messages of a topic: the value at JSONPath, or the
// whole payload without one.
type Point struct {
	payload.Point
	Topic string // without wildcards
}

// Deps are the dependencies of a Reader; all are required.
type Deps struct {
	Settings Settings
	Dialer   Dialer
	Clock    clock.Clock
	Log      zerolog.Logger
	Report   func(error) // nil after subscribing, else why the connection failed
}

// Reader subscribes to the topics of one device and reconnects when the connection is
// lost.
type Reader struct {
	name   string
	dialer Dialer
	clock  clock.Clock
	logger zerolog.Logger
	report func(error)

	parsers  map[string][]*payload.Parser // by topic
	invalid  map[*payload.Parser]bool     // parsers that could not read their last message
	failures poll.Failures
}

// message is a received message with its receive time.
type message struct {
	topic    string
	body     []byte
	received time.Time
}

// New creates a Reader; it does not connect.
func New(d Deps) (*Reader, error) {
	if err := checkDeps(d); err != nil {
		return nil, err
	}
	log := d.Log.With().Str("component", "mqtt").Str("device", d.Settings.Name).Logger()
	return &Reader{
		name:    d.Settings.Name,
		dialer:  d.Dialer,
		clock:   d.Clock,
		logger:  log,
		report:  d.Report,
		parsers: parsers(d.Settings, log),
		invalid: make(map[*payload.Parser]bool),
	}, nil
}

// checkDeps reports missing dependencies and unusable settings.
func checkDeps(d Deps) error {
	var missing []string
	if d.Dialer == nil {
		missing = append(missing, "Dialer")
	}
	if d.Clock == nil {
		missing = append(missing, "Clock")
	}
	if d.Report == nil {
		missing = append(missing, "Report")
	}
	if len(missing) > 0 {
		return fmt.Errorf("%w: %s", ErrMissingDependency, strings.Join(missing, ", "))
	}
	return checkPoints(d.Settings.Points)
}

// checkPoints checks that there are points and that each has a topic and a known type.
func checkPoints(points []Point) error {
	if len(points) == 0 {
		return fmt.Errorf("%w: points are required", ErrInvalidSettings)
	}
	for _, p := range points {
		if p.Topic == "" || !payload.ValidType(p.Type) {
			return fmt.Errorf("%w: point %s: topic or type %q", ErrInvalidSettings,
				p.Name, p.Type)
		}
	}
	return nil
}

// parsers groups the points by topic, the ones with a JSON path apart from the ones
// that take the whole payload.
func parsers(s Settings, log zerolog.Logger) map[string][]*payload.Parser {
	type source struct{ topic, format string }
	points := make(map[source][]payload.Point)
	for _, p := range s.Points {
		format := "text"
		if p.JSONPath != "" {
			format = "json"
		}
		key := source{p.Topic, format}
		points[key] = append(points[key], p.Point)
	}
	out := make(map[string][]*payload.Parser)
	for key, group := range points {
		parser := payload.NewParser(s.Name, key.format, group, log)
		out[key.topic] = append(out[key.topic], parser)
	}
	return out
}

// Name returns the device name.
func (r *Reader) Name() string {
	return r.name
}

// Start connects in the background; the data channel carries the points of one message
// per send and is closed after ctx is cancelled.
func (r *Reader) Start(ctx context.Context) <-chan []datasource.DataPoint {
	data := make(chan []datasource.DataPoint)
	go r.run(ctx, data)
	return data
}

// run keeps a session open until ctx is cancelled.
func (r *Reader) run(ctx context.Context, data chan<- []datasource.DataPoint) {
	defer close(data)
	for ctx.Err() == nil {
		err := r.session(ctx, data)
		if ctx.Err() != nil {
			return
		}
		r.failures.Failed(r.logger, err, "MQTT connection failed",
			"MQTT connection keeps failing, further failures are logged at debug")
		r.report(err)
		if !clock.Sleep(ctx, r.clock, r.failures.Wait()) {
			return
		}
	}
}

// session connects, subscribes and forwards messages until the connection is lost or
// ctx ends.
func (r *Reader) session(ctx context.Context, data chan<- []datasource.DataPoint) error {
	sessionCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	messages := make(chan message)
	var subscribing sync.WaitGroup
	defer subscribing.Wait() // after the disconnect, which ends a pending subscribe
	session, err := r.dialer.Dial(ctx, func(topic string, body []byte) {
		select {
		case messages <- message{topic: topic, body: body, received: r.clock.Now().UTC()}:
		case <-sessionCtx.Done():
		}
	})
	if err != nil {
		return err // says which step of the connect failed
	}
	// Cancel first: a callback that waits to hand over a message would block the
	// disconnect.
	defer r.disconnect(session, cancel)

	// Messages may arrive before the broker confirms the subscription; one that is not
	// taken would hold up the confirmation.
	subscribed, lasting := make(chan error, 1), r.failures.Lasting()
	subscribing.Go(func() { subscribed <- r.subscribe(ctx, session, lasting) })
	return r.receive(ctx, session, subscribed, messages, data)
}

// subscribe subscribes to the topics. A rejected topic is logged and the others are
// read; it fails if none was accepted. A lasting run of failures logs success at debug.
func (r *Reader) subscribe(ctx context.Context, session Session, lasting bool) error {
	request := r.subscription()
	ack, err := session.Subscribe(ctx, request)
	if err != nil && ack == nil {
		return err
	}
	accepted := len(request.Subscriptions)
	if err != nil {
		accepted -= r.logRejected(request, ack.Reasons)
	}
	if accepted == 0 {
		return fmt.Errorf("%w: %w", errSubscriptionRejected, err)
	}
	// A broker that keeps dropping the connection is not announced every time.
	level := zerolog.InfoLevel
	if lasting {
		level = zerolog.DebugLevel
	}
	r.logger.WithLevel(level).Int("topics", accepted).Msg("Subscribed to MQTT topics")
	return nil
}

// logRejected logs every topic the broker refused (a reason code from 0x80 on, in the
// order of the request) and returns how many.
func (r *Reader) logRejected(request *paho.Subscribe, reasons []byte) int {
	rejected := 0
	for i, code := range reasons {
		if code >= reasonCodeFailure && i < len(request.Subscriptions) {
			r.logger.Error().Str("topic", request.Subscriptions[i].Topic).
				Uint8("reason_code", code).Msg("Broker rejected the subscription of a topic")
			rejected++
		}
	}
	return rejected
}

// subscription asks for every topic with QoS 1.
func (r *Reader) subscription() *paho.Subscribe {
	s := &paho.Subscribe{}
	for _, topic := range slices.Sorted(maps.Keys(r.parsers)) {
		s.Subscriptions = append(s.Subscriptions, paho.SubscribeOptions{
			Topic: topic, QoS: 1, RetainHandling: doNotSendRetained,
		})
	}
	return s
}

// receive forwards the points of every message until the subscription fails, the
// connection is lost or ctx ends.
func (r *Reader) receive(
	ctx context.Context,
	session Session,
	subscribed <-chan error,
	messages <-chan message,
	data chan<- []datasource.DataPoint,
) error {
	since, received := r.clock.Now(), false
	defer func() { r.sessionEnded(since, received) }()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-session.Done():
			return errConnectionLost
		case err := <-subscribed:
			if err != nil {
				return fmt.Errorf("subscribe: %w", err)
			}
			r.report(nil)
		case m := <-messages:
			received = true
			r.forward(m, data)
		}
	}
}

// forward sends the points of a message, if it has any.
func (r *Reader) forward(m message, data chan<- []datasource.DataPoint) {
	if points := r.parse(m); len(points) > 0 {
		data <- points
	}
}

// sessionEnded ends the run of failures if the session, started at since, delivered a
// message or lasted stableAfter.
func (r *Reader) sessionEnded(since time.Time, received bool) {
	if received || r.clock.Now().Sub(since) >= stableAfter {
		r.failures.Reset()
	}
}

// parse returns the points of a message.
func (r *Reader) parse(m message) []datasource.DataPoint {
	var points []datasource.DataPoint
	for _, parser := range r.parsers[m.topic] {
		body, err := check(parser, m.body)
		if err != nil {
			r.messageFailed(parser, m.topic, err)
			continue
		}
		delete(r.invalid, parser)
		points = append(points, parser.Parse(body, m.received)...)
	}
	return points
}

// check rejects a payload that is too large or, for JSON, broken.
func check(parser *payload.Parser, body []byte) ([]byte, error) {
	if len(body) > maxPayloadSize {
		return nil, fmt.Errorf("payload larger than %d bytes", maxPayloadSize)
	}
	return parser.Check(body)
}

// messageFailed warns once until the parser can read a message of its topic again.
func (r *Reader) messageFailed(parser *payload.Parser, topic string, err error) {
	level := zerolog.WarnLevel
	if r.invalid[parser] {
		level = zerolog.DebugLevel
	}
	r.invalid[parser] = true
	r.logger.WithLevel(level).Err(err).Str("topic", topic).Msg("Failed to read message")
}

// disconnect releases the callback and ends the session.
func (r *Reader) disconnect(session Session, release context.CancelFunc) {
	release()
	if err := session.Disconnect(&paho.Disconnect{}); err != nil {
		r.logger.Debug().Err(err).Msg("MQTT disconnect failed")
	}
}
