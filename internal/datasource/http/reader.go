// Package http reads values from HTTP APIs (JSON via gjson paths, or the whole body as
// text).
package http

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"github.com/tidwall/gjson"

	"github.com/dombyte/datalogger/internal/clock"
	"github.com/dombyte/datalogger/internal/datasource"
)

const (
	// Backoff after failed polls: starts at initialBackoff and doubles up to maxBackoff.
	initialBackoff = 100 * time.Millisecond
	maxBackoff     = 30 * time.Second
	backoffFactor  = 2

	// errorAfterFailures is the number of failed polls in a row from which a failure is
	// logged at error; single failures that the next poll recovers from are warnings.
	errorAfterFailures = 3

	// maxBodySize bounds the response body; device APIs answer with a few KiB.
	maxBodySize = 10 << 20

	// maxDrainSize is how much of an error response is read so the connection can be
	// reused; a longer body is not worth it.
	maxDrainSize = 64 << 10
)

var (
	// ErrMissingDependency is returned by New when a required dependency is missing.
	ErrMissingDependency = errors.New("http: missing dependency")

	// ErrInvalidSettings is returned by New for settings the reader cannot work with.
	ErrInvalidSettings = errors.New("http: invalid settings")

	// errNoPoints fails a poll whose response holds none of the points.
	errNoPoints = errors.New("no point could be extracted from the response")
)

// Settings configures a Reader.
type Settings struct {
	Name         string
	PollInterval time.Duration
	Address      string
	Method       string // GET or POST
	Headers      map[string]string
	Body         string // POST only
	ResponseType string // json or text
	Points       []Point
}

// Point is one value taken from the response.
type Point struct {
	Name     string
	JSONPath string // json only
	Type     string // optional: float32/64, int16/32/64, uint16/32/64, bool, string
	Scale    float64
	Offset   float64
	Unit     string
}

// Deps are the dependencies of a Reader; all are required.
type Deps struct {
	Settings Settings
	Client   Client
	Clock    clock.Clock
	Log      zerolog.Logger
}

// Reader polls one HTTP endpoint.
type Reader struct {
	settings  Settings
	client    Client
	clock     clock.Clock
	logger    zerolog.Logger
	failCount int
	backoff   time.Duration

	failedPoints map[string]bool // points whose last extraction failed
}

// New creates a Reader. It checks that a request can be built from the settings but
// does not send one.
func New(d Deps) (*Reader, error) {
	var missing []string
	if d.Client == nil {
		missing = append(missing, "Client")
	}
	if d.Clock == nil {
		missing = append(missing, "Clock")
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("%w: %s", ErrMissingDependency, strings.Join(missing, ", "))
	}

	r := &Reader{
		settings: d.Settings,
		client:   d.Client,
		clock:    d.Clock,
		logger:   d.Log.With().Str("component", "http").Str("device", d.Settings.Name).Logger(),

		failedPoints: make(map[string]bool),
	}
	if err := checkSettings(d.Settings); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidSettings, err)
	}
	if _, err := r.newRequest(context.Background()); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidSettings, err)
	}
	return r, nil
}

// checkSettings checks the poll interval and the points.
func checkSettings(s Settings) error {
	if s.PollInterval <= 0 || len(s.Points) == 0 {
		return errors.New("poll interval and points are required")
	}
	if err := checkAddress(s.Address); err != nil {
		return err
	}
	for _, p := range s.Points {
		if !validType(p.Type) {
			return fmt.Errorf("point %s: unknown type %q", p.Name, p.Type)
		}
	}
	return nil
}

// checkAddress checks for an http(s) URL with a host. The address is not shown in the
// error: it may hold a token.
func checkAddress(address string) error {
	u, err := url.Parse(address)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errors.New("address must be an http:// or https:// URL with a host")
	}
	return nil
}

// Name returns the device name.
func (r *Reader) Name() string {
	return r.settings.Name
}

// Start starts the poll loop; the data channel is closed when the loop ends after ctx
// is cancelled.
func (r *Reader) Start(ctx context.Context) <-chan []datasource.DataPoint {
	dataCh := make(chan []datasource.DataPoint)
	go r.pollLoop(ctx, dataCh)
	return dataCh
}

// pollLoop polls at once and on every tick until ctx is cancelled. After a failed
// poll the next one runs when the backoff has passed, not on the next tick: the
// backoff is the time to the retry, also with a long poll interval.
func (r *Reader) pollLoop(ctx context.Context, dataCh chan<- []datasource.DataPoint) {
	defer close(dataCh)

	ticker := r.clock.NewTicker(r.settings.PollInterval)
	defer ticker.Stop()

	// The first poll runs at once: with a long poll interval the first data would
	// otherwise arrive one interval after the start.
	for ctx.Err() == nil {
		r.pollOnce(ctx, dataCh)
		if !r.waitNext(ctx, ticker) {
			return
		}
	}
}

// waitNext waits for the next poll: the backoff after a failed poll, else the next
// tick. It returns false when ctx ends first.
func (r *Reader) waitNext(ctx context.Context, ticker clock.Ticker) bool {
	if r.backoff > 0 {
		r.logger.Debug().Stringer("wait", r.backoff).Msg("Waiting before retry after a failure")
		if !clock.Sleep(ctx, r.clock, r.backoff) {
			return false
		}
		// A tick that came during the wait would poll again right after the retry.
		select {
		case <-ticker.C():
		default:
		}
		return true
	}
	select {
	case <-ctx.Done():
		return false
	case <-ticker.C():
		return true
	}
}

// pollOnce reads all points and sends what was read.
func (r *Reader) pollOnce(ctx context.Context, dataCh chan<- []datasource.DataPoint) {
	r.logger.Debug().Msg("Starting HTTP poll")
	points, err := r.poll(ctx)
	if err != nil {
		if ctx.Err() != nil {
			r.logger.Debug().Err(err).Msg("HTTP poll cancelled during shutdown")
			return
		}
		r.handlePollError(err)
		return
	}
	r.handlePollSuccess(len(points))
	send(dataCh, points)
}

// send delivers the points of a finished poll as one batch, also during shutdown: the
// router reads until the reader closes the channel, so data that was already read is
// never lost. A poll without points sends nothing.
func send(dataCh chan<- []datasource.DataPoint, points []datasource.DataPoint) {
	if len(points) > 0 {
		dataCh <- points
	}
}

// poll sends the request and parses all points; they share the receive timestamp.
func (r *Reader) poll(ctx context.Context) ([]datasource.DataPoint, error) {
	req, err := r.newRequest(ctx)
	if err != nil {
		//nolint:forbidigo // invariant: New built the same request from the same settings
		panic(fmt.Sprintf("http: build request: %v", err))
	}

	resp, err := r.client.Do(req)
	if err != nil {
		return nil, redactURLError(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		// Reading the rest lets the transport reuse the connection; if that fails it
		// opens a new one, so there is nothing to handle.
		rest := io.LimitReader(resp.Body, maxDrainSize)
		_, _ = io.Copy(io.Discard, rest) //nolint:errcheck // only lets the connection be reused
		return nil, fmt.Errorf("HTTP error: %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodySize+1))
	if err != nil {
		return nil, fmt.Errorf("read body: %w", err)
	}
	body, err = r.checkBody(body)
	if err != nil {
		return nil, err
	}

	points := r.parsePoints(body, r.clock.Now().UTC())
	if len(points) == 0 {
		// An answer without any point (an error document with status 200) is no reading:
		// the poll fails and backs off like any other failure.
		return nil, errNoPoints
	}
	return points, nil
}

// checkBody rejects a body that is too large or broken JSON and returns it without a
// byte order mark: gjson reads what it can of a broken document, so a cut-off number is
// a reading. A path that starts with ".." reads JSON Lines, one document per line.
func (r *Reader) checkBody(body []byte) ([]byte, error) {
	if len(body) > maxBodySize {
		return nil, fmt.Errorf("response larger than %d bytes", maxBodySize)
	}
	if r.settings.ResponseType != "json" {
		return body, nil
	}
	body = bytes.TrimPrefix(body, []byte("\xef\xbb\xbf"))
	docs := [][]byte{body}
	if slices.ContainsFunc(r.settings.Points, readsLines) {
		docs = bytes.Split(bytes.TrimSpace(body), []byte("\n"))
	}
	for _, doc := range docs {
		if !gjson.ValidBytes(doc) {
			return nil, errors.New("response is not valid JSON")
		}
	}
	return body, nil
}

// readsLines reports whether the point reads a body as JSON Lines.
func readsLines(p Point) bool {
	return strings.HasPrefix(p.JSONPath, "..")
}

// newRequest builds the configured request.
func (r *Reader) newRequest(ctx context.Context) (*http.Request, error) {
	method := strings.ToUpper(r.settings.Method)
	var body io.Reader
	hasBody := method == http.MethodPost && r.settings.Body != ""
	if hasBody {
		body = strings.NewReader(r.settings.Body)
	}

	req, err := http.NewRequestWithContext(ctx, method, r.settings.Address, body)
	if err != nil {
		return nil, redactURLError(err)
	}
	setHeaders(req, r.settings.Headers)
	if hasBody && req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}
	return req, nil
}

// parsePoints extracts every point; a point that fails is logged and skipped.
func (r *Reader) parsePoints(body []byte, received time.Time) []datasource.DataPoint {
	results := make([]datasource.DataPoint, 0, len(r.settings.Points))
	for _, p := range r.settings.Points {
		value, err := r.extractValue(body, p)
		if err != nil {
			r.pointFailed(p.Name, err)
			continue
		}
		r.pointFound(p.Name)
		results = append(results, datasource.DataPoint{
			DeviceName: r.settings.Name,
			PointName:  p.Name,
			Value:      value,
			Timestamp:  received,
			Unit:       p.Unit,
		})
	}
	return results
}

// pointFailed warns once per point until it can be read again; repeats go to debug, so
// a json_path that the device never returns does not flood the log.
func (r *Reader) pointFailed(name string, err error) {
	if r.failedPoints[name] {
		r.logger.Debug().Str("point", name).Err(err).Msg("Failed to extract value")
		return
	}
	r.failedPoints[name] = true
	r.logger.Warn().Str("point", name).Err(err).
		Msg("Failed to extract value; further failures of this point are logged at debug")
}

// pointFound logs at info when a point that failed before can be read again.
func (r *Reader) pointFound(name string) {
	if r.failedPoints[name] {
		delete(r.failedPoints, name)
		r.logger.Info().Str("point", name).Msg("Value can be extracted again")
	}
}

// handlePollError grows the backoff, logs the error (a warning until errorAfterFailures
// polls failed in a row) and drops idle connections after a transport error.
func (r *Reader) handlePollError(err error) {
	r.failCount++
	r.backoff = min(max(r.backoff*backoffFactor, initialBackoff), maxBackoff)

	level := zerolog.WarnLevel
	if r.failCount >= errorAfterFailures {
		level = zerolog.ErrorLevel
	}
	r.logger.WithLevel(level).Err(err).Int("failure_count", r.failCount).
		Stringer("retry_in", r.backoff).Msg("HTTP poll failed")

	if isTransportError(err) {
		r.client.CloseIdleConnections()
	}
}

// handlePollSuccess resets the backoff and logs a recovery at info.
func (r *Reader) handlePollSuccess(count int) {
	if r.failCount > 0 {
		r.logger.Info().Int("failures", r.failCount).Int("points", count).
			Msg("HTTP poll recovered from previous error")
	} else {
		r.logger.Debug().Int("points", count).Msg("HTTP poll completed")
	}
	r.failCount = 0
	r.backoff = 0
}

// isTransportError reports whether err came from the connection: every error of
// http.Client.Do (a *url.Error, which is a net.Error) and truncated bodies. HTTP status
// and parse errors do not.
func isTransportError(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF)
}

// redactURLError returns err with the URL of a *url.Error reduced to scheme, host and
// path. net/http only hides the password; API keys in the query (?appid=…) or user
// info would otherwise be logged with every failed poll.
func redactURLError(err error) error {
	var urlErr *url.Error
	if !errors.As(err, &urlErr) {
		return err
	}
	redacted := *urlErr
	redacted.URL = redactURL(urlErr.URL)
	return &redacted
}

// redactURL returns scheme, host and path of raw; an address that cannot be parsed is
// not shown at all.
func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "<invalid address>"
	}
	return (&url.URL{Scheme: u.Scheme, Host: u.Host, Path: u.Path}).String()
}

// setHeaders sets the configured headers on req. Go sends req.Host, not a Host header,
// so a configured Host (a virtual host behind an IP address) is set there.
func setHeaders(req *http.Request, headers map[string]string) {
	for k, v := range headers {
		if http.CanonicalHeaderKey(k) == "Host" {
			req.Host = v
			continue
		}
		req.Header.Set(k, v)
	}
}
