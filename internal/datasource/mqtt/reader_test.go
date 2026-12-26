package mqtt_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/dombyte/datalogger/internal/clock/clocktest"
	"github.com/dombyte/datalogger/internal/datasource"
	"github.com/dombyte/datalogger/internal/datasource/mqtt"
	"github.com/dombyte/datalogger/internal/datasource/mqtt/mocks"
	"github.com/dombyte/datalogger/internal/datasource/payload"
	"github.com/dombyte/datalogger/internal/mqttconn"
)

var start = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

// point returns a point of a topic; without path it takes the whole payload.
func point(name, topic, path, typ string) mqtt.Point {
	return mqtt.Point{
		Point: payload.Point{Name: name, JSONPath: path, Type: typ, Scale: 1},
		Topic: topic,
	}
}

// harness runs a reader on mocks; reports and logs are what it told the outside.
type harness struct {
	clock     *clocktest.Fake
	dialer    *mocks.MockDialer
	onMessage chan func(string, []byte) // the callback of every successful dial
	reports   chan error
	logs      bytes.Buffer
	data      <-chan []datasource.DataPoint
	cancel    context.CancelFunc
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	return &harness{
		clock: clocktest.NewFake(start), dialer: mocks.NewMockDialer(t),
		onMessage: make(chan func(string, []byte), 4), reports: make(chan error, 16),
	}
}

// session expects a dial that returns a session with the returned lost channel.
func (h *harness) session(t *testing.T) (*mocks.MockSession, chan struct{}) {
	t.Helper()
	s := mocks.NewMockSession(t)
	lost := make(chan struct{})
	s.EXPECT().Done().Return(lost).Maybe()
	s.EXPECT().Disconnect(mock.Anything).Return(nil).Once()
	h.dialer.EXPECT().Dial(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, f func(string, []byte)) (mqtt.Session, error) {
			h.onMessage <- f
			return s, nil
		}).Once()
	return s, lost
}

func (h *harness) start(t *testing.T, points ...mqtt.Point) {
	t.Helper()
	r, err := mqtt.New(mqtt.Deps{
		Settings: mqtt.Settings{Name: "plug", Points: points},
		Dialer:   h.dialer, Clock: h.clock, Log: zerolog.New(&h.logs),
		Report: func(err error) { h.reports <- err },
	})
	require.NoError(t, err)
	assert.Equal(t, "plug", r.Name())
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel, h.data = cancel, r.Start(ctx)
}

// stop cancels the reader and waits for it to close its channel.
func (h *harness) stop() {
	h.cancel()
	for range h.data {
	}
}

func values(points []datasource.DataPoint) map[string]any {
	out := make(map[string]any)
	for _, p := range points {
		out[p.PointName] = p.Value
	}
	return out
}

// Every message is one batch with the points of its topic, stamped with the receive
// time; a payload that cannot be read is warned about once.
func TestMessagesBecomePoints(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	s, _ := h.session(t)
	s.EXPECT().Subscribe(mock.Anything, mock.MatchedBy(func(s *paho.Subscribe) bool {
		return len(s.Subscriptions) == 2 && s.Subscriptions[0].Topic == "plug/power" &&
			s.Subscriptions[1].Topic == "plug/state" &&
			s.Subscriptions[0].QoS == 1 && s.Subscriptions[0].RetainHandling == 2
	})).Return(&paho.Suback{}, nil).Once()
	h.start(t,
		point("temp", "plug/state", "temp", ""),
		point("raw", "plug/state", "", ""),
		point("power", "plug/power", "", "float64"),
	)
	require.NoError(t, <-h.reports)
	send := <-h.onMessage

	go send("plug/state", []byte(`{"temp": 21.5}`))
	batch := <-h.data
	assert.Equal(t, map[string]any{"temp": 21.5, "raw": `{"temp": 21.5}`}, values(batch))
	assert.Equal(t, "plug", batch[0].DeviceName)
	assert.Equal(t, start, batch[0].Timestamp)

	go send("plug/power", []byte("230"))
	assert.Equal(t, map[string]any{"power": 230.0}, values(<-h.data))

	// Broken JSON keeps the text point of the topic and warns once.
	for range 2 {
		go send("plug/state", []byte(`{"temp": 2`))
		assert.Equal(t, map[string]any{"raw": `{"temp": 2`}, values(<-h.data))
	}
	send("unknown/topic", []byte("1"))
	h.stop()
	assert.Equal(t, 1, strings.Count(h.logs.String(), `"level":"warn"`), h.logs.String())
}

// A failed connect and a lost connection are reported, and the reader connects again
// after the backoff.
func TestReconnectsAfterFailures(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	refused := errors.New("refused")
	h.dialer.EXPECT().Dial(mock.Anything, mock.Anything).Return(nil, refused).Once()
	denied, _ := h.session(t)
	denied.EXPECT().Subscribe(mock.Anything, mock.Anything).Return(nil, refused).Once()
	first, lost := h.session(t)
	first.EXPECT().Subscribe(mock.Anything, mock.Anything).Return(&paho.Suback{}, nil).Once()
	second, _ := h.session(t)
	second.EXPECT().Subscribe(mock.Anything, mock.Anything).Return(&paho.Suback{}, nil).Once()
	h.start(t, point("p", "t", "", ""))
	retry := func() {
		require.Eventually(t, func() bool { return h.clock.Waiters() == 1 },
			time.Second, time.Millisecond)
		h.clock.Advance(time.Minute)
	}

	assert.ErrorContains(t, <-h.reports, "connect: refused")
	retry()
	assert.ErrorContains(t, <-h.reports, "subscribe: refused")
	retry()
	require.NoError(t, <-h.reports)
	close(lost)
	assert.ErrorContains(t, <-h.reports, "connection lost")
	retry()
	require.NoError(t, <-h.reports)
	h.stop()
}

// A callback that waits to hand over its message does not hold up the shutdown.
func TestShutdownReleasesAWaitingMessage(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	s, _ := h.session(t)
	s.EXPECT().Subscribe(mock.Anything, mock.Anything).Return(&paho.Suback{}, nil).Once()
	h.start(t, point("p", "t", "", ""))
	require.NoError(t, <-h.reports)
	send := <-h.onMessage

	sent := make(chan struct{})
	go func() {
		defer close(sent)
		send("t", []byte("1"))
		send("t", []byte("2")) // nobody reads h.data: the reader is still sending 1
	}()
	h.cancel()
	h.stop()
	<-sent
}

func TestNewChecksDependenciesAndPoints(t *testing.T) {
	t.Parallel()
	_, err := mqtt.New(mqtt.Deps{})
	assert.ErrorIs(t, err, mqtt.ErrMissingDependency)

	deps := mqtt.Deps{
		Dialer: mocks.NewMockDialer(t), Clock: clocktest.NewFake(start),
		Report: func(error) {},
	}
	for _, points := range [][]mqtt.Point{
		nil, {point("p", "", "", "")}, {point("p", "t", "", "int8")},
	} {
		deps.Settings = mqtt.Settings{Name: "plug", Points: points}
		_, err := mqtt.New(deps)
		assert.ErrorIs(t, err, mqtt.ErrInvalidSettings)
	}
}

func TestNewDialerChecksAddress(t *testing.T) {
	t.Parallel()
	_, err := mqtt.NewDialer(mqttconn.Settings{Address: "tcp://broker:1883"})
	require.NoError(t, err)
	_, err = mqtt.NewDialer(mqttconn.Settings{Address: "ftp://broker"})
	assert.ErrorContains(t, err, "unsupported scheme")
}

// A message above the size limit is not parsed.
func TestOversizedMessageIsSkipped(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	s, _ := h.session(t)
	s.EXPECT().Subscribe(mock.Anything, mock.Anything).Return(&paho.Suback{}, nil).Once()
	h.start(t, point("p", "t", "", ""))
	require.NoError(t, <-h.reports)
	send := <-h.onMessage

	go func() {
		send("t", make([]byte, 10<<20+1))
		send("t", []byte("next"))
	}()
	assert.Equal(t, map[string]any{"p": "next"}, values(<-h.data))
	h.stop()
	assert.Contains(t, h.logs.String(), "payload larger than")
}

// A topic the broker refuses is named; the others are read. With none accepted the
// session fails.
func TestRejectedTopics(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	denied := errors.New("at least one requested subscription failed")
	all, _ := h.session(t)
	all.EXPECT().Subscribe(mock.Anything, mock.Anything).
		Return(&paho.Suback{Reasons: []byte{0x87, 0x87}}, denied).Once()
	one, _ := h.session(t)
	one.EXPECT().Subscribe(mock.Anything, mock.Anything).
		Return(&paho.Suback{Reasons: []byte{1, 0x87}}, denied).Once()
	h.start(t, point("a", "a", "", ""), point("b", "b", "", ""))

	assert.ErrorContains(t, <-h.reports, "broker rejected the subscription")
	require.Eventually(t, func() bool { return h.clock.Waiters() == 1 },
		time.Second, time.Millisecond)
	h.clock.Advance(time.Minute)
	require.NoError(t, <-h.reports)
	h.stop()
	assert.Contains(t, h.logs.String(), `"topic":"b","reason_code":135`)
}

// Regression: a broker may send messages before it confirms the subscription. They
// were not taken until then, which held up the confirmation.
func TestReadsMessagesWhileSubscribing(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	s, _ := h.session(t)
	taken := make(chan struct{})
	s.EXPECT().Subscribe(mock.Anything, mock.Anything).RunAndReturn(
		func(context.Context, *paho.Subscribe) (*paho.Suback, error) {
			send := <-h.onMessage
			send("t", []byte("early"))
			close(taken)
			return &paho.Suback{}, nil
		}).Once()
	h.start(t, point("p", "t", "", ""))

	select {
	case batch := <-h.data:
		assert.Equal(t, map[string]any{"p": "early"}, values(batch))
	case <-time.After(time.Second):
		t.Error("the message was not read before the confirmation")
		h.cancel()
		h.stop()
		return
	}
	<-taken
	require.NoError(t, <-h.reports)
	h.stop()
}
