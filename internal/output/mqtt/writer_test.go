package mqtt_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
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
	"github.com/dombyte/datalogger/internal/output/mqtt"
	"github.com/dombyte/datalogger/internal/output/mqtt/mocks"
)

var start = time.Date(2026, 9, 29, 12, 0, 0, 0, time.UTC)

type harness struct {
	t      *testing.T
	clock  *clocktest.Fake
	dialer *mocks.MockDialer
	input  chan []datasource.DataPoint
	done   <-chan error
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	h := &harness{
		t:      t,
		clock:  clocktest.NewFake(start),
		dialer: mocks.NewMockDialer(t),
		input:  make(chan []datasource.DataPoint),
	}
	w, err := mqtt.New(mqtt.Deps{
		Settings: mqtt.Settings{Name: "broker", Topic: "logger", QoS: 1, Retain: true},
		Dialer:   h.dialer,
		Clock:    h.clock,
		Log:      zerolog.Nop(),
	})
	require.NoError(t, err)
	h.done = w.Start(context.Background(), h.input)
	return h
}

// send hands over a point; it returns once the writer took it, which is after the
// writer finished the previous point.
func (h *harness) send(name string) {
	h.input <- []datasource.DataPoint{{
		DeviceName: "meter", PointName: name, Value: 1.5, Timestamp: start, Unit: "W",
	}}
}

func (h *harness) stop() {
	close(h.input)
	for err := range h.done {
		require.NoError(h.t, err)
	}
}

// session returns a publisher mock whose Done channel stays open until lost is closed.
func session(t *testing.T) (*mocks.MockPublisher, chan struct{}) {
	t.Helper()
	p := mocks.NewMockPublisher(t)
	lost := make(chan struct{})
	p.EXPECT().Done().Return(lost).Maybe()
	return p, lost
}

// published records the publishes on p.
func published(p *mocks.MockPublisher, err error) chan *paho.Publish {
	ch := make(chan *paho.Publish, 10)
	p.EXPECT().Publish(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, pub *paho.Publish) (*paho.PublishResponse, error) {
			ch <- pub
			return &paho.PublishResponse{}, err
		})
	return ch
}

func TestNewChecksDependencies(t *testing.T) {
	t.Parallel()
	_, err := mqtt.New(mqtt.Deps{Clock: clocktest.NewFake(start)})
	assert.ErrorIs(t, err, mqtt.ErrMissingDependency)
	_, err = mqtt.New(mqtt.Deps{Dialer: mocks.NewMockDialer(t)})
	assert.ErrorIs(t, err, mqtt.ErrMissingDependency)
}

func TestPublishesTopicAndPayloadOnOneSession(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	p, _ := session(t)
	h.dialer.EXPECT().Dial(mock.Anything).Return(p, nil).Once()
	pubs := published(p, nil)
	p.EXPECT().Disconnect(mock.Anything).Return(nil).Once()

	h.send("power")
	h.send("energy")
	h.stop()

	first := <-pubs
	assert.Equal(t, "logger/meter/power", first.Topic)
	// Exact bytes: the payload is a public format and keeps its key order.
	assert.Equal(t, `{"timestamp":"2026-09-29T12:00:00Z","unit":"W","value":1.5}`,
		string(first.Payload))
	assert.Equal(t, byte(1), first.QoS)
	assert.True(t, first.Retain)
	assert.Equal(t, "logger/meter/energy", (<-pubs).Topic)
}

func TestDropsPointsUntilBackoffAllowsNextDial(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	h.dialer.EXPECT().Dial(mock.Anything).Return(nil, errors.New("refused")).Once()

	h.send("a") // dial fails, point dropped, next dial allowed in 1 s
	h.send("b") // within the backoff: dropped without dialing
	// The writer takes a point only after it finished the previous one, so once "sync"
	// is handed over, "b" is done; "sync" itself may see the clock before or after the
	// advance, so it may or may not be published.
	h.send("sync")

	p, _ := session(t)
	h.dialer.EXPECT().Dial(mock.Anything).Return(p, nil).Once()
	pubs := published(p, nil)
	p.EXPECT().Disconnect(mock.Anything).Return(nil).Once()

	h.clock.Advance(time.Second)
	h.send("c")
	h.stop()
	close(pubs)

	var topics []string
	for pub := range pubs {
		topics = append(topics, pub.Topic)
	}
	assert.Contains(t, topics, "logger/meter/c")
	assert.NotContains(t, topics, "logger/meter/a")
	assert.NotContains(t, topics, "logger/meter/b")
}

func TestReconnectsAfterPublishErrorAndLostConnection(t *testing.T) {
	t.Parallel()
	h := newHarness(t)

	failing, _ := session(t)
	published(failing, errors.New("broken pipe"))
	failing.EXPECT().Disconnect(mock.Anything).Return(errors.New("closed")).Once()
	lost, lostCh := session(t)
	lostPubs := published(lost, nil)
	good, _ := session(t)
	goodPubs := published(good, nil)
	good.EXPECT().Disconnect(mock.Anything).Return(nil).Once()

	h.dialer.EXPECT().Dial(mock.Anything).Return(failing, nil).Once()
	h.dialer.EXPECT().Dial(mock.Anything).Return(lost, nil).Once()
	h.dialer.EXPECT().Dial(mock.Anything).Return(good, nil).Once()

	h.send("a") // publish fails: disconnect
	h.send("b") // redial, published on the second session
	<-lostPubs
	close(lostCh) // the broker drops the second session
	h.send("c")   // noticed before publishing: redial
	h.stop()
	assert.Equal(t, "logger/meter/c", (<-goodPubs).Topic)
}

func TestNameAndStopOnCancelWithoutSession(t *testing.T) {
	t.Parallel()
	w, err := mqtt.New(mqtt.Deps{
		Settings: mqtt.Settings{Name: "broker"},
		Dialer:   mocks.NewMockDialer(t), // never dialed: no point arrives
		Clock:    clocktest.NewFake(start),
		Log:      zerolog.Nop(),
	})
	require.NoError(t, err)
	assert.Equal(t, "broker", w.Name())

	ctx, cancel := context.WithCancel(context.Background())
	done := w.Start(ctx, make(chan []datasource.DataPoint))
	cancel()
	_, open := <-done
	assert.False(t, open, "the writer stops when ctx is cancelled")
}

// Regression: NaN and ±Inf (float32 registers) made json.Marshal fail, so the point
// was lost with an error on every poll; they are published as null like in the API.
func TestPublishesNaNAsNull(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	p, _ := session(t)
	h.dialer.EXPECT().Dial(mock.Anything).Return(p, nil).Once()
	pubs := published(p, nil)
	p.EXPECT().Disconnect(mock.Anything).Return(nil).Once()

	h.input <- []datasource.DataPoint{{
		DeviceName: "meter", PointName: "nan", Value: math.NaN(), Timestamp: start,
	}}
	h.input <- []datasource.DataPoint{{
		DeviceName: "meter", PointName: "inf", Value: math.Inf(1), Timestamp: start,
	}}
	h.stop()

	for _, topic := range []string{"logger/meter/nan", "logger/meter/inf"} {
		pub := <-pubs
		assert.Equal(t, topic, pub.Topic)
		assert.JSONEq(t, `{"value":null,"unit":"","timestamp":"2026-09-29T12:00:00Z"}`,
			string(pub.Payload))
	}
}

// Regression: a PUBACK with an error reason code (e.g. the ACL denies the topic) closed
// the session, so every further point of that topic dialed a new connection.
func TestRejectedPublishKeepsSession(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	p, _ := session(t)
	h.dialer.EXPECT().Dial(mock.Anything).Return(p, nil).Once()
	pubs := make(chan *paho.Publish, 10)
	p.EXPECT().Publish(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, pub *paho.Publish) (*paho.PublishResponse, error) {
			pubs <- pub
			if pub.Topic == "logger/meter/denied" {
				return &paho.PublishResponse{ReasonCode: 0x87}, errors.New("not authorized")
			}
			return &paho.PublishResponse{}, nil
		})
	p.EXPECT().Disconnect(mock.Anything).Return(nil).Once()

	h.send("denied")
	h.send("denied")
	h.send("power")
	h.stop()
	close(pubs)

	assert.Len(t, pubs, 3, "all published on the one session")
}

// Regression: a broker that closes the connection on every publish was redialed for
// every point; repeated publish failures now back off like failed dials.
func TestRepeatedPublishErrorsBackOff(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	dials := 0
	h.dialer.EXPECT().Dial(mock.Anything).RunAndReturn(func(context.Context) (mqtt.Publisher, error) {
		dials++
		p, _ := session(t)
		published(p, errors.New("broken pipe"))
		p.EXPECT().Disconnect(mock.Anything).Return(nil).Maybe()
		return p, nil
	})

	h.send("a") // publish fails: first redial is immediate
	h.send("b") // redialed, fails again: next dial in 1 s
	for range 5 {
		h.send("c") // within the backoff: dropped without dialing
	}
	h.stop()
	assert.Equal(t, 2, dials)
}

func TestSkipsPointThatCannotBeEncoded(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	p, _ := session(t)
	h.dialer.EXPECT().Dial(mock.Anything).Return(p, nil).Once()
	pubs := published(p, nil)
	p.EXPECT().Disconnect(mock.Anything).Return(nil).Once()

	h.input <- []datasource.DataPoint{{DeviceName: "meter", PointName: "c", Value: complex(1, 2)}}
	h.send("power")
	h.stop()

	assert.Equal(t, "logger/meter/power", (<-pubs).Topic, "skipped, the session stays")
	assert.Empty(t, pubs)
}

// writer starts a writer with qos on the dialer; stop it by closing the input.
func writer(t *testing.T, qos byte, dialer mqtt.Dialer) (chan []datasource.DataPoint, <-chan error) {
	t.Helper()
	w, err := mqtt.New(mqtt.Deps{
		Settings: mqtt.Settings{Name: "broker", Topic: "logger", QoS: qos},
		Dialer:   dialer, Clock: clocktest.NewFake(start), Log: zerolog.Nop(),
	})
	require.NoError(t, err)
	input := make(chan []datasource.DataPoint)
	return input, w.Start(context.Background(), input)
}

// pollOf returns a poll with the named points.
func pollOf(names ...string) []datasource.DataPoint {
	points := make([]datasource.DataPoint, len(names))
	for i, name := range names {
		points[i] = datasource.DataPoint{DeviceName: "meter", PointName: name, Timestamp: start}
	}
	return points
}

// With QoS 1 the points of a poll wait for their acknowledgements together, so a poll
// costs one round trip instead of one per point; the next poll starts when all of them
// are answered, so the messages of a topic stay in order.
func TestQoS1PublishesPollInParallelAndPollsInOrder(t *testing.T) {
	t.Parallel()
	dialer := mocks.NewMockDialer(t)
	p, _ := session(t)
	dialer.EXPECT().Dial(mock.Anything).Return(p, nil).Once()
	p.EXPECT().Disconnect(mock.Anything).Return(nil).Once()
	firstPoll := make(chan string, 3)
	release := make(chan struct{})
	var secondPoll []string
	p.EXPECT().Publish(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, pub *paho.Publish) (*paho.PublishResponse, error) {
			if pub.Topic == "logger/meter/later" {
				secondPoll = append(secondPoll, pub.Topic)
				return &paho.PublishResponse{}, nil
			}
			firstPoll <- pub.Topic
			<-release // acknowledged only when all three are in flight
			return &paho.PublishResponse{}, nil
		})

	input, done := writer(t, 1, dialer)
	input <- pollOf("a", "b", "c")
	topics := []string{<-firstPoll, <-firstPoll, <-firstPoll}
	assert.ElementsMatch(t, []string{"logger/meter/a", "logger/meter/b", "logger/meter/c"}, topics,
		"all points of the poll are in flight at once")

	second := make(chan struct{})
	go func() {
		input <- pollOf("later")
		close(second)
	}()
	select {
	case <-second:
		t.Fatal("the next poll was taken before the first was acknowledged")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	<-second
	close(input)
	for err := range done {
		require.NoError(t, err)
	}
	assert.Equal(t, []string{"logger/meter/later"}, secondPoll)
}

// With QoS 0 there is nothing to wait for: the points are published in order, and after
// a failed publish the rest of the poll is not sent on the broken connection.
func TestQoS0PublishesInOrderAndStopsAfterFailure(t *testing.T) {
	t.Parallel()
	dialer := mocks.NewMockDialer(t)
	p, _ := session(t)
	dialer.EXPECT().Dial(mock.Anything).Return(p, nil).Once()
	var topics []string
	p.EXPECT().Publish(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, pub *paho.Publish) (*paho.PublishResponse, error) {
			topics = append(topics, pub.Topic)
			if pub.Topic == "logger/meter/b" {
				return nil, errors.New("broken pipe")
			}
			return &paho.PublishResponse{}, nil
		}).Times(2)
	p.EXPECT().Disconnect(mock.Anything).Return(nil).Once() // once for the poll

	input, done := writer(t, 0, dialer)
	input <- pollOf("a", "b", "c", "d")
	close(input)
	for err := range done {
		require.NoError(t, err)
	}
	assert.Equal(t, []string{"logger/meter/a", "logger/meter/b"}, topics)
}

// With an availability topic the writer publishes a retained "online" after connecting
// and "offline" on stop; the broker publishes the last will if the connection breaks.
func TestPublishesAvailability(t *testing.T) {
	t.Parallel()
	dialer := mocks.NewMockDialer(t)
	p, _ := session(t)
	dialer.EXPECT().Dial(mock.Anything).Return(p, nil).Once()
	pubs := published(p, nil)
	p.EXPECT().Disconnect(mock.Anything).Return(nil).Once()
	w, err := mqtt.New(mqtt.Deps{
		Settings: mqtt.Settings{
			Name: "broker", Topic: "logger", AvailabilityTopic: "logger/availability",
		},
		Dialer: dialer, Clock: clocktest.NewFake(start), Log: zerolog.Nop(),
	})
	require.NoError(t, err)
	input := make(chan []datasource.DataPoint)
	done := w.Start(context.Background(), input)
	input <- pollOf("power")
	close(input)
	for err := range done {
		require.NoError(t, err)
	}

	var got []string
	for range 3 {
		pub := <-pubs
		got = append(got, pub.Topic+" "+string(pub.Payload))
		if pub.Topic == "logger/availability" {
			assert.True(t, pub.Retain)
			assert.Equal(t, byte(1), pub.QoS)
		}
	}
	assert.Equal(t, "logger/availability online", got[0])
	assert.Equal(t, "logger/meter/power", strings.Fields(got[1])[0])
	assert.Equal(t, "logger/availability offline", got[2])
}

// With a discovery prefix every point gets one retained Home Assistant config message
// per session, before its first value; bools are binary sensors.
func TestPublishesHomeAssistantDiscovery(t *testing.T) {
	t.Parallel()
	dialer := mocks.NewMockDialer(t)
	p, _ := session(t)
	dialer.EXPECT().Dial(mock.Anything).Return(p, nil).Once()
	pubs := published(p, nil)
	p.EXPECT().Disconnect(mock.Anything).Return(nil).Once()
	w, err := mqtt.New(mqtt.Deps{
		Settings: mqtt.Settings{
			Name: "broker", Topic: "logger", AvailabilityTopic: "logger/availability",
			DiscoveryPrefix: "homeassistant",
		},
		Dialer: dialer, Clock: clocktest.NewFake(start), Log: zerolog.Nop(),
	})
	require.NoError(t, err)
	input := make(chan []datasource.DataPoint)
	done := w.Start(context.Background(), input)
	poll := []datasource.DataPoint{
		{DeviceName: "meter 1", PointName: "power", Value: 1.5, Timestamp: start, Unit: "W"},
		{DeviceName: "meter 1", PointName: "on", Value: true, Timestamp: start},
	}
	input <- poll
	input <- poll // announced already: data only
	close(input)
	for err := range done {
		require.NoError(t, err)
	}
	close(pubs)

	configs := map[string]map[string]any{}
	data := 0
	for pub := range pubs {
		if !strings.HasPrefix(pub.Topic, "homeassistant/") {
			if strings.HasPrefix(pub.Topic, "logger/meter 1/") {
				data++
			}
			continue
		}
		assert.True(t, pub.Retain)
		var cfg map[string]any
		require.NoError(t, json.Unmarshal(pub.Payload, &cfg))
		configs[pub.Topic] = cfg
	}
	assert.Equal(t, 4, data)
	require.Len(t, configs, 2, "one config per point, not per poll")
	power := configs["homeassistant/sensor/logger/meter_1_power/config"]
	assert.Equal(t, "logger/meter 1/power", power["state_topic"])
	assert.Equal(t, "{{ value_json.value }}", power["value_template"])
	assert.Equal(t, "W", power["unit_of_measurement"])
	assert.Equal(t, "logger_meter_1_power", power["unique_id"])
	assert.Equal(t, "logger/availability", power["availability_topic"])
	on := configs["homeassistant/binary_sensor/logger/meter_1_on/config"]
	assert.Equal(t, "{{ 'ON' if value_json.value else 'OFF' }}", on["value_template"])
	assert.NotContains(t, on, "unit_of_measurement")
}

// Regression: every failed reconnect to a broker that is down was logged as an error.
func TestLogsALastingOutageOnce(t *testing.T) {
	t.Parallel()
	dialer := mocks.NewMockDialer(t)
	dialer.EXPECT().Dial(mock.Anything).Return(nil, errors.New("refused"))
	clk := clocktest.NewFake(start)
	var logs bytes.Buffer
	w, err := mqtt.New(mqtt.Deps{
		Settings: mqtt.Settings{Name: "broker", Topic: "logger"},
		Dialer:   dialer, Clock: clk, Log: zerolog.New(&logs),
	})
	require.NoError(t, err)
	input := make(chan []datasource.DataPoint)
	done := w.Start(context.Background(), input)
	for range 5 {
		input <- []datasource.DataPoint{{DeviceName: "pv", PointName: "power", Value: 1.0}}
		input <- nil // taken once the poll before it is done
		clk.Advance(time.Minute)
	}
	close(input)
	for err := range done {
		require.NoError(t, err)
	}
	assert.Equal(t, 2, strings.Count(logs.String(), `"level":"warn"`))
	assert.Equal(t, 1, strings.Count(logs.String(), `"level":"error"`))
	assert.Contains(t, logs.String(), `"level":"debug"`)
}
