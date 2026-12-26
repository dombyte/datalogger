package mqtt_test

import (
	"bytes"
	"context"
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

// Two points with one Home Assistant ID replace each other there; that is warned about.
func TestWarnsAboutASharedDiscoveryID(t *testing.T) {
	t.Parallel()
	dialer := mocks.NewMockDialer(t)
	p, _ := session(t)
	dialer.EXPECT().Dial(mock.Anything).Return(p, nil).Once()
	published(p, nil)
	p.EXPECT().Disconnect(mock.Anything).Return(nil).Once()
	var logs bytes.Buffer
	w, err := mqtt.New(mqtt.Deps{
		Settings: mqtt.Settings{Name: "broker", Topic: "logger", DiscoveryPrefix: "ha"},
		Dialer:   dialer, Clock: clocktest.NewFake(start), Log: zerolog.New(&logs),
	})
	require.NoError(t, err)
	input := make(chan []datasource.DataPoint)
	done := w.Start(context.Background(), input)
	input <- []datasource.DataPoint{
		{DeviceName: "pv", PointName: "east_power", Value: 1.0},
		{DeviceName: "pv_east", PointName: "power", Value: 2.0},
	}
	close(input)
	for err := range done {
		require.NoError(t, err)
	}
	assert.Equal(t, 1, strings.Count(logs.String(), "same Home Assistant ID"))
}

// expire_after comes from the device; a device without one never expires.
func TestDiscoveryExpireAfter(t *testing.T) {
	t.Parallel()
	dialer := mocks.NewMockDialer(t)
	p, _ := session(t)
	dialer.EXPECT().Dial(mock.Anything).Return(p, nil).Once()
	sent := map[string]string{} // by topic; QoS 0 publishes one after the other
	p.EXPECT().Publish(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, m *paho.Publish) (*paho.PublishResponse, error) {
			sent[m.Topic] = string(m.Payload)
			return &paho.PublishResponse{}, nil
		})
	p.EXPECT().Disconnect(mock.Anything).Return(nil).Once()
	w, err := mqtt.New(mqtt.Deps{
		Settings: mqtt.Settings{
			Name: "broker", Topic: "logger", DiscoveryPrefix: "ha",
			ExpireAfter: map[string]time.Duration{"pv": 90 * time.Second},
		},
		Dialer: dialer, Clock: clocktest.NewFake(start), Log: zerolog.Nop(),
	})
	require.NoError(t, err)
	input := make(chan []datasource.DataPoint)
	done := w.Start(context.Background(), input)
	input <- []datasource.DataPoint{
		{DeviceName: "pv", PointName: "power", Value: 1.0},
		{DeviceName: "plug", PointName: "power", Value: 2.0},
	}
	close(input)
	for err := range done {
		require.NoError(t, err)
	}
	assert.Contains(t, sent["ha/sensor/logger/pv_power/config"], `"expire_after":90`)
	assert.NotContains(t, sent["ha/sensor/logger/plug_power/config"], "expire_after")
}
