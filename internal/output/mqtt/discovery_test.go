package mqtt_test

import (
	"bytes"
	"context"
	"strings"
	"testing"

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
