package poll

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dombyte/datalogger/internal/clock/clocktest"
	"github.com/dombyte/datalogger/internal/datasource"
)

func TestPollFailuresAreLoggedOnce(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	var seen int
	l := &Loop{
		Log:    zerolog.New(&logs).Level(zerolog.DebugLevel),
		Failed: func(error) { seen++ },
	}

	for range errorAfterFailures + 1 {
		l.failed(errors.New("timeout"))
	}
	l.succeeded(8)

	var lines []map[string]any
	for line := range strings.Lines(logs.String()) {
		var entry map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &entry))
		lines = append(lines, entry)
	}
	require.Len(t, lines, errorAfterFailures+2)
	assert.Equal(t, errorAfterFailures+1, seen, "the reader hears of every failure")

	tests := []struct {
		level   string
		retryIn string
	}{
		{"warn", "100ms"},
		{"warn", "200ms"},
		{"error", "400ms"},
		{"debug", "800ms"},
	}
	for i, tt := range tests {
		assert.Equal(t, tt.level, lines[i]["level"], "failure %d", i+1)
		assert.Equal(t, tt.retryIn, lines[i]["retry_in"], "failure %d", i+1)
		assert.InDelta(t, i+1, lines[i]["failure_count"], 0)
	}
	recovered := lines[errorAfterFailures+1]
	assert.Equal(t, "info", recovered["level"])
	assert.InDelta(t, errorAfterFailures+1, recovered["failures"], 0)
	assert.InDelta(t, 8, recovered["points"], 0)
}

// A poll cancelled by shutdown says nothing about the device: it is not reported.
func TestCancelledPollIsNotReported(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	l := &Loop{
		Log:    zerolog.Nop(),
		Report: func(error) { t.Error("reported") },
		Poll: func(context.Context) ([]datasource.DataPoint, error) {
			return nil, context.Canceled
		},
	}
	l.pollOnce(ctx, nil)
}

// Run polls at once, retries a failed poll after the backoff, then polls on the tick;
// points read with an error are sent too.
func TestRunPollsRetriesAndSends(t *testing.T) {
	t.Parallel()
	clk := clocktest.NewFake(time.Time{})
	failed := errors.New("timeout")
	results := []error{failed, nil, nil}
	polls := 0
	reports := make(chan error, len(results))
	l := &Loop{
		Interval: time.Hour, Clock: clk, Log: zerolog.Nop(), Failed: func(error) {}, Report: func(err error) { reports <- err },
		Poll: func(context.Context) ([]datasource.DataPoint, error) {
			err := results[polls]
			polls++
			return []datasource.DataPoint{{Value: polls}}, err
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	data := make(chan []datasource.DataPoint)
	done := make(chan struct{})
	go func() {
		defer close(done)
		l.Run(ctx, data)
	}()
	advance := func(waiters int, d time.Duration) {
		require.Eventually(t, func() bool { return clk.Waiters() >= waiters },
			time.Second, time.Millisecond)
		clk.Advance(d)
	}

	assert.Equal(t, 1, (<-data)[0].Value, "sent although the poll failed")
	advance(2, initialBackoff) // ticker + backoff
	assert.Equal(t, 2, (<-data)[0].Value)
	advance(1, time.Hour)
	assert.Equal(t, 3, (<-data)[0].Value)
	cancel()
	<-done
	for _, want := range results {
		assert.Equal(t, want, <-reports)
	}
}
