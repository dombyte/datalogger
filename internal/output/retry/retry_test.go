package retry

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dombyte/datalogger/internal/clock/clocktest"
)

func retrier(retryable bool, after time.Duration) *Retrier {
	return &Retrier{
		MaxRetries: 2, Delay: time.Second,
		Clock: clocktest.NewFake(time.Time{}), Log: zerolog.Nop(),
		Retryable:  func(error) bool { return retryable },
		RetryAfter: func(error) time.Duration { return after },
	}
}

func TestDelayDoublesAfterMaxRetriesUpToMaxWait(t *testing.T) {
	t.Parallel()
	r := retrier(true, 0)
	for attempt, want := range map[int]time.Duration{
		1: time.Second, 2: time.Second, 3: 2 * time.Second, 4: 4 * time.Second, 50: MaxWait,
	} {
		assert.Equal(t, want, r.delay(attempt, nil), "attempt %d", attempt)
	}
	assert.Equal(t, 5*time.Second, retrier(true, 5*time.Second).delay(1, nil))
	assert.Equal(t, MaxWait, retrier(true, time.Hour).delay(1, nil))
}

func TestDoStopsOnSuccessFatalErrorAndCancel(t *testing.T) {
	t.Parallel()
	failed := errors.New("failed")
	fail := func(context.Context) error { return failed }
	ok := func(context.Context) error { return nil }

	assert.NoError(t, retrier(true, 0).Do(context.Background(), ok))
	assert.ErrorContains(t, retrier(false, 0).Do(context.Background(), fail), "not retried")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := retrier(true, 0).Do(ctx, fail)
	assert.ErrorContains(t, err, "cancelled while retrying")
	assert.ErrorIs(t, err, failed)
}

func TestDoLogsAnOutageOnceAndTheRecovery(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	clk := clocktest.NewFake(time.Time{})
	r := retrier(true, 0)
	r.MaxRetries, r.Clock, r.Log = 1, clk, zerolog.New(&logs).Level(zerolog.InfoLevel)
	r.Messages = Messages{Retrying: "retrying", Unavailable: "down", Available: "back"}
	attempts := 0
	done := make(chan error)
	go func() {
		done <- r.Do(context.Background(), func(context.Context) error {
			if attempts++; attempts < 4 {
				return errors.New("failed")
			}
			return nil
		})
	}()
	for _, wait := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second} {
		require.Eventually(t, func() bool { return clk.Waiters() == 1 },
			time.Second, time.Millisecond)
		clk.Advance(wait)
	}
	require.NoError(t, <-done)

	for _, message := range []string{"retrying", "down", "back"} {
		assert.Equal(t, 1, strings.Count(logs.String(), `"message":"`+message+`"`), message)
	}
}
