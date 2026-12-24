// Package retry sends the batch of an output until it is accepted: it waits out an
// endpoint that is unavailable instead of dropping the batch.
package retry

import (
	"context"
	"fmt"
	"time"

	"github.com/rs/zerolog"

	"github.com/dombyte/datalogger/internal/clock"
)

const (
	// MaxWait bounds the wait between attempts, also one the endpoint asks for: an
	// endpoint that is back is noticed within a minute.
	MaxWait = time.Minute

	// backoffFactor doubles the wait between attempts while the endpoint is unavailable.
	backoffFactor = 2
)

// Messages are the log messages of an output.
type Messages struct {
	Retrying    string // a failed attempt
	Unavailable string // MaxRetries retries failed
	Available   string // accepted after it counted as unavailable
}

// Retrier retries the sends of one output; all fields are required. It is used by one
// goroutine.
type Retrier struct {
	MaxRetries int           // retries at Delay before the endpoint counts as unavailable
	Delay      time.Duration // wait between these retries
	Clock      clock.Clock
	Log        zerolog.Logger
	Messages   Messages
	// Retryable reports whether an attempt may succeed when repeated.
	Retryable func(error) bool
	// RetryAfter returns the wait the endpoint asked for with its error, or 0.
	RetryAfter func(error) time.Duration

	unavailable bool // an attempt failed MaxRetries retries and is still retried
}

// Do calls send until it succeeds, fails with an error a retry cannot fix, or ctx ends.
// The first MaxRetries retries wait Delay; then the endpoint counts as unavailable:
// that is logged once and the wait doubles up to MaxWait. Meanwhile the input of the
// output fills and the router drops (or spools) new polls, so an outage costs the
// newest polls, not every batch.
func (r *Retrier) Do(ctx context.Context, send func(context.Context) error) error {
	for attempt := 1; ; attempt++ {
		err := send(ctx)
		if err == nil {
			r.available(attempt)
			return nil
		}
		if !r.Retryable(err) {
			return fmt.Errorf("not retried: %w", err)
		}
		delay := r.delay(attempt, err)
		r.log(attempt, delay, err)
		if !clock.Sleep(ctx, r.Clock, delay) {
			return fmt.Errorf("cancelled while retrying: %w", err)
		}
	}
}

// delay returns the wait before the next attempt; a longer wait the endpoint asked for
// (at most MaxWait) wins: retrying earlier only adds load to a server that is busy.
func (r *Retrier) delay(attempt int, err error) time.Duration {
	delay := r.Delay
	for i := r.MaxRetries; i < attempt && delay < MaxWait; i++ {
		delay *= backoffFactor
	}
	delay = max(r.Delay, min(delay, MaxWait))
	return max(delay, min(r.RetryAfter(err), MaxWait))
}

// log logs a failed attempt: a warning per retry at Delay, one error when the endpoint
// counts as unavailable, then debug until an attempt succeeds.
func (r *Retrier) log(attempt int, delay time.Duration, err error) {
	event := r.Log.Debug()
	msg := r.Messages.Retrying
	switch {
	case attempt <= r.MaxRetries:
		event = r.Log.Warn()
	case !r.unavailable:
		r.unavailable = true
		event = r.Log.Error()
		msg = r.Messages.Unavailable
	}
	event.Int("attempt", attempt+1).Stringer("retry_in", delay).Err(err).Msg(msg)
}

// available logs at info when the endpoint is back after it counted as unavailable.
func (r *Retrier) available(attempts int) {
	if r.unavailable {
		r.unavailable = false
		r.Log.Info().Int("attempts", attempts).Msg(r.Messages.Available)
	}
}
