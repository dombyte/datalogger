// Package poll runs the poll loop of a device reader: poll, send, back off after a
// failure and log it.
package poll

import (
	"context"
	"time"

	"github.com/rs/zerolog"

	"github.com/dombyte/datalogger/internal/clock"
	"github.com/dombyte/datalogger/internal/datasource"
)

const (
	// Backoff after failed polls: starts at initialBackoff and doubles up to maxBackoff.
	initialBackoff = 100 * time.Millisecond
	maxBackoff     = 30 * time.Second
	backoffFactor  = 2

	// errorAfterFailures is the failed poll in a row that is logged at error; the ones
	// before it, which the next poll may recover from, are warnings.
	errorAfterFailures = 3
)

// Loop polls one device; all fields are required. It is used by one goroutine.
type Loop struct {
	Interval time.Duration
	Clock    clock.Clock
	Log      zerolog.Logger // names the component and the device
	// Poll reads the device. Points it returns with an error were read and are sent.
	Poll func(ctx context.Context) ([]datasource.DataPoint, error)
	// Failed lets the reader drop a broken connection after a failed poll.
	Failed func(err error)
	// Report gets the outcome of every poll (nil on success), after its points were
	// sent. A poll cancelled by shutdown has none.
	Report func(err error)

	failCount int
	backoff   time.Duration
}

// Run polls at once and on every tick until ctx is cancelled. After a failed poll the
// next one runs when the backoff has passed, not on the next tick: the backoff is the
// time to the retry, also with a long poll interval.
func (l *Loop) Run(ctx context.Context, data chan<- []datasource.DataPoint) {
	ticker := l.Clock.NewTicker(l.Interval)
	defer ticker.Stop()

	// The first poll runs at once: with a long poll interval the first data would
	// otherwise arrive one interval after the start.
	for ctx.Err() == nil {
		l.pollOnce(ctx, data)
		if !l.waitNext(ctx, ticker) {
			return
		}
	}
}

// waitNext waits for the next poll: the backoff after a failed poll, else the next
// tick. It returns false when ctx ends first.
func (l *Loop) waitNext(ctx context.Context, ticker clock.Ticker) bool {
	if l.backoff > 0 {
		l.Log.Debug().Stringer("wait", l.backoff).Msg("Waiting before retry after a failure")
		if !clock.Sleep(ctx, l.Clock, l.backoff) {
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

// pollOnce polls and sends what was read as one batch, also during shutdown: the router
// reads until the reader closes the channel, so data that was already read is never
// lost. A poll without points sends nothing.
func (l *Loop) pollOnce(ctx context.Context, data chan<- []datasource.DataPoint) {
	l.Log.Debug().Msg("Starting poll")
	points, err := l.Poll(ctx)
	cancelled := err != nil && ctx.Err() != nil
	switch {
	case err == nil:
		l.succeeded(len(points))
	case cancelled:
		l.Log.Debug().Err(err).Msg("Poll cancelled during shutdown")
	default:
		l.failed(err)
	}
	if len(points) > 0 {
		data <- points
	}
	if !cancelled {
		l.Report(err)
	}
}

// failed grows the backoff and logs the error: warnings, then one error at
// errorAfterFailures; a device that stays away is logged at debug until it is back.
func (l *Loop) failed(err error) {
	l.failCount++
	l.backoff = min(max(l.backoff*backoffFactor, initialBackoff), maxBackoff)

	level, msg := zerolog.WarnLevel, "Poll failed"
	switch {
	case l.failCount == errorAfterFailures:
		level, msg = zerolog.ErrorLevel, "Poll keeps failing, further failures are logged at debug"
	case l.failCount > errorAfterFailures:
		level = zerolog.DebugLevel
	}
	l.Log.WithLevel(level).Err(err).Int("failure_count", l.failCount).
		Stringer("retry_in", l.backoff).Msg(msg)
	l.Failed(err)
}

// succeeded resets the backoff and logs a recovery at info.
func (l *Loop) succeeded(points int) {
	if l.failCount > 0 {
		l.Log.Info().Int("failures", l.failCount).Int("points", points).
			Msg("Poll recovered from previous error")
	} else {
		l.Log.Debug().Int("points", points).Msg("Poll completed")
	}
	l.failCount = 0
	l.backoff = 0
}
