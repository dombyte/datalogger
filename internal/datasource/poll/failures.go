package poll

import (
	"time"

	"github.com/rs/zerolog"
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

// Failures counts the failures of a reader in a row, backs off and logs them. The zero
// value is ready to use; one goroutine uses it.
type Failures struct {
	count int
	wait  time.Duration
}

// Failed grows the backoff and logs err: warnings with message, then one error with
// lasting at errorAfterFailures; a device that stays away is logged at debug until it
// is back.
func (f *Failures) Failed(log zerolog.Logger, err error, message, lasting string) {
	f.count++
	f.wait = min(max(f.wait*backoffFactor, initialBackoff), maxBackoff)

	level := zerolog.WarnLevel
	switch {
	case f.count == errorAfterFailures:
		level, message = zerolog.ErrorLevel, lasting
	case f.count > errorAfterFailures:
		level = zerolog.DebugLevel
	}
	log.WithLevel(level).Err(err).Int("failure_count", f.count).
		Stringer("retry_in", f.wait).Msg(message)
}

// Wait returns how long to wait before the next try, 0 after a success.
func (f *Failures) Wait() time.Duration {
	return f.wait
}

// Lasting reports whether the failures are a lasting run, which is logged at debug.
func (f *Failures) Lasting() bool {
	return f.count >= errorAfterFailures
}

// Reset ends the run of failures and returns how many there were.
func (f *Failures) Reset() int {
	count := f.count
	f.count, f.wait = 0, 0
	return count
}
