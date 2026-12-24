// Package influxdb writes data points to InfluxDB 3 in batches.
package influxdb

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/InfluxCommunity/influxdb3-go/v2/influxdb3"
	"github.com/rs/zerolog"

	"github.com/dombyte/datalogger/internal/clock"
	"github.com/dombyte/datalogger/internal/datasource"
	"github.com/dombyte/datalogger/internal/output/retry"
)

// Defaults for settings that are 0.
const (
	DefaultBatchSize    = 10000
	DefaultBatchTimeout = 1 * time.Second
	DefaultMaxRetries   = 3
	DefaultRetryDelay   = 1 * time.Second
)

const (
	// maxBatchBytes writes a batch before it is full: InfluxDB refuses a request body
	// above 10 MB (its default), and a refused batch is dropped.
	maxBatchBytes = 8 << 20
)

// ErrMissingDependency is returned by New when a required dependency is missing.
var ErrMissingDependency = errors.New("influxdb: missing dependency")

// Settings configures a Writer; zero values use the defaults.
type Settings struct {
	Name         string
	BatchSize    int // lines per write: one per poll, one per read in Modbus direct mode
	BatchTimeout time.Duration
	MaxRetries   int
	RetryDelay   time.Duration
}

// Deps are the dependencies of a Writer; all are required.
type Deps struct {
	Settings Settings
	Client   Client
	Clock    clock.Clock
	Log      zerolog.Logger
}

// Writer batches polls and writes them with retries. Schema: one line per timestamp of a
// poll (one per poll, one per read in Modbus direct mode), table = device, one field per
// point, no tags.
type Writer struct {
	settings Settings
	client   Client
	clock    clock.Clock
	logger   zerolog.Logger
	// batch is the line protocol of the batch, encoded once when a poll is added, so a
	// retry sends the same bytes again; lines counts its lines (one per timestamp of a
	// poll).
	batch   []byte
	lines   int
	columns map[column]*columnType
	failed  bool // the previous batch failed
	partial bool // the server rejected lines of the previous batch
	retrier retry.Retrier
}

// column is a field column of a device's table: one point.
type column struct {
	device, point string
}

// columnType is the field type a column was first written with in this run.
type columnType struct {
	name     string
	mismatch bool // the last value of the column had another type
}

// New creates a Writer; it does not connect.
func New(d Deps) (*Writer, error) {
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

	s := d.Settings
	s.BatchSize = orDefault(s.BatchSize, DefaultBatchSize)
	s.BatchTimeout = orDefault(s.BatchTimeout, DefaultBatchTimeout)
	s.MaxRetries = orDefault(s.MaxRetries, DefaultMaxRetries)
	s.RetryDelay = orDefault(s.RetryDelay, DefaultRetryDelay)

	w := &Writer{
		settings: s,
		client:   d.Client,
		clock:    d.Clock,
		logger:   d.Log.With().Str("component", "influxdb").Str("output", s.Name).Logger(),
		columns:  make(map[column]*columnType),
	}
	w.retrier = retry.Retrier{
		MaxRetries: s.MaxRetries, Delay: s.RetryDelay, Clock: d.Clock, Log: w.logger,
		Messages: retry.Messages{
			Retrying:    "Retrying batch write",
			Unavailable: "InfluxDB unavailable, keeping the batch and retrying until it is written",
			Available:   "InfluxDB available again, batch written",
		},
		Retryable: retryable, RetryAfter: retryAfter,
	}
	return w, nil
}

// orDefault returns def for values <= 0.
func orDefault[T int | time.Duration](v, def T) T {
	if v <= 0 {
		return def
	}
	return v
}

// Name returns the output name.
func (w *Writer) Name() string {
	return w.settings.Name
}

// Start batches points until input is closed, writes the last batch, closes the client
// and closes the returned channel. A full batch is written at once, a partial one every
// BatchTimeout.
func (w *Writer) Start(ctx context.Context, input <-chan []datasource.DataPoint) <-chan error {
	done := make(chan error, 1)
	go func() {
		defer close(done)
		defer w.closeClient()
		w.loop(ctx, input)
	}()
	return done
}

// loop is the batching loop.
func (w *Writer) loop(ctx context.Context, input <-chan []datasource.DataPoint) {
	ticker := w.clock.NewTicker(w.settings.BatchTimeout)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			if w.lines > 0 {
				w.logger.Warn().Int("lines", w.lines).Msg("Dropping batch, output cancelled")
			}
			return
		case points, ok := <-input:
			if !ok {
				w.flush(ctx)
				return
			}
			w.addAll(ctx, points)
		case <-ticker.C():
			w.flush(ctx)
		}
	}
}

// addAll appends the poll to the batch, one line per timestamp, and writes the batch
// when it is full.
func (w *Writer) addAll(ctx context.Context, points []datasource.DataPoint) {
	for _, group := range byTimestamp(points) {
		if row := w.newRow(group); row != nil {
			w.appendLine(row)
		}
	}
	if w.lines >= w.settings.BatchSize || len(w.batch) >= maxBatchBytes {
		w.flush(ctx)
	}
}

// appendLine encodes a row and appends it to the batch. A row that cannot be encoded is
// skipped, so it cannot fail the batch of every device; one without a value line
// protocol can store (only NaN or ±Inf) encodes to nothing.
func (w *Writer) appendLine(row *influxdb3.Point) {
	line, err := row.MarshalBinary(influxdb3.Nanosecond)
	switch {
	case err != nil:
		w.logger.Warn().Err(err).Msg("Skipping line that cannot be encoded")
	case len(line) > 0:
		w.batch = append(w.batch, line...)
		w.lines++
	}
}

// byTimestamp splits a poll into the points of each timestamp, in the order the
// timestamps first appear: a Modbus range-mode or HTTP poll has one timestamp, a
// direct-mode poll one per read.
func byTimestamp(points []datasource.DataPoint) [][]datasource.DataPoint {
	first := points[0].Timestamp
	if !slices.ContainsFunc(points, func(dp datasource.DataPoint) bool {
		return !dp.Timestamp.Equal(first)
	}) {
		return [][]datasource.DataPoint{points}
	}
	var groups [][]datasource.DataPoint
	index := make(map[int64]int) // UnixNano → group
	for _, dp := range points {
		key := dp.Timestamp.UnixNano()
		i, ok := index[key]
		if !ok {
			i = len(groups)
			index[key] = i
			groups = append(groups, nil)
		}
		groups[i] = append(groups[i], dp)
	}
	return groups
}

// newRow maps the points of one device and timestamp onto one line: table = device,
// one field per point. It returns nil when no point can be written.
func (w *Writer) newRow(points []datasource.DataPoint) *influxdb3.Point {
	row := influxdb3.NewPointWithMeasurement(points[0].DeviceName).
		SetTimestamp(points[0].Timestamp)
	fields := 0
	for _, dp := range points {
		if w.writable(dp) {
			row.SetField(dp.PointName, dp.Value)
			fields++
		}
	}
	if fields == 0 {
		return nil
	}
	return row
}

// writable reports whether the value of dp is written. A value line protocol cannot
// encode, or one whose type differs from the type its column was first written with,
// is skipped: InfluxDB would reject the line, and with it the whole poll.
func (w *Writer) writable(dp datasource.DataPoint) bool {
	if dp.Value == nil {
		return false // no reading: the column stays empty in this row
	}
	typ, ok := fieldType(dp.Value)
	if !ok {
		w.logger.Warn().Str("device", dp.DeviceName).Str("point", dp.PointName).
			Str("type", fmt.Sprintf("%T", dp.Value)).
			Msg("Skipping point with a value InfluxDB cannot store")
		return false
	}
	return w.checkType(column{device: dp.DeviceName, point: dp.PointName}, typ)
}

// fieldType returns the InfluxDB field type of a value line protocol can encode.
func fieldType(v any) (string, bool) {
	switch v.(type) {
	case float64:
		return "float", true
	case int64:
		return "integer", true
	case uint64:
		return "uinteger", true
	case bool:
		return "boolean", true
	case string:
		return "string", true
	default:
		return "", false
	}
}

// checkType records the first type of a column and reports whether typ matches it. A
// mismatch is warned about once, then logged at debug, and at info when it matches again.
// After a restart the column may already have another type on the server; that line is
// rejected by the server and logged as a partial write.
func (w *Writer) checkType(c column, typ string) bool {
	col, ok := w.columns[c]
	if !ok {
		w.columns[c] = &columnType{name: typ}
		return true
	}
	if typ == col.name {
		if col.mismatch {
			col.mismatch = false
			w.logger.Info().Str("device", c.device).Str("point", c.point).
				Msg("Point has its column type again")
		}
		return true
	}
	level := zerolog.WarnLevel
	if col.mismatch {
		level = zerolog.DebugLevel
	}
	col.mismatch = true
	w.logger.WithLevel(level).Str("device", c.device).Str("point", c.point).
		Str("column_type", col.name).Str("value_type", typ).
		Msg("Skipping value whose type differs from its column")
	return false
}

// flush writes the batch with retries; after the last retry the batch is dropped. A
// partial write counts as written: the server stored every line it did not reject.
func (w *Writer) flush(ctx context.Context) {
	if w.lines == 0 {
		return
	}
	defer func() { w.batch, w.lines = w.batch[:0], 0 }()

	log := w.logger.With().Int("lines", w.lines).Logger()
	err := w.retrier.Do(ctx, w.write)
	var partialErr *influxdb3.PartialWriteError
	if errors.As(err, &partialErr) {
		w.logRejected(log, partialErr)
		err = nil
	} else if err == nil && w.partial {
		log.Info().Msg("InfluxDB accepts every line again")
		w.partial = false
	}

	switch {
	case err != nil:
		log.Error().Err(err).Msg("Dropping batch after failed writes")
		w.failed = true
	case w.failed:
		log.Info().Msg("Wrote batch to InfluxDB (recovered from previous error)")
		w.failed = false
	default:
		log.Debug().Msg("Wrote batch to InfluxDB")
	}
}

// logRejected logs the lines of a partial write: a warning with the first rejected line,
// then at debug while every batch has rejected lines, so a lasting cause (e.g. a column
// type conflict) does not log once per batch.
func (w *Writer) logRejected(log zerolog.Logger, err *influxdb3.PartialWriteError) {
	level := zerolog.WarnLevel
	if w.partial {
		level = zerolog.DebugLevel
	}
	w.partial = true
	first := err.LineErrors[0] // the client only returns a PartialWriteError with lines
	log.WithLevel(level).Int("rejected", len(err.LineErrors)).Int("line", first.LineNumber).
		Str("error", first.ErrorMessage).Str("original_line", first.OriginalLine).
		Msg("InfluxDB rejected lines of the batch, stored the rest")
}

// write sends the batch once.
func (w *Writer) write(ctx context.Context) error {
	return w.client.Write(ctx, w.batch, influxdb3.WithPrecision(influxdb3.Nanosecond))
}

// retryAfter returns the Retry-After of a 429 or 503 answer, 0 without one.
func retryAfter(err error) time.Duration {
	var serverErr *influxdb3.ServerError
	if !errors.As(err, &serverErr) {
		return 0
	}
	// Capped before the conversion, which would overflow for huge values.
	seconds := min(max(serverErr.RetryAfter, 0), int(retry.MaxWait/time.Second))
	return time.Duration(seconds) * time.Second
}

// retryable reports whether a write may succeed when repeated: network errors, server
// errors (5xx) and 429. Other HTTP errors (bad token, unknown database, rejected lines
// of a partial write) and errors of the client itself fail the same way again.
func retryable(err error) bool {
	var serverErr *influxdb3.ServerError
	if errors.As(err, &serverErr) {
		return serverErr.StatusCode >= http.StatusInternalServerError ||
			serverErr.StatusCode == http.StatusTooManyRequests
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}

// closeClient releases the client.
func (w *Writer) closeClient() {
	if err := w.client.Close(); err != nil {
		w.logger.Warn().Err(err).Msg("Closing InfluxDB client failed")
	}
}
