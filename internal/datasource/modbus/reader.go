// Package modbus reads Modbus TCP/RTU devices.
package modbus

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/rs/zerolog"

	"github.com/dombyte/datalogger/internal/clock"
	"github.com/dombyte/datalogger/internal/datasource"
	"github.com/dombyte/datalogger/internal/datasource/poll"
)

var (
	// ErrMissingDependency is returned by New when a required dependency is missing.
	ErrMissingDependency = errors.New("modbus: missing dependency")

	// ErrInvalidSettings is returned by New for settings the reader cannot work with.
	ErrInvalidSettings = errors.New("modbus: invalid settings")
)

// Settings configures a Reader.
type Settings struct {
	Name         string
	PollInterval time.Duration
	RangeMode    bool     // read Ranges and decode points from them
	Ranges       []string // "start-end", inclusive; range mode only
	Points       []Point
}

// Point is one value read from the device.
type Point struct {
	Name         string
	Register     uint16
	Count        uint16 // registers to read; 0 means 1
	Type         string // int16/32/64, uint16/32/64, float32/64, bool, string
	FunctionCode uint8  // 1 coils, 2 discrete inputs, 3 holding, 4 input; one per device
	ByteOrder    string // ABCD (default), CDAB, BADC or DCBA
	Scale        float64
	Offset       float64
	Unit         string
}

// Deps are the dependencies of a Reader; all are required.
type Deps struct {
	Settings Settings
	Dialer   Dialer
	Clock    clock.Clock
	Log      zerolog.Logger
	Report   func(error) // the outcome of every poll, see poll.Loop
}

// Reader polls one Modbus device through its Bus. It connects on the first poll and
// reconnects after connection errors, so an unreachable device recovers without a
// restart.
type Reader struct {
	settings Settings
	dialer   Dialer
	clock    clock.Clock
	logger   zerolog.Logger
	report   func(error)
	ranges   []Range
	table    Table

	// Range mode: the registers of each range, reused by every poll, and where each point
	// (by index in Settings.Points) is in them.
	registers [][]uint16
	slots     []slot

	client       Client          // nil while disconnected
	failedPoints map[string]bool // points whose last read failed
}

// New creates a Reader; it does not connect.
func New(d Deps) (*Reader, error) {
	if err := checkDeps(d); err != nil {
		return nil, err
	}

	r := &Reader{
		settings: d.Settings,
		dialer:   d.Dialer,
		clock:    d.Clock,
		report:   d.Report,
		logger:   d.Log.With().Str("component", "modbus").Str("device", d.Settings.Name).Logger(),
		table:    tableOf(d.Settings.Points),

		failedPoints: make(map[string]bool),
	}

	if d.Settings.RangeMode {
		ranges, err := parseRanges(d.Settings.Ranges)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidSettings, err)
		}
		r.ranges = ranges
		if err := r.planSlots(); err != nil {
			return nil, err
		}
	}
	return r, nil
}

// slot is where the registers of a point are: in range rng, from offset on.
type slot struct {
	rng, offset int
}

// checkDeps reports missing dependencies and unusable settings.
func checkDeps(d Deps) error {
	var missing []string
	if d.Dialer == nil {
		missing = append(missing, "Dialer")
	}
	if d.Clock == nil {
		missing = append(missing, "Clock")
	}
	if d.Report == nil {
		missing = append(missing, "Report")
	}
	if len(missing) > 0 {
		return fmt.Errorf("%w: %s", ErrMissingDependency, strings.Join(missing, ", "))
	}
	if d.Settings.PollInterval <= 0 || len(d.Settings.Points) == 0 {
		return fmt.Errorf("%w: poll interval and points are required",
			ErrInvalidSettings)
	}
	return nil
}

// planSlots finds a range that holds all registers of every point and allocates the
// register buffer of every range.
func (r *Reader) planSlots() error {
	r.registers = make([][]uint16, len(r.ranges))
	for i, rng := range r.ranges {
		r.registers[i] = make([]uint16, int(rng.End)-int(rng.Start)+1)
	}
	r.slots = make([]slot, len(r.settings.Points))
	for i, p := range r.settings.Points {
		s, ok := r.slot(p)
		if !ok {
			return fmt.Errorf("%w: point '%s' register range %d-%d not covered by any range",
				ErrInvalidSettings, p.Name, p.Register, pointEnd(p))
		}
		r.slots[i] = s
	}
	return nil
}

// slot returns the first range that holds all registers of the point.
func (r *Reader) slot(p Point) (slot, bool) {
	end := pointEnd(p)
	for i, rng := range r.ranges {
		if p.Register >= rng.Start && end <= rng.End {
			return slot{rng: i, offset: int(p.Register - rng.Start)}, true
		}
	}
	return slot{}, false
}

// pointEnd returns the last register of a point.
func pointEnd(p Point) uint16 {
	return p.Register + registerCount(p) - 1
}

// registerCount returns the number of registers of a point (count 0 means 1).
func registerCount(p Point) uint16 {
	return max(p.Count, 1)
}

// Name returns the device name.
func (r *Reader) Name() string {
	return r.settings.Name
}

// Start starts the poll loop; the data channel is closed when the loop ends after ctx
// is cancelled.
func (r *Reader) Start(ctx context.Context) <-chan []datasource.DataPoint {
	dataCh := make(chan []datasource.DataPoint)
	go r.pollLoop(ctx, dataCh)
	return dataCh
}

// pollLoop polls until ctx is cancelled, then disconnects.
func (r *Reader) pollLoop(ctx context.Context, dataCh chan<- []datasource.DataPoint) {
	defer close(dataCh)
	defer r.disconnect()

	loop := poll.Loop{
		Interval: r.settings.PollInterval, Clock: r.clock, Log: r.logger,
		Poll: r.poll, Failed: r.pollFailed, Report: r.report,
	}
	loop.Run(ctx, dataCh)
}

// poll connects if needed and reads all points in the configured mode. Points that
// were read are returned even when err is set (direct mode).
func (r *Reader) poll(ctx context.Context) ([]datasource.DataPoint, error) {
	if r.client == nil {
		client, err := r.dialer.Dial(ctx)
		if err != nil {
			return nil, fmt.Errorf("connect: %w", err)
		}
		r.client = client
		r.logger.Debug().Msg("Connected to Modbus device")
	}

	if r.settings.RangeMode {
		return r.readRangeMode(ctx)
	}
	return r.readDirectMode(ctx)
}

// pollFailed drops a broken connection, so the next poll dials again.
func (r *Reader) pollFailed(err error) {
	if r.client != nil && isConnectionError(err) {
		r.logger.Debug().Msg("Connection lost, reconnecting on the next poll")
		r.disconnect()
	}
}

// disconnect closes the current connection, if any.
func (r *Reader) disconnect() {
	if r.client == nil {
		return
	}
	if err := r.client.Close(); err != nil {
		r.logger.Debug().Err(err).Msg("Closing Modbus connection failed")
	}
	r.client = nil
}

// isConnectionError reports whether err means the connection is broken or could not
// be opened. Timeouts (modbus.ErrRequestTimedOut) and Modbus exceptions keep the
// connection. EIO, ENXIO, ENODEV and EBADF are what a serial port that went away
// (an unplugged USB adapter) answers.
func isConnectionError(err error) bool {
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return true
	}
	broken := []error{
		errOpen, io.EOF, io.ErrUnexpectedEOF, net.ErrClosed,
		syscall.ECONNRESET, syscall.EPIPE,
		syscall.EIO, syscall.ENXIO, syscall.ENODEV, syscall.EBADF,
	}
	return slices.ContainsFunc(broken, func(target error) bool {
		return errors.Is(err, target)
	})
}
