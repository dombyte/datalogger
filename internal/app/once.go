package app

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/dombyte/datalogger/internal/clock"
	"github.com/dombyte/datalogger/internal/config"
	"github.com/dombyte/datalogger/internal/datasource"
	"github.com/dombyte/datalogger/internal/datasource/modbus"
	"github.com/dombyte/datalogger/internal/transform"
)

// onceTimeout bounds the wait for a device whose poll does not end (many points, each
// with its own timeout).
const onceTimeout = time.Minute

// errNoPoll is the error of a device whose poll did not end in time.
var errNoPoll = errors.New("app: no poll finished in time")

// Reading is what one poll of a device returned.
type Reading struct {
	Device  string
	Points  []datasource.DataPoint // after their expressions
	Missing []string               // configured points without a value
	Err     error                  // why the poll failed, nil if it succeeded
}

// probe is a device that is polled once.
type probe struct {
	device    config.Device
	reader    datasource.DeviceReader
	transform *transform.Transformer
	outcome   chan error // the outcome of the first poll
}

// ReadOnce polls every device of cfg once, all at the same time, and returns their
// readings in the order of the config. No output is created, so nothing is written.
// An error means the config cannot be run; a device that fails has its error in its
// Reading.
func ReadOnce(
	ctx context.Context, cfg *config.Config, log zerolog.Logger, clk clock.Clock,
) ([]Reading, error) {
	buses, err := createBuses(cfg.Devices, log)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	probes := make([]probe, len(cfg.Devices))
	for i, d := range cfg.Devices {
		if probes[i], err = createProbe(d, cfg.Lookups, buses, log, clk); err != nil {
			return nil, fmt.Errorf("%w: device %s: %w", ErrInvalidConfig, d.Name, err)
		}
	}

	stopBuses := startBuses(buses)
	defer stopBuses()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	readings := make([]Reading, len(probes))
	done := make(chan struct{})
	deadline := clk.After(onceTimeout)
	go func() {
		defer close(done)
		select {
		case <-deadline:
			cancel()
		case <-ctx.Done():
		}
	}()
	pollAll(ctx, probes, readings)
	cancel()
	<-done
	return readings, nil
}

// createProbe creates the reader and the transformer of a device.
func createProbe(
	d config.Device,
	lookups map[string]map[int]string,
	buses map[string]*modbus.Bus,
	log zerolog.Logger,
	clk clock.Clock,
) (probe, error) {
	p := probe{device: d, outcome: make(chan error, 1)}
	// Only the first poll counts; later ones must not block the reader.
	report := func(err error) {
		select {
		case p.outcome <- err:
		default:
		}
	}
	var err error
	if p.reader, err = createReader(d, buses, log, clk, report); err != nil {
		return probe{}, err
	}
	p.transform, err = createTransformer(d, lookups, log)
	return p, err
}

// startBuses starts every Modbus connection once and returns the function that stops
// them and waits for them.
func startBuses(byDevice map[string]*modbus.Bus) func() {
	ctx, cancel := context.WithCancel(context.Background())
	var started []*modbus.Bus
	var done []<-chan struct{}
	for _, bus := range byDevice {
		if !slices.Contains(started, bus) {
			started = append(started, bus)
			done = append(done, bus.Start(ctx))
		}
	}
	return func() {
		cancel()
		for _, d := range done {
			<-d
		}
	}
}

// pollAll reads every probe at the same time into readings.
func pollAll(ctx context.Context, probes []probe, readings []Reading) {
	var wg sync.WaitGroup
	for i, p := range probes {
		wg.Go(func() { readings[i] = p.read(ctx) })
	}
	wg.Wait()
}

// read starts the reader, takes its first poll and stops it.
func (p probe) read(ctx context.Context) Reading {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	data := p.reader.Start(ctx)
	points, err := p.firstPoll(ctx, data)
	cancel()
	// Unblocks a reader that already polls again; a poll cut off by the deadline sends
	// what it read only now.
	for batch := range data {
		if points == nil {
			points = batch
		}
	}

	r := Reading{Device: p.device.Name, Points: p.transform.Apply(points), Err: err}
	r.Missing = missingPoints(p.device.Points, r.Points)
	return r
}

// firstPoll waits for the outcome of the first poll and returns its points.
func (p probe) firstPoll(
	ctx context.Context, data <-chan []datasource.DataPoint,
) ([]datasource.DataPoint, error) {
	var points []datasource.DataPoint
	for {
		select {
		case batch, open := <-data:
			if open {
				points = batch
			}
		// A reader reports after it sent the points, so they are here already.
		case err := <-p.outcome:
			return points, err
		case <-ctx.Done():
			return points, errNoPoll
		}
	}
}

// missingPoints returns the names of the configured points that have no value.
func missingPoints(configured []config.Point, got []datasource.DataPoint) []string {
	var missing []string
	for _, c := range configured {
		has := slices.ContainsFunc(got, func(p datasource.DataPoint) bool {
			return p.PointName == c.Name
		})
		if !has {
			missing = append(missing, c.Name)
		}
	}
	return missing
}
