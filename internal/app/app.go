// Package app is the composition root: it creates readers and writers from the
// config, routes data points between them and runs the producers-first shutdown.
package app

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/rs/zerolog"

	"github.com/dombyte/datalogger/internal/clock"
	"github.com/dombyte/datalogger/internal/config"
	"github.com/dombyte/datalogger/internal/datasource"
	"github.com/dombyte/datalogger/internal/datasource/modbus"
	"github.com/dombyte/datalogger/internal/output"
	"github.com/dombyte/datalogger/internal/spool"
	"github.com/dombyte/datalogger/internal/transform"
)

const (
	// defaultBufferSize is the output channel size in polls when buffer_size is not set.
	defaultBufferSize = 1000

	// bytesPerMB converts max_size_mb.
	bytesPerMB = 1 << 20

	// defaultSpoolMB is the size limit of a spool file when max_size_mb is not set.
	defaultSpoolMB = 100

	// spoolBuffer is the queue in front of a spool in polls: the spool only appends to
	// a file, so it takes polls quickly and needs no buffer_size of its own.
	spoolBuffer = 64

	// spooledBufferSize is the output channel size in polls of an output with a spool,
	// instead of buffer_size: what is queued in memory is lost on a restart.
	spooledBufferSize = 8

	// pathSeparator separates device and point in exclude_points ("device/point").
	pathSeparator = "/"
)

var (
	// ErrComponentStopped is returned by Run when a reader or writer stops on its own.
	ErrComponentStopped = errors.New("app: component stopped unexpectedly")

	// ErrInvalidConfig marks a New error caused by a setting that can never work (an
	// address or expression the libraries reject), unlike a file or port that cannot be
	// opened now and may work on the next start.
	ErrInvalidConfig = errors.New("app: invalid configuration")

	// ErrDrainDeadline is returned by Shutdown when the writers were stopped before they
	// had written everything that was queued.
	ErrDrainDeadline = errors.New("app: outputs stopped at the shutdown deadline")
)

// source is a reader with the transformer that is applied to each of its polls.
type source struct {
	reader    datasource.DeviceReader
	transform *transform.Transformer
	state     *deviceState // set by createSource, else by newApp
}

// outputRoute is a writer with the devices it accepts, the points it skips
// ("device/point") and its input buffer size in polls.
type outputRoute struct {
	writer        output.Writer
	devices       []string
	excludePoints []string
	bufferSize    int
	state         *outputState // set by newApp
	// spool keeps the polls on disk while the writer does not take them; nil without
	// one. spoolIn is its queue, created by newApp.
	spool   *spool.Spool
	spoolIn chan []datasource.DataPoint
}

// App runs all readers and writers of one config.
type App struct {
	sources []source
	outputs []outputRoute
	buses   []*modbus.Bus // Modbus connections, one per serial port or TCP device
	log     zerolog.Logger
	clock   clock.Clock

	// inputs are the queues of the outputs, by index in outputs; created by newApp, so
	// Status can read them before and during Run.
	inputs   []chan []datasource.DataPoint
	statusMu sync.Mutex // the progress of the outputs, see Status

	cancelBuses   context.CancelFunc
	busesDone     []<-chan struct{}
	cancelSources context.CancelFunc
	cancelOutputs context.CancelFunc
	routers       sync.WaitGroup
	writers       sync.WaitGroup
	stopping      atomic.Bool

	mu        sync.Mutex
	writerErr error
}

// New creates every reader and writer of cfg. An error means the config cannot be run
// (for example an address the client library rejects); devices and brokers that are
// unreachable are not an error, the components connect in the background.
func New(cfg *config.Config, log zerolog.Logger, clk clock.Clock) (*App, error) {
	buses, err := createBuses(cfg.Devices, log)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	sources := make([]source, 0, len(cfg.Devices))
	for _, d := range cfg.Devices {
		s, err := createSource(d, cfg.Lookups, buses, log, clk)
		if err != nil {
			return nil, fmt.Errorf("%w: device %s: %w", ErrInvalidConfig, d.Name, err)
		}
		sources = append(sources, s)
	}

	outputs, err := createOutputs(cfg, log, clk)
	if err != nil {
		return nil, err
	}

	a := newApp(sources, outputs, log, clk)
	// A serial port's bus is shared by its devices: start it once.
	for _, bus := range buses {
		if !slices.Contains(a.buses, bus) {
			a.buses = append(a.buses, bus)
		}
	}
	return a, nil
}

// Check builds everything New builds that has no side effects: the Modbus connections,
// the readers, the expressions and the InfluxDB, MQTT and webhook writers. CSV files are
// not opened and API ports not bound, so a running instance is not disturbed. Nothing
// connects; an error wraps ErrInvalidConfig.
func Check(cfg *config.Config, log zerolog.Logger) error {
	buses, err := createBuses(cfg.Devices, log)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	for _, d := range cfg.Devices {
		if _, err := createSource(d, cfg.Lookups, buses, log, clock.Real{}); err != nil {
			return fmt.Errorf("%w: device %s: %w", ErrInvalidConfig, d.Name, err)
		}
	}
	return checkOutputs(cfg, log)
}

// checkOutputs creates the writers whose construction has no side effects; a CSV file
// or an API port would be opened. Not started, a writer holds no connection.
func checkOutputs(cfg *config.Config, log zerolog.Logger) error {
	for _, o := range cfg.Outputs {
		if o.Type == "csv" || o.Type == "api" {
			continue
		}
		if _, err := createWriter(o, cfg.Devices, log, clock.Real{}); err != nil {
			return outputError(o, err)
		}
	}
	return nil
}

// createOutputs creates the writer of every output with its route.
func createOutputs(
	cfg *config.Config,
	log zerolog.Logger,
	clk clock.Clock,
) ([]outputRoute, error) {
	routes := make([]outputRoute, 0, len(cfg.Outputs))
	for _, o := range cfg.Outputs {
		w, err := createWriter(o, cfg.Devices, log, clk)
		if err != nil {
			return nil, outputError(o, err)
		}
		sp, err := createSpool(o, log, clk)
		if err != nil {
			return nil, fmt.Errorf("output %s: %w", o.Name, err) // a directory may work later
		}
		bufferSize := o.BufferSize
		if bufferSize <= 0 {
			bufferSize = defaultBufferSize
		}
		if sp != nil {
			bufferSize = spooledBufferSize
		}
		routes = append(routes, outputRoute{
			writer: w, devices: o.Devices, excludePoints: o.ExcludePoints, bufferSize: bufferSize,
			spool: sp,
		})
	}
	return routes, nil
}

// createSpool opens the spool of an output, nil if it has none.
func createSpool(o config.Output, log zerolog.Logger, clk clock.Clock) (*spool.Spool, error) {
	if o.Spool == nil {
		return nil, nil
	}
	sizeMB := o.Spool.MaxSizeMB
	if sizeMB <= 0 {
		sizeMB = defaultSpoolMB
	}
	return spool.New(spool.Deps{
		Settings: spool.Settings{
			Name:     o.Name,
			Path:     filepath.Join(o.Spool.Dir, o.Name+".spool"),
			MaxBytes: int64(sizeMB) * bytesPerMB,
		},
		Clock: clk,
		Log:   log,
	})
}

// outputError wraps the construction error of an output: a CSV file or an API port
// that cannot be opened may work on the next start; the settings of every other output
// type were rejected by its library (ErrInvalidConfig).
func outputError(o config.Output, err error) error {
	if o.Type == "csv" || o.Type == "api" {
		return fmt.Errorf("output %s: %w", o.Name, err)
	}
	return fmt.Errorf("%w: output %s: %w", ErrInvalidConfig, o.Name, err)
}

// newApp wires already created components and creates the output queues; tests use it
// with mocks.
func newApp(
	sources []source, outputs []outputRoute, log zerolog.Logger, clk clock.Clock,
) *App {
	for i := range sources {
		if sources[i].state == nil { // createSource made it for the reader to report to
			sources[i].state = &deviceState{}
		}
	}
	inputs := make([]chan []datasource.DataPoint, len(outputs))
	for i := range outputs {
		outputs[i].state = &outputState{}
		inputs[i] = make(chan []datasource.DataPoint, outputs[i].bufferSize)
		if outputs[i].spool != nil {
			outputs[i].spoolIn = make(chan []datasource.DataPoint, spoolBuffer)
		}
	}
	return &App{
		sources: sources,
		outputs: outputs,
		inputs:  inputs,
		clock:   clk,
		log:     log.With().Str("component", "app").Logger(),
	}
}

// Run starts all components and blocks until ctx is cancelled (nil) or a component
// stops on its own (ErrComponentStopped). Call Shutdown afterwards in both cases.
func (a *App) Run(ctx context.Context) error {
	busCtx, cancelBuses := context.WithCancel(context.Background())
	sourceCtx, cancelSources := context.WithCancel(context.Background())
	outputCtx, cancelOutputs := context.WithCancel(context.Background())
	a.cancelBuses, a.cancelSources, a.cancelOutputs = cancelBuses, cancelSources, cancelOutputs

	failed := make(chan error, len(a.sources)+len(a.outputs))
	inputs := a.startWriters(outputCtx, failed)
	// Before the readers, which send their requests to the buses.
	for _, bus := range a.buses {
		a.busesDone = append(a.busesDone, bus.Start(busCtx))
	}
	a.startReaders(sourceCtx, inputs, failed)
	a.log.Info().Int("devices", len(a.sources)).Int("outputs", len(a.outputs)).
		Msg("Datalogger started")

	select {
	case <-ctx.Done():
		a.log.Info().Msg("Shutdown signal received")
		return nil
	case err := <-failed:
		return err
	}
}

// Shutdown stops the readers first, lets the writers drain what is queued and waits
// for them to finish. When ctx ends first, the writers are cancelled: they drop what is
// left, close their resources and stop, so the process still exits cleanly. It returns
// the errors of writers that failed and ErrDrainDeadline if ctx ended the drain.
func (a *App) Shutdown(ctx context.Context) error {
	a.stopping.Store(true)
	a.log.Info().Msg("Stopping data sources")
	a.cancelSources()
	a.routers.Wait() // quick: readers abandon reads in flight
	// After the readers: a reader in its last poll still uses its bus. The buses finish
	// their request in flight while the outputs drain.
	a.cancelBuses()

	a.log.Info().Msg("Draining outputs")
	for i, in := range a.inputs {
		if sp := a.outputs[i].spoolIn; sp != nil {
			close(sp) // the spool closes the writer's input
			continue
		}
		close(in)
	}
	err := a.drain(ctx)
	a.cancelOutputs()
	a.waitBuses(ctx)

	a.mu.Lock()
	defer a.mu.Unlock()
	return errors.Join(a.writerErr, err)
}

// drain waits for the writers; when ctx ends first it cancels them, logs what was still
// queued and waits for them to stop.
func (a *App) drain(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		a.writers.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
	}
	for i, in := range a.inputs {
		if a.outputs[i].state.done.Load() {
			continue
		}
		a.log.Warn().Str("output", a.outputs[i].writer.Name()).Int("queued_polls", len(in)).
			Msg("Shutdown deadline reached, stopping output without draining")
	}
	a.cancelOutputs()
	<-done
	return ErrDrainDeadline
}

// waitBuses waits until the buses closed their connections, at most until ctx ends: a
// bus may still finish a read nobody waits for, and the process exit closes its
// connection too.
func (a *App) waitBuses(ctx context.Context) {
	for _, done := range a.busesDone {
		select {
		case <-done:
		case <-ctx.Done():
			a.log.Warn().Msg("Modbus connection still busy at the shutdown deadline")
			return
		}
	}
}

// startWriters starts every writer and returns its input channels by name. A writer
// that stops before Shutdown closed its input is reported on failed.
func (a *App) startWriters(
	ctx context.Context,
	failed chan<- error,
) map[string]chan<- []datasource.DataPoint {
	inputs := make(map[string]chan<- []datasource.DataPoint, len(a.outputs))
	for i, o := range a.outputs {
		in := a.inputs[i]
		inputs[o.writer.Name()] = in
		if o.spool != nil {
			// The routers send to the spool; it feeds the writer and closes its input.
			inputs[o.writer.Name()] = o.spoolIn
			spoolDone := o.spool.Start(ctx, o.spoolIn, in)
			a.writers.Go(func() { <-spoolDone })
		}

		done := o.writer.Start(ctx, in)
		a.writers.Add(1)
		go a.watchWriter(o, done, failed)
	}
	return inputs
}

// watchWriter waits for a writer to finish and records why it stopped.
func (a *App) watchWriter(o outputRoute, done <-chan error, failed chan<- error) {
	defer a.writers.Done()
	defer o.state.done.Store(true)
	name := o.writer.Name()

	var err error
	for e := range done {
		err = errors.Join(err, e)
	}
	if err != nil {
		a.log.Error().Err(err).Str("output", name).Msg("Output writer failed")
		a.mu.Lock()
		a.writerErr = errors.Join(a.writerErr, fmt.Errorf("output %s: %w", name, err))
		a.mu.Unlock()
	}
	if !a.stopping.Load() {
		o.state.stopped.Store(true)
		failed <- fmt.Errorf("%w: output %s", ErrComponentStopped, name)
	}
}

// startReaders starts every reader with a router that transforms its polls and copies
// the points to the outputs that list the device.
func (a *App) startReaders(
	ctx context.Context,
	inputs map[string]chan<- []datasource.DataPoint,
	failed chan<- error,
) {
	for _, s := range a.sources {
		name := s.reader.Name()
		d := deviceRoute{
			name: name, transform: s.transform, targets: a.targets(name, inputs), state: s.state,
		}
		data := s.reader.Start(ctx)
		a.routers.Add(1)
		go func() {
			defer a.routers.Done()
			route(data, d, a.clock, a.log)
			if ctx.Err() == nil {
				s.state.stopped.Store(true)
				failed <- fmt.Errorf("%w: device %s", ErrComponentStopped, name)
			}
		}()
	}
}

// targets returns the outputs that accept the device, each with the points of the
// device it skips.
func (a *App) targets(device string, inputs map[string]chan<- []datasource.DataPoint) []target {
	var targets []target
	for _, o := range a.outputs {
		if !slices.Contains(o.devices, device) {
			continue
		}
		t := target{
			name: o.writer.Name(), in: inputs[o.writer.Name()], exclude: map[string]bool{},
			state: o.state,
		}
		for _, entry := range o.excludePoints {
			if d, point, _ := strings.Cut(entry, pathSeparator); d == device {
				t.exclude[point] = true
			}
		}
		targets = append(targets, t)
	}
	return targets
}
