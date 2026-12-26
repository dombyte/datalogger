package app

import (
	"bytes"
	"context"
	"errors"
	"net"
	nethttp "net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/dombyte/datalogger/internal/clock"
	"github.com/dombyte/datalogger/internal/clock/clocktest"
	"github.com/dombyte/datalogger/internal/config"
	"github.com/dombyte/datalogger/internal/datasource"
	dsmocks "github.com/dombyte/datalogger/internal/datasource/mocks"
	"github.com/dombyte/datalogger/internal/output"
	outmocks "github.com/dombyte/datalogger/internal/output/mocks"
	"github.com/dombyte/datalogger/internal/transform"
)

// fakeSource returns a source whose reader sends points as one poll, then waits for
// ctx and closes; exprs maps point names to expressions.
func fakeSource(
	t *testing.T, name string, exprs map[string]string, points ...datasource.DataPoint,
) source {
	t.Helper()
	names := make([]string, 0, len(points))
	for _, dp := range points {
		names = append(names, dp.PointName)
	}
	tr, err := transform.New(transform.Settings{Device: name, Points: names, Exprs: exprs},
		zerolog.Nop())
	require.NoError(t, err)
	return source{reader: fakeReader(t, name, points...), transform: tr}
}

// fakeReader returns a reader mock that sends points, then waits for ctx and closes.
func fakeReader(t *testing.T, name string, points ...datasource.DataPoint) *dsmocks.MockDeviceReader {
	t.Helper()
	r := dsmocks.NewMockDeviceReader(t)
	r.EXPECT().Name().Return(name).Maybe()
	r.EXPECT().Start(mock.Anything).RunAndReturn(func(ctx context.Context) <-chan []datasource.DataPoint {
		ch := make(chan []datasource.DataPoint)
		go func() {
			defer close(ch)
			ch <- points
			<-ctx.Done()
		}()
		return ch
	}).Once()
	return r
}

// recorder is a writer mock that records points and batches until its input is
// closed.
type recorder struct {
	mu      sync.Mutex
	points  []datasource.DataPoint
	batches int
	err     error // sent when the input is closed
}

func (rec *recorder) got() []datasource.DataPoint {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return rec.points
}

func fakeWriter(t *testing.T, name string, rec *recorder) *outmocks.MockWriter {
	t.Helper()
	w := outmocks.NewMockWriter(t)
	w.EXPECT().Name().Return(name).Maybe()
	w.EXPECT().Start(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, in <-chan []datasource.DataPoint) <-chan error {
			done := make(chan error, 1)
			go func() {
				defer close(done)
				for batch := range in {
					rec.mu.Lock()
					rec.points = append(rec.points, batch...)
					rec.batches++
					rec.mu.Unlock()
				}
				if rec.err != nil {
					done <- rec.err
				}
			}()
			return done
		}).Once()
	return w
}

// noTransform returns a transformer without expressions.
func noTransform(t *testing.T) *transform.Transformer {
	t.Helper()
	tr, err := transform.New(transform.Settings{}, zerolog.Nop())
	require.NoError(t, err)
	return tr
}

func point(device string) datasource.DataPoint {
	return datasource.DataPoint{DeviceName: device, PointName: "p", Value: 1.0}
}

// runApp runs the app until the test cancels ctx; it returns Run's error channel.
func runApp(a *App) (context.CancelFunc, <-chan error) {
	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- a.Run(ctx) }()
	return cancel, runErr
}

func TestRoutesToListedOutputsAndDrainsOnShutdown(t *testing.T) {
	t.Parallel()
	all, onlyDev1 := &recorder{}, &recorder{}
	a := newApp(
		[]source{
			fakeSource(t, "dev1", nil, point("dev1"), point("dev1")),
			fakeSource(t, "dev2", nil, point("dev2")),
		},
		[]outputRoute{
			{writer: fakeWriter(t, "all", all), devices: []string{"dev1", "dev2"}, bufferSize: 10},
			{writer: fakeWriter(t, "dev1", onlyDev1), devices: []string{"dev1"}, bufferSize: 10},
		},
		zerolog.Nop(),
		clock.Real{},
	)

	cancel, runErr := runApp(a)
	require.Eventually(t, func() bool { return len(all.got()) == 3 }, time.Second, time.Millisecond)
	cancel()
	require.NoError(t, <-runErr)
	require.NoError(t, a.Shutdown(context.Background()))

	assert.Len(t, all.got(), 3)
	assert.Equal(t, []datasource.DataPoint{point("dev1"), point("dev1")}, onlyDev1.got())
	assert.Equal(t, 1, onlyDev1.batches, "one batch per poll")
}

func TestReaderThatStopsFailsRun(t *testing.T) {
	t.Parallel()
	r := dsmocks.NewMockDeviceReader(t)
	r.EXPECT().Name().Return("dev1").Maybe()
	r.EXPECT().Start(mock.Anything).RunAndReturn(func(context.Context) <-chan []datasource.DataPoint {
		ch := make(chan []datasource.DataPoint)
		close(ch)
		return ch
	}).Once()
	a := newApp([]source{{reader: r, transform: noTransform(t)}}, nil, zerolog.Nop(), clock.Real{})

	_, runErr := runApp(a)
	err := <-runErr
	require.ErrorIs(t, err, ErrComponentStopped)
	assert.ErrorContains(t, err, "device dev1")
	assert.NoError(t, a.Shutdown(context.Background()))
}

func TestWriterThatStopsFailsRunAndShutdown(t *testing.T) {
	t.Parallel()
	w := outmocks.NewMockWriter(t)
	w.EXPECT().Name().Return("broken").Maybe()
	w.EXPECT().Start(mock.Anything, mock.Anything).RunAndReturn(
		func(context.Context, <-chan []datasource.DataPoint) <-chan error {
			done := make(chan error, 1)
			done <- errors.New("disk full")
			close(done)
			return done
		}).Once()
	a := newApp(nil, []outputRoute{{writer: w, bufferSize: 1}}, zerolog.Nop(), clock.Real{})

	_, runErr := runApp(a)
	require.ErrorIs(t, <-runErr, ErrComponentStopped)
	assert.ErrorContains(t, a.Shutdown(context.Background()), "output broken: disk full")
}

// Regression: a writer that could not drain (an endpoint that hangs) held the shutdown
// until main's hard deadline killed the process with its files and connections open.
// At the drain deadline the writers are cancelled and stop cleanly.
func TestShutdownCancelsWritersAtDrainDeadline(t *testing.T) {
	t.Parallel()
	w := outmocks.NewMockWriter(t)
	w.EXPECT().Name().Return("stuck").Maybe()
	cancelled := make(chan struct{})
	w.EXPECT().Start(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, _ <-chan []datasource.DataPoint) <-chan error {
			done := make(chan error)
			go func() {
				defer close(done)
				<-ctx.Done() // never drains its input
				close(cancelled)
			}()
			return done
		}).Once()
	a := newApp(nil, []outputRoute{{writer: w, bufferSize: 1}}, zerolog.Nop(), clock.Real{})

	cancel, runErr := runApp(a)
	cancel()
	require.NoError(t, <-runErr)
	ctx, expire := context.WithCancel(context.Background())
	expire() // the drain deadline has passed
	require.ErrorIs(t, a.Shutdown(ctx), ErrDrainDeadline)
	select {
	case <-cancelled:
	default:
		t.Fatal("the writer was not cancelled")
	}
}

// Regression: the deadline warning also named outputs that had long stopped.
func TestDrainWarnsOnlyAboutRunningOutputs(t *testing.T) {
	t.Parallel()
	writer := func(name string, drains bool) *outmocks.MockWriter {
		w := outmocks.NewMockWriter(t)
		w.EXPECT().Name().Return(name).Maybe()
		w.EXPECT().Start(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, in <-chan []datasource.DataPoint) <-chan error {
				done := make(chan error)
				go func() {
					defer close(done)
					if drains {
						<-in // closed by Shutdown
						return
					}
					<-ctx.Done()
				}()
				return done
			}).Once()
		return w
	}
	var logs bytes.Buffer
	a := newApp(nil, []outputRoute{
		{writer: writer("stuck", false), bufferSize: 1},
		{writer: writer("quick", true), bufferSize: 1},
	}, zerolog.New(zerolog.SyncWriter(&logs)), clock.Real{})

	cancel, runErr := runApp(a)
	cancel()
	require.NoError(t, <-runErr)
	ctx, expire := context.WithCancel(context.Background())
	result := make(chan error)
	go func() { result <- a.Shutdown(ctx) }()
	require.Eventually(t, a.outputs[1].state.done.Load, time.Second, time.Millisecond)
	expire()

	require.ErrorIs(t, <-result, ErrDrainDeadline)
	assert.Contains(t, logs.String(), `"output":"stuck"`)
	assert.NotContains(t, logs.String(), `"output":"quick"`)
}

func TestRouteDropsOnlyForFullOutput(t *testing.T) {
	t.Parallel()
	data := make(chan []datasource.DataPoint, 1)
	data <- []datasource.DataPoint{point("dev1"), point("dev1"), point("dev1")}
	close(data)
	full := make(chan []datasource.DataPoint) // nobody reads
	roomy := make(chan []datasource.DataPoint, 1)

	route(data, deviceRoute{
		name: "dev1", transform: noTransform(t), state: &deviceState{},
		targets: []target{
			{name: "full", in: full, state: &outputState{}},
			{name: "roomy", in: roomy, state: &outputState{}},
		},
	}, clock.Real{}, zerolog.Nop())

	require.Len(t, roomy, 1, "one batch per poll")
	assert.Len(t, <-roomy, 3)
}

// Each output gets a batch of its own without its excluded points; a poll that has
// nothing left for an output sends nothing to it.
func TestRouteSendsFilteredCopyPerOutput(t *testing.T) {
	t.Parallel()
	a := datasource.DataPoint{DeviceName: "dev1", PointName: "a", Value: 1.0}
	b := datasource.DataPoint{DeviceName: "dev1", PointName: "b", Value: 2.0}
	data := make(chan []datasource.DataPoint, 2)
	data <- []datasource.DataPoint{a, b}
	data <- []datasource.DataPoint{b}
	close(data)
	all := make(chan []datasource.DataPoint, 2)
	noB := make(chan []datasource.DataPoint, 2)

	route(data, deviceRoute{
		name: "dev1", transform: noTransform(t), state: &deviceState{},
		targets: []target{
			{name: "all", in: all, state: &outputState{}},
			{name: "noB", in: noB, exclude: map[string]bool{"b": true}, state: &outputState{}},
		},
	}, clock.Real{}, zerolog.Nop())

	require.Len(t, noB, 1, "the second poll has nothing for noB")
	assert.Equal(t, []datasource.DataPoint{a}, <-noB)
	require.Len(t, all, 2)
	assert.Equal(t, []datasource.DataPoint{a, b}, <-all)
	assert.Equal(t, []datasource.DataPoint{b}, <-all)
}

// Regression: a stalled output logged one warning per dropped point (hundreds per
// second); now one warning per stall and one line with the count when it recovers.
func TestRouteLogsDropsOncePerStall(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	in := make(chan []datasource.DataPoint, 1)
	targets := []target{{name: "slow", in: in, state: &outputState{}}}
	log := zerolog.New(&logs)

	poll := []datasource.DataPoint{point("dev1"), point("dev1")}
	for range 3 {
		targets[0].send(poll, log) // the first fills the buffer, two polls are dropped
	}
	<-in
	targets[0].send(poll, log) // room again
	for range 2 {
		targets[0].send(poll, log) // a new stall
	}

	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	require.Len(t, lines, 3)
	assert.Contains(t, lines[0], `"level":"warn"`)
	assert.Contains(t, lines[1], `"dropped":4`)
	assert.Contains(t, lines[1], `"level":"info"`)
	assert.Contains(t, lines[2], `"level":"warn"`)
}

func TestNewFailsOnlyOnConfigurationErrors(t *testing.T) {
	t.Parallel()
	device := func(address string) config.Device {
		return config.Device{
			Name: "inverter", Type: "modbus", PollInterval: time.Second,
			Modbus: &config.ModbusConfig{
				Address: address, SlaveID: 1, RegisterMode: "direct",
			},
			Points: []config.Point{{Name: "p", Register: 1, Type: "uint16", Scale: 1}},
		}
	}
	clk := clocktest.NewFake(time.Now())

	_, err := New(&config.Config{Devices: []config.Device{device("invalid://x")}}, zerolog.Nop(), clk)
	assert.ErrorContains(t, err, "device inverter")

	// Nothing listens on port 1: the reader is created and connects in the background.
	a, err := New(&config.Config{Devices: []config.Device{device("tcp://127.0.0.1:1")}},
		zerolog.Nop(), clk)
	require.NoError(t, err)
	assert.Len(t, a.sources, 1)
}

func TestRouteTransformsAndExcludesPerOutput(t *testing.T) {
	t.Parallel()
	dp := func(name string, v any) datasource.DataPoint {
		return datasource.DataPoint{DeviceName: "solis", PointName: name, Value: v}
	}
	all, noText := &recorder{}, &recorder{}
	a := newApp(
		[]source{fakeSource(t, "solis",
			map[string]string{
				"power":  "points.dir == 1 ? value : -value",
				"status": `value == 3 ? "Generating" : "other"`,
			},
			dp("dir", 0.0), dp("power", 1200.0), dp("status", 3.0),
		)},
		[]outputRoute{
			{writer: fakeWriter(t, "all", all), devices: []string{"solis"}, bufferSize: 10},
			{
				writer: fakeWriter(t, "no_text", noText), devices: []string{"solis"},
				excludePoints: []string{"solis/status", "other/power"}, bufferSize: 10,
			},
		},
		zerolog.Nop(),
		clock.Real{},
	)

	cancel, runErr := runApp(a)
	require.Eventually(t, func() bool { return len(all.got()) == 3 && len(noText.got()) == 2 },
		time.Second, time.Millisecond)
	cancel()
	require.NoError(t, <-runErr)
	require.NoError(t, a.Shutdown(context.Background()))

	assert.Equal(t, []datasource.DataPoint{
		dp("dir", 0.0), dp("power", -1200.0), dp("status", "Generating"),
	}, all.got())
	assert.Equal(t, []datasource.DataPoint{dp("dir", 0.0), dp("power", -1200.0)}, noText.got(),
		"solis/status is excluded; other/power belongs to another device")
}

func TestNewFailsOnInvalidExpression(t *testing.T) {
	t.Parallel()
	d := config.Device{
		Name: "meter", Type: "http", PollInterval: time.Second, Timeout: time.Second,
		HTTP: &config.HTTPConfig{
			Address: "http://localhost", Method: "GET", ResponseType: "json",
		},
		Points: []config.Point{{Name: "p", JSONPath: "p", Scale: 1, Expr: "points.q"}},
	}

	_, err := New(&config.Config{Devices: []config.Device{d}}, zerolog.Nop(),
		clocktest.NewFake(time.Now()))

	require.ErrorIs(t, err, transform.ErrInvalidExpression)
	assert.ErrorContains(t, err, "device meter")
}

func TestExampleConfigExpressionsCompile(t *testing.T) {
	t.Parallel()
	cfg, err := config.Load("../../example/config.yaml")
	require.NoError(t, err)

	for _, d := range cfg.Devices {
		_, err := createSource(d, cfg.Lookups, nil, zerolog.Nop(), clocktest.NewFake(time.Now()))
		assert.NoError(t, err, "device %s", d.Name)
	}
}

func TestNewCreatesEveryOutputType(t *testing.T) {
	t.Parallel()
	device := config.Device{
		Name: "meter", Type: "http", PollInterval: time.Second, Timeout: time.Second,
		HTTP: &config.HTTPConfig{
			Address: "http://localhost", Method: "GET", ResponseType: "json",
		},
		Points: []config.Point{{Name: "p", JSONPath: "p", Scale: 1}},
	}
	csvOut := config.Output{
		Name: "csv", Type: "csv", Devices: []string{"meter"},
		Csv: &config.CsvConfig{FilePath: filepath.Join(t.TempDir(), "data.csv")},
	}
	influxOut := config.Output{
		Name: "influx", Type: "influxdb", BufferSize: 5,
		Influxdb: &config.InfluxdbConfig{Address: "http://db:8181", Token: "t", Database: "d"},
	}
	mqttOut := config.Output{
		Name: "mqtt", Type: "mqtt",
		Mqtt: &config.MqttConfig{Address: "tcp://broker:1883", ClientID: "c"},
	}
	apiOut := config.Output{
		Name: "api", Type: "api",
		API: &config.APIConfig{Listen: "127.0.0.1:0"},
	}
	hookOut := config.Output{
		Name: "hook", Type: "webhook",
		Webhook: &config.WebhookConfig{URL: "https://example.com/hook"},
	}
	clk := clocktest.NewFake(time.Now())

	a, err := New(&config.Config{
		Devices: []config.Device{device},
		Outputs: []config.Output{csvOut, influxOut, mqttOut, apiOut, hookOut},
	}, zerolog.Nop(), clk)
	require.NoError(t, err, "constructors do not connect")
	require.Len(t, a.outputs, 5)
	assert.Equal(t, defaultBufferSize, a.outputs[0].bufferSize)
	assert.Equal(t, 5, a.outputs[1].bufferSize)
	stopWriter(t, a.outputs[3].writer) // releases the bound port

	busy, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = busy.Close() }()

	for name, change := range map[string]func(*config.Output){
		"unknown output type": func(o *config.Output) { o.Type = "kafka" },
		// The blocks are pointers: each case sets its own instead of changing the shared one.
		"influxdb address": func(o *config.Output) {
			*o = influxOut
			o.Influxdb = &config.InfluxdbConfig{Token: "t", Database: "d"}
		},
		"mqtt scheme": func(o *config.Output) {
			*o = mqttOut
			o.Mqtt = &config.MqttConfig{Address: "http://broker", ClientID: "c"}
		},
		"api port in use": func(o *config.Output) {
			*o = apiOut
			o.API = &config.APIConfig{Listen: busy.Addr().String()}
		},
		"webhook scheme": func(o *config.Output) {
			*o = hookOut
			o.Webhook = &config.WebhookConfig{URL: "ftp://example.com/hook"}
		},
	} {
		out := csvOut
		change(&out)
		_, err := New(&config.Config{Devices: []config.Device{device}, Outputs: []config.Output{out}},
			zerolog.Nop(), clk)
		assert.ErrorContains(t, err, "output "+out.Name, name)
	}

	device.Type = "snmp"
	_, err = New(&config.Config{Devices: []config.Device{device}}, zerolog.Nop(), clk)
	assert.ErrorContains(t, err, `unknown device type "snmp"`)
}

// stopWriter starts w with a closed input and waits until it stopped.
func stopWriter(t *testing.T, w output.Writer) {
	t.Helper()
	in := make(chan []datasource.DataPoint)
	close(in)
	for err := range w.Start(context.Background(), in) {
		require.NoError(t, err)
	}
}

// Modbus devices on one serial port share one bus with the largest timeout of its
// devices, a TCP device has its own; they run and stop with the readers.
func TestNewSharesSerialPort(t *testing.T) {
	t.Parallel()
	device := func(name, address string, timeout time.Duration) config.Device {
		return config.Device{
			Name: name, Type: "modbus", PollInterval: time.Second, Timeout: timeout,
			Modbus: &config.ModbusConfig{
				Address: address, SlaveID: 1, Speed: 9600, RegisterMode: "direct",
			},
			Points: []config.Point{{Name: "p", Register: 1, Type: "uint16", Scale: 1}},
		}
	}
	shared := func(name string) config.Device {
		d := device(name, "tcp://127.0.0.1:2", 2*time.Second)
		d.Modbus.SharedConnection = true
		return d
	}
	const port = "rtu:///dev/datalogger-test-missing"
	var logs bytes.Buffer
	a, err := New(&config.Config{Devices: []config.Device{
		device("meter", port, time.Second),
		device("inverter", port, 3*time.Second),
		device("gateway", "tcp://127.0.0.1:1", time.Second),
		// RTU frames through a TCP gateway share their bus like a serial port.
		device("rtu-a", "rtuovertcp://127.0.0.1:1", time.Second),
		device("rtu-b", "rtuovertcp://127.0.0.1:1", time.Second),
		// TCP devices with shared_connection share one connection to their gateway.
		shared("tcp-a"), shared("tcp-b"),
	}}, zerolog.New(zerolog.SyncWriter(&logs)), clocktest.NewFake(time.Now()))
	require.NoError(t, err)
	require.Len(t, a.buses, 4, "the serial port, the TCP device, the RTU and the TCP gateway")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.NoError(t, a.Run(ctx))
	require.NoError(t, a.Shutdown(context.Background()), "the readers stop before their bus")
	assert.Contains(t, logs.String(), // read after Shutdown: the readers log too
		`"port":"`+port+`","devices":["meter","inverter"],"timeout":"3s"`)
	assert.Contains(t, logs.String(), `"port":"rtuovertcp://127.0.0.1:1","devices":["rtu-a","rtu-b"]`)
	assert.Contains(t, logs.String(),
		`"address":"tcp://127.0.0.1:2","devices":["tcp-a","tcp-b"],"timeout":"2s"`)
}

// A point without byte_order takes the device's; its own wins.
func TestModbusPointsTakeDeviceByteOrder(t *testing.T) {
	t.Parallel()
	points := modbusPoints([]config.Point{
		{Name: "a", Type: "uint32", Count: 2},
		{Name: "b", Type: "uint32", Count: 2, ByteOrder: "BADC"},
	}, "CDAB")
	assert.Equal(t, "CDAB", points[0].ByteOrder)
	assert.Equal(t, "BADC", points[1].ByteOrder)
}

// Status reports the polls of a device and the queue of an output; an output whose
// queue holds polls without moving counts its stall from the first call that saw it.
func TestStatusReportsStalledOutput(t *testing.T) {
	t.Parallel()
	clk := clocktest.NewFake(time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC))
	w := outmocks.NewMockWriter(t)
	w.EXPECT().Name().Return("db").Maybe()
	r := dsmocks.NewMockDeviceReader(t)
	r.EXPECT().Name().Return("meter")
	a := newApp([]source{{reader: r, transform: noTransform(t)}},
		[]outputRoute{{writer: w, devices: []string{"meter"}, bufferSize: 4}},
		zerolog.Nop(), clk)

	s := a.sources[0].state
	s.polled(3, clk.Now())
	target := a.targets("meter", map[string]chan<- []datasource.DataPoint{"db": a.inputs[0]})[0]
	target.send([]datasource.DataPoint{point("meter")}, zerolog.Nop())

	first := a.Status()
	require.Len(t, first.Devices, 1)
	assert.Equal(t, int64(1), first.Devices[0].Polls)
	assert.Equal(t, int64(3), first.Devices[0].Points)
	require.NotNil(t, first.Devices[0].LastPoll)
	assert.Equal(t, 1, first.Outputs[0].Queued)
	assert.Zero(t, first.Outputs[0].StalledSeconds)

	clk.Advance(6 * time.Minute)
	stuck := a.Status()
	assert.Equal(t, int64(360), stuck.Outputs[0].StalledSeconds)
	assert.NotEmpty(t, stuck.Problems())

	<-a.inputs[0] // the writer takes the poll
	clk.Advance(time.Minute)
	assert.Zero(t, a.Status().Outputs[0].StalledSeconds)
}

// Status shows the failed polls of a device in a row until one succeeds.
func TestStatusReportsDeviceFailures(t *testing.T) {
	t.Parallel()
	r := dsmocks.NewMockDeviceReader(t)
	r.EXPECT().Name().Return("meter")
	a := newApp([]source{{reader: r, transform: noTransform(t)}}, nil, zerolog.Nop(), clock.Real{})

	s := a.sources[0].state
	s.report(errors.New("timeout"))
	s.report(errors.New("refused"))
	d := a.Status().Devices[0]
	assert.Equal(t, int64(2), d.Failures)
	assert.Equal(t, "refused", d.LastError)

	s.report(nil)
	d = a.Status().Devices[0]
	assert.Zero(t, d.Failures)
	assert.Empty(t, d.LastError)
}

// An output with a spool loses no poll while its writer takes nothing: its queue of one
// poll is full, the rest waits on disk and follows in order once the writer reads again.
func TestSpoolKeepsPollsWhileWriterIsStuck(t *testing.T) {
	t.Parallel()
	sp, err := createSpool(config.Output{
		Name: "db", Spool: &config.SpoolConfig{Dir: t.TempDir()},
	}, zerolog.Nop(), clock.Real{})
	require.NoError(t, err)

	gate := make(chan struct{})
	rec := &recorder{}
	w := outmocks.NewMockWriter(t)
	w.EXPECT().Name().Return("db").Maybe()
	w.EXPECT().Start(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, in <-chan []datasource.DataPoint) <-chan error {
			done := make(chan error)
			go func() {
				defer close(done)
				<-gate // stuck until the test opens the gate
				for batch := range in {
					rec.mu.Lock()
					rec.points = append(rec.points, batch...)
					rec.mu.Unlock()
				}
			}()
			return done
		}).Once()
	a := newApp(
		[]source{
			fakeSource(t, "dev1", nil, point("dev1")),
			fakeSource(t, "dev2", nil, point("dev2")),
			fakeSource(t, "dev3", nil, point("dev3")),
		},
		[]outputRoute{{
			writer: w, devices: []string{"dev1", "dev2", "dev3"}, bufferSize: 1, spool: sp,
		}},
		zerolog.Nop(), clock.Real{},
	)

	cancel, runErr := runApp(a)
	require.Eventually(t, func() bool {
		st := a.Status().Outputs[0]
		return st.Queued == 1 && st.Spooled == 2
	}, time.Second, time.Millisecond, "one poll queued, two on disk")
	assert.Zero(t, a.Status().Outputs[0].Dropped)

	close(gate)
	require.Eventually(t, func() bool { return len(rec.got()) == 3 }, time.Second, time.Millisecond)
	cancel()
	require.NoError(t, <-runErr)
	require.NoError(t, a.Shutdown(context.Background()))
	assert.Zero(t, sp.Backlog())
}

func TestCreateSpool(t *testing.T) {
	t.Parallel()
	sp, err := createSpool(config.Output{Name: "db"}, zerolog.Nop(), clock.Real{})
	require.NoError(t, err)
	assert.Nil(t, sp, "no spool configured")

	file := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(file, nil, 0o600))
	_, err = createSpool(config.Output{Name: "db", Spool: &config.SpoolConfig{Dir: file}},
		zerolog.Nop(), clock.Real{})
	assert.ErrorContains(t, err, "spool: create directory")
}

// Regression: a spooled output kept buffer_size polls (1000) in memory before any
// reached the disk, so a restart during an outage lost them.
func TestSpooledOutputKeepsOnlyAFewPollsInMemory(t *testing.T) {
	t.Parallel()
	routes, err := createOutputs(&config.Config{Outputs: []config.Output{{
		Name: "hook", Type: "webhook", BufferSize: 1000,
		Webhook: &config.WebhookConfig{URL: "http://collector"},
		Spool:   &config.SpoolConfig{Dir: t.TempDir()},
	}}}, zerolog.Nop(), clock.Real{})
	require.NoError(t, err)
	assert.Equal(t, spooledBufferSize, routes[0].bufferSize)
}

// A Home Assistant value outlives three poll intervals and a timeout, at least a minute.
func TestExpireAfterFollowsPollInterval(t *testing.T) {
	t.Parallel()
	got := expireAfter([]config.Device{
		{Name: "fast", PollInterval: time.Second, Timeout: 3 * time.Second},
		{Name: "slow", PollInterval: time.Minute, Timeout: 10 * time.Second},
		{Name: "pushed", Type: "mqtt"},
		{
			Name: "direct", PollInterval: 10 * time.Second, Timeout: 3 * time.Second,
			Modbus: &config.ModbusConfig{RegisterMode: "direct"},
			Points: make([]config.Point, 100),
		},
	})
	assert.Equal(t, map[string]time.Duration{
		"fast": time.Minute, "slow": 190 * time.Second, "direct": 330 * time.Second,
	}, got)
}

// -once gives up on a device that does not answer within a minute.
func TestReadOnceGivesUpAtTheDeadline(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	server := httptest.NewServer(nethttp.HandlerFunc(
		func(nethttp.ResponseWriter, *nethttp.Request) { <-release }))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) }) // runs before server.Close

	clk := clocktest.NewFake(time.Now())
	done := make(chan []Reading, 1)
	go func() {
		readings, err := ReadOnce(context.Background(), &config.Config{Devices: []config.Device{{
			Name: "meter", Type: "http", PollInterval: time.Hour, Timeout: time.Hour,
			HTTP:   &config.HTTPConfig{Address: server.URL, Method: "GET", ResponseType: "text"},
			Points: []config.Point{{Name: "v", Scale: 1}},
		}}}, zerolog.Nop(), clk)
		assert.NoError(t, err)
		done <- readings
	}()
	require.Eventually(t, func() bool { return clk.Waiters() >= 1 },
		time.Second, time.Millisecond)
	clk.Advance(onceTimeout)

	readings := <-done
	require.Len(t, readings, 1)
	assert.ErrorIs(t, readings[0].Err, errNoPoll)
	assert.Equal(t, []string{"v"}, readings[0].Missing)
}
