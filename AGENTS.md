# Agent Documentation

This file is the complete guide for working on datalogger: what the program does, how it is
built, and the rules every change follows (architecture, errors, logging, code style,
testing, tooling, Git workflow, review). It needs no other document.

Keywords: **MUST** = blocker if violated, **SHOULD** = fix unless there is a written
reason, **MAY** = allowed option. When code and this file disagree, fix one of them in
the same change.

**Current state:** the code follows every rule below; open gaps are listed in section 13
and fixed in their own `refactor/` or `fix/` branches, not inside feature work.

---

## 1. Project Overview

Datalogger polls or subscribes to **devices** and forwards every reading to one or more **outputs**.

- **Inputs:** Modbus TCP/RTU (direct or range register reads), HTTP APIs (JSON via gjson
  paths, or the whole body as text), MQTT v5 topics (values like HTTP).
- **Outputs:** InfluxDB 3.x, MQTT, CSV files (with age-based rotation), a read-only HTTP
  API with the latest value of every point, a webhook that pushes readings as JSON to an
  HTTP endpoint.
- **Transforms:** a point may have an `expr` (expr-lang) that changes its value after a
  poll, using the other points of that poll and named lookup tables.
- **Routing:** each output lists the devices it accepts; every reading of such a device is
  copied to that output, except the points it lists in `exclude_points`.
- **Timestamps** are taken when the data is received from the device (not when the poll
  starts), in UTC: per read in Modbus direct mode; one per poll in Modbus range mode (its
  last chunk) and for HTTP (the response). MQTT: one per message, when it arrives.
- **Runtime:** a single binary configured by one YAML file (`-config`), no database of its
  own; the only HTTP server is the optional `api` output. Shipped as binaries, `.deb`/
  `.rpm` packages with a systemd service and a multi-arch `scratch` image on ghcr.io.

---

## 2. Tools

```bash
make check                                                # ./scripts/pre-commit.sh, check-only
golangci-lint fmt --config .golangci.yml                  # gofumpt + goimports
golangci-lint run --config .golangci.yml                  # full linter set (section 10)
go tool deadcode -test ./...                              # unused exported code
go tool govulncheck ./...                                 # known vulnerabilities
go test -race ./...                                       # all unit tests, as in CI
go tool mockery                                           # regenerate mocks (.mockery.yaml)
make build                                                # ./datalogger with version info (ldflags)
./datalogger -config config.yaml [-debug]                 # run; -version prints build info
./datalogger -check -config config.yaml                   # validate (app.Check), exit 0 or 2
./datalogger -once -config config.yaml                    # poll each device once (app.ReadOnce)
docker compose -f docker-compose.dev.yaml up --build      # local image with ./config.yaml, ./test-dump
```

- CI: `.github/workflows/checks.yml` (PRs, pushes to main, reused by the release; see
  section 11.1).
- Release: push a `vX.Y.Z` (or `vX.Y.Z-rcN`) tag on `main`; `release.yml` runs the
  checks, then goreleaser (`.goreleaser.yaml`) builds archives, `.deb`/`.rpm` packages
  (linux only, nfpm) and `ghcr.io/dombyte/datalogger` images (linux/amd64, arm64, arm/v7).
- Go tools: mockery, deadcode and govulncheck are `tool` directives in `go.mod`, run with
  `go tool <name>`, so Renovate updates them with the modules. Golangci-lint is not one
  (its maintainers advise against it); it is installed locally and pinned in CI.
- Mocks: mockery v3 runs as a Go tool. Every interface is listed in `.mockery.yaml` (`Mock<Interface>`,
  `NewMock<Interface>(t)`); the output in `<pkg>/mocks` is never edited by hand, and CI
  fails when it differs from a fresh generation. Tests that use a package's mocks are
  black-box tests (`package <pkg>_test`), because the mocks import the package.

---

## 3. Project Structure

```
cmd/datalogger/          main: flags, logger, build info, config, signal context, exit code;
                         startup test runs run() end to end (HTTP device, CSV output, SIGINT)
internal/app/            composition root: Create* factories (config → Settings), routing,
                         Run/Shutdown
internal/config/         Config structs (viper/mapstructure), Load() (defaults + Validate)
internal/clock/          Clock interface (Now, tickers, After) + Sleep; clocktest/ fake
internal/status/         status snapshot, health rule, Unix socket server and client
internal/spool/          store and forward of an output: polls on disk while it is down
internal/datasource/     DataPoint type, DeviceReader interface
  poll/                  poll loop of the readers: send, backoff, failure log (Failures)
  mqtt/                  MQTT v5 input: subscribes, one batch per message, reconnect
  payload/               points from what a device sends: JSON (gjson) or text
  modbus/                Modbus TCP/RTU reader: direct + range mode, chunking, reconnect;
                         Bus: one connection (TCP device or shared serial port)
  http/                  HTTP reader: GET/POST, headers/body
internal/transform/      point expressions (expr-lang): compile at startup, Apply per poll
internal/mqttconn/       MQTT v5 connections (TCP/TLS), shared by reader and writer
internal/httpreq/        outgoing HTTP requests: headers, URLs without secrets, redirects
internal/output/         Writer interface
  retry/                 retries of a batch until the endpoint accepts it
  csv/                   CSV writer: buffered rows, rotation by max_age, backup cleanup
  influxdb/              InfluxDB 3 writer: batching, retries, v3 write API
  mqtt/                  MQTT v5 writer (paho.golang): one topic per point, JSON payload
  api/                   HTTP API: latest value per point in memory, read-only JSON
  webhook/               webhook writer: JSON array per request, backlog batching, retries
internal/**/mocks/       mockery output
example/                 config.yaml (full reference) and docker-compose.yaml for users
packaging/               .deb/.rpm only: systemd unit (/usr/bin/datalogger, user
                         datalogger) and the install/remove scripts (nfpm in .goreleaser.yaml)
scripts/pre-commit.sh    local checks (make check)
```

Each reader/writer package has its own `Settings` (and `Point`) struct, a `Deps` struct
validated by `New` (`ErrMissingDependency`), small interfaces for its client (`Client`,
`Dialer`, `Publisher`) and a constructor for the real client (`NewDialer`, `NewClient`;
`api.Listen` binds the port, injected as a `net.Listener`). Constructors never connect.

---

## 4. Dependency Direction

Imports (paths below `internal/`):

```
cmd/datalogger    → app, clock, config, status
app               → clock, config, mqttconn, spool, status, transform,
                    datasource{,/modbus,/http,/mqtt,/payload},
                    output{,/csv,/influxdb,/mqtt,/api,/webhook}
transform         → datasource, expr-lang/expr
datasource/poll   → clock, datasource, zerolog
datasource/modbus → clock, datasource{,/poll}, simonvetter/modbus
datasource/http   → clock, datasource{,/payload,/poll}, httpreq
datasource/payload → datasource, gjson, zerolog
datasource/mqtt   → clock, datasource{,/payload,/poll}, mqttconn, paho.golang
output            → datasource
output/csv        → clock, datasource
output/retry      → clock, zerolog
output/influxdb   → clock, datasource, output/retry, influxdb3-go, httpreq
output/mqtt       → clock, datasource, mqttconn, paho.golang
output/api        → clock, datasource
output/webhook    → clock, datasource, output/retry, httpreq
httpreq           → stdlib only
mqttconn          → paho.golang
config            → mqttconn, viper
status            → zerolog
spool             → clock, datasource, zerolog
clock, datasource → stdlib only
```

Rules:
- Only `app` and `cmd/datalogger` import `config`; `app` maps config onto each package's
  `Settings`.
- Readers never import outputs and outputs never import readers; they only share
  `datasource.DataPoint`. Routing lives in `app`.
- Reader/writer packages never import each other (`modbus` ↛ `http`, `csv` ↛ `mqtt`, …).
- Nothing but `cmd/datalogger` imports `app`.

---

## 5. Data Flow and Ownership

```
DeviceReader.Start ──data channel (unbuffered, one []DataPoint per poll)──▶ router goroutine
                                                    │ (one per device, in app)
                                                    │ transform.Apply on the poll
                                                    │ non-blocking send, one filtered
                                                    │ []DataPoint per poll and output
                                                    ▼
                          per-output input channel (buffer_size polls, default 1000)
                                                    ▼
                                           Writer.Start (one goroutine per output)
```

- **Readers own** their data channel: they are the only senders and close it when they
  stop. A poll sends all its points as one batch after the reads are done (a poll
  without points sends nothing), so the router sees one consistent snapshot per poll.
- **The router** applies the device's `transform.Transformer` to each poll (the router is
  its only user), then sends the poll to every output whose `devices` list contains the
  device, without the points its `exclude_points` lists: a new slice for an output with
  excludes, else the poll itself, shared by those outputs (writers only read a batch,
  never change it); a poll with nothing left for an output sends nothing to it.
  The send is **non-blocking**: if an output channel is full, the poll is **dropped for
  that output only**; a warning is logged when an output channel becomes full, and the
  count of dropped points when it takes data again (per device). A slow output never
  blocks a device or the other outputs.
- **`app` owns** the output input channels and closes them during shutdown, after all
  routers have finished.
- **Spool** (optional, InfluxDB and webhook): a spool goroutine sits between the routers
  and the writer. The routers send to its queue (64 polls); it passes a poll straight
  to the writer's queue while nothing is spooled and the queue has room, else appends it
  to `<dir>/<output>.spool` and hands the file over in order whenever the queue has
  room. It owns the file and the writer's input: `app` closes the spool's queue, the
  spool closes the writer's input. The writer's queue of a spooled output holds 8 polls
  (`buffer_size` is not used), because what is queued in memory is lost on a restart;
  so is the batch the writer is sending. What is left on disk at shutdown is sent after the
  next start.
- **Writers own** their external resource (file, broker connection, InfluxDB client) and
  are the only code that writes to it. The channel returned by `Writer.Start` is closed
  when the writer has flushed and stopped (after an error on it, if it failed).
- There is no shared mutable state between components; all hand-over is by channel.

---

## 6. Lifecycle

### Startup
1. `cmd/datalogger`: parse flags, build the logger (console on stderr, `-debug` = debug
   level), log the build info, `config.Load` (defaults + validation).
2. `app.New` creates every reader and writer (`Create*` factories in `app/factory.go`).
   A **construction error** (an address or setting the client library rejects, a point
   outside the Modbus ranges, an HTTP request that cannot be built, an expression that
   does not compile or names an unknown point or lookup, an API port that cannot be
   bound) ends the process with exit 1. **Connecting is not construction:** readers connect on their first poll, so a
   device that is down at startup does not stop the others and recovers on its own.
3. `main` binds the status socket (`-status-socket`, default `/tmp/datalogger.sock`,
   `""` = off; a socket left by a crash is removed; a socket a running instance answers
   on, or any other file there, fails startup with exit 1) and serves `App.Status` on it until `run` returns (then the socket file
   is removed). `app.Run` starts the writers, then one `modbus.Bus` per Modbus connection, then the readers
   with one router each. Each reader polls at once, then every `poll_interval`.

### Failure handling
- Poll errors are handled inside the reader: exponential backoff (100 ms doubling, max
  30 s, waited on the injected clock and cut short by shutdown; the retry runs when the
  backoff has passed, not on the next tick, and a tick during the wait is dropped), and
  a reconnect on
  connection errors, detected by type: Modbus on `net.OpError`, EOF, closed connection,
  `ECONNRESET`, `EPIPE`, a connection that cannot be opened, and `EIO`, `ENXIO`,
  `ENODEV`, `EBADF` (a serial port that went away), and after a protocol error (logged at
  debug: a frame may be left unread); the next poll dials again. Timeouts
  and Modbus exceptions keep a TCP connection (three timeouts in a row redial it); a serial port is reopened after a timeout
  (section 7); HTTP closes idle connections on every transport error (`net.Error`)
  and truncated bodies (status and parse errors do not). A reader never stops because of
  read errors. A failed poll is logged with `failure_count` and the backoff
  (`retry_in`): the first two in a row as warnings, the third as one error, further ones
  at debug, so a device that is off does not fill the log; the first successful poll
  after it logs the recovery at info (`failures`, `points`). The reader reports the outcome
  of every poll (`Report` in its `Deps`, after the points are sent, not for a poll cancelled
  by shutdown); the status shows `failures` and `last_error` until a poll succeeds.
- Write errors are handled inside the writer (InfluxDB and webhook: transient errors are
  retried until the batch is written, other errors drop it; MQTT/CSV: log and continue
  with the next point).
- A reader or writer that **stops** while the app is not shutting down makes `Run`
  return `ErrComponentStopped`; the process shuts down and exits 1, and the container
  runtime (`restart: unless-stopped`) restarts it. There is no in-process restart.

### Shutdown (producers first)
1. SIGINT/SIGTERM cancels the signal context (`signal.NotifyContext`); `Run` returns.
2. `Shutdown` cancels the readers: no new poll starts and a backoff wait ends at once.
   A Modbus read that is in flight is abandoned (the reader stops waiting at once; its
   bus finishes it alone) and no further read of its poll starts; the points read so far
   are still delivered (range mode: only a complete poll is; an HTTP request in flight is
   aborted, so it has no data yet). Each reader then closes its data channel and the
   routers finish. Then the Modbus buses stop and close their connections.
3. `app` closes the output input channels; each writer writes what is queued, flushes
   (CSV flush/close, InfluxDB final batch, webhook queued polls, MQTT disconnect, API
   server shutdown) and
   stops.
   The buses finish their request in flight meanwhile.
4. `main` gives the outputs a drain deadline of **7 s**: then `app` cancels the writers'
   context, logs how many polls each still had queued, and the writers drop the rest
   (InfluxDB: the open batch; retries and requests in flight end at once), close their
   files and connections and stop; `Shutdown` returns `ErrDrainDeadline`. A bus still
   busy at that point is not waited for. A hard deadline of **8 s** (below Docker's
   10 s stop timeout) is the backstop; after it the process exits 1. There is no
   second-signal force mode: a second signal is ignored, the deadlines are the force.

`-once` (`app.ReadOnce`) builds only the buses, readers and transformers, never an
output, and binds no status socket. Each device ends with the outcome of its first poll
(one minute at most, or SIGINT), and the values are printed to stdout. Exit 0 if every
device delivered every point, else 1 (2 for an invalid configuration).

Exit codes: 0 after a clean shutdown; 2 for a configuration that can never run (bad
flags, a config that does not load, a setting a library rejects: `app.ErrInvalidConfig`;
the systemd unit does not restart on it); 1 for other startup errors (a CSV file or API
port that cannot be opened), a stopped component, a writer that failed, or a missed
deadline (drain or hard).

---

## 7. Behaviour Reference

### Modbus reader
- Address URL: `tcp://host:port` (no port = 502; the other forms need their port or
  path), `rtu:///dev/ttyUSB0` (RTU: `speed`, `data_bits`,
  `parity` N/E/O, `stop_bits`; `applyDefaults` fills in the library's defaults 19200,
  8, N and 2 stop bits without parity, 1 with parity) or `rtuovertcp://host:port` (RTU frames through a TCP
  gateway: handled like a serial port, one shared bus per address, reopened after a
  timeout). Other schemes of the library (`udp`, `rtuoverudp`, `tcp+tls`) are rejected
  by validation. `slave_id` is required.
- **Data table** (`modbus.Table`) is chosen once per device from the first point with a
  `function_code`: 1 (coils), 2 (discrete inputs), 3 (holding registers, the default) or
  4 (input registers). Mixing them in one device is rejected by validation; use two
  devices. Coils and discrete inputs are read with their own function code and handed
  to the reader as one value of 0 or 1 per address, so they decode like registers;
  their points are `bool` with count 1.
- **Direct mode:** one read per point (`register`, `count`, default 1), one after the
  other. A failed point is skipped (warned once per point, then debug, info when it can
  be read again); the rest of the poll is still delivered. Reads not started yet are skipped after a connection
  error and after two timeouts in a row (the device does not answer; one timeout may be a
  register it ignores), so a silent device does not hold a poll for points × timeout.
- **Range mode:** the `ranges` (`"start-end"`, inclusive) are read in chunks of at most
  **125 registers** or 2000 coils/discrete inputs (Modbus protocol limits), then points are decoded from the collected
  registers. Every point address must be covered by a range (checked at construction).
  **Any failed chunk fails the whole poll** (no partial data); no further chunk is read
  after it.
- Timestamps: direct mode stamps every point with the receive time of its own read;
  range mode stamps all points of a poll with the receive time of its last chunk (the
  ranges are one block of registers, decoded together).
- Types: `int16`, `uint16`, `int32`, `uint32`, `float32`, `int64`, `uint64`, `float64`,
  `bool`, `string` (others are rejected by validation); numbers: value = raw × `scale` +
  `offset`, always delivered as float64 (64-bit integers above 2^53 lose their last
  digits). `scale` defaults to 1 (an explicit 0 is treated as unset). Without
  `count` a point reads what its type needs (16-bit and `bool` 1, 32-bit 2, 64-bit 4,
  `string` 1); a smaller explicit count is rejected by validation, as is a `count` above
  125 or registers past 65535. `string` reads `count` registers, two
  characters each (high byte first), up to the first NUL, trimmed and without control
  characters; it is never scaled.
- **Byte order** (`byte_order` on the `modbus` block as the device default, per point
  as override): `ABCD` (default: high word first, big-endian), `CDAB` (word order
  reversed), `BADC` (bytes of every word swapped), `DCBA` (both). 16-bit types only use
  the byte swap; strings keep their word order and only use the byte swap.
- **Connections:** every Modbus connection has one `Bus`, created by `app`: one per TCP
  device and one per serial port. Its goroutine is the only code that uses the
  connection: readers send their requests (slave, register, count) over a channel and
  it runs them one after the other (the client library cannot run requests
  concurrently), so frames never mix. A reader whose context ends stops waiting for its
  request at once, also while it is in flight: the library cannot cancel a request, so
  the bus finishes it alone and skips requests whose caller has gone. The connection
  opens on the first request and reopens after a connection error; a timeout keeps a
  TCP connection open, but three timeouts in a row close it (a device that went away
  without a reset leaves a connection the kernel keeps for minutes), so the next
  request dials again.
- **Serial port (RTU):** all devices with one `rtu://` address share its bus (an RS-485
  bus with one `slave_id` each, or one device split in two). Devices on a port wait for
  each other: a slave that does not answer holds the port for its timeout. The port has
  one timeout, the largest of its devices. After a timeout, and after an answer of
  another slave, the bus closes the port and the next request reopens it, which
  discards what is on the line: an RTU frame has no transaction ID (TCP has one, and
  the library checks it), so an answer that arrives late would be taken for the answer
  to the next request with the same slave, function and length. The reader still sees
  the timeout. An answer that arrives only while the next request waits cannot be told
  apart; a `timeout` above the slowest answer of the device avoids it. A port that
  went away (an unplugged USB adapter) is reopened the same way, once it is back. Validation requires the same `speed`,
  `data_bits`, `parity` and `stop_bits` on all devices of a port.
- **Shared TCP connection** (`shared_connection: true`, optional): `tcp://` devices
  with the same address share one bus like a serial port (a gateway that accepts a
  single client), with the largest timeout of its devices; validation requires the
  option on all devices of the address or on none. Otherwise TCP devices keep one
  connection each.

### MQTT reader
- `address` as for the MQTT writer; `username`, `password`, `insecure` optional; a random
  client ID (`datalogger-<8 chars>`), so `-once` does not disconnect the running service.
  `topic` on the `mqtt` block is the default of the points; a point's own wins. Wildcards
  and `$share/` are rejected. No `poll_interval` or `timeout`.
- Subscribes with QoS 1 and retain handling 2 (no retained messages); a message flagged
  retained is dropped anyway. Messages are taken as soon as the connection is up, also
  before the SUBACK: a broker may send them first, and unread ones would hold it up.
- One message is one batch with the points of its topic, stamped when it arrives. An
  `expr` sees only those points. Values are extracted like HTTP (package `payload`):
  with `json_path` from the JSON payload, without one the whole payload as text. A point
  that cannot be extracted is warned about once; so is a payload that is not JSON or
  above 10 MiB. A message is acknowledged when the reader takes it, before it is parsed; one taken at
  shutdown may be lost. The CONNECT asks the broker to send no packet above 10 MiB.
- A failed connect or subscribe and a lost connection are reported and logged like failed
  polls, and retried with the same backoff (100 ms doubling to 30 s). The backoff starts
  over after a session that delivered a message or lasted 30 s, so a broker that drops
  every session at once is not redialed every 100 ms. The status is cleared as soon as
  the subscription succeeds. A rejected topic is logged with its reason code and the others
  are read; the session fails if the broker accepts none.

### HTTP reader
- `method` GET (default) or POST with `body`; `headers` are sent as given (a `Host`
  header sets the request's host, as Go ignores it in the header map); `insecure`
  disables certificate verification for this device.
- `response_type`: `json` (default; values via gjson `json_path`; `type` float32/64,
  int16/32/64, uint16/32/64, bool or string converts, numbers sent as strings included;
  otherwise numbers become float64 and bools and strings stay) or `text` (the whole body
  without surrounding white space, converted like a JSON string: a string without
  `type`, else that type, then `scale`/`offset`); anything else is rejected by
  validation. JSON points need a
  `json_path`; validation rejects an unknown `type`, a `json_path` with `text`,
  and the Modbus keys `register`, `count`, `function_code` (and `json_path` on a Modbus
  point), which would be ignored.
- Strings from a device (JSON and text) are cleaned before they reach an output: at most
  64 KiB (else the point fails), invalid UTF-8 replaced, control characters other than
  tab and newline removed (no terminal escapes or carriage returns in logs and files).
- `scale`/`offset` apply to numeric values: value × scale + offset as float64. With
  the defaults (1, 0) the value keeps its parsed type, so existing InfluxDB field types do
  not change; bools and strings are never scaled.
- Non-200 responses are errors (up to 64 KiB of their body is read so the connection
  is reused); a body above 10 MiB is an error. All points of one response share its
  receive timestamp.
- A point that cannot be extracted is skipped: its `json_path` is not in the response,
  the value is `null`, an object or array without `type: string`, or does not fit its
  `type` (`"N/A"` or `2.5` for `int64`, `70000` for `int16`, a negative number for
  `uint*`; integers are parsed from the raw text, so an `int64` keeps every digit); gjson
  would deliver 0 or
  false, which looks like a reading. Such a point is warned about once, further failures
  are logged at debug, and an info line follows when it can be read again.
- A JSON body that is not valid JSON (cut off, or `NaN`) fails the poll; a byte order
  mark is ignored. gjson would read a cut-off number as a smaller one. A `json_path` that
  starts with `..` reads JSON Lines: every line must be valid JSON.
- One request per poll; points are parsed in order. A response from which no point can
  be extracted fails the poll (backoff, failure log), like a status error.
- A request that cannot be built (bad URL, method) fails startup; an unreachable endpoint
  does not.

### InfluxDB 3 writer
- Schema: one line per timestamp of a poll; table = device name, one field per point
  (no tags, the unit is not stored), timestamp = the reading time. A poll whose points
  share one time (Modbus range mode, HTTP) is one line; Modbus direct mode stamps every
  read on its own, so its poll is one line per read, `NULL` in the other columns. A
  point not read in a poll is missing from its line (`NULL` in that row). The README documents queries on this
  schema; changing it is a breaking change (`!`).
- Column types: a column keeps the type of its first value (InfluxDB rejects a line with
  another type, which would lose the whole poll). The writer remembers the first type of
  every column in this run and skips a value of another type: warned once per point,
  then debug, info when the type matches again. After a restart the server may hold
  another type; that line is rejected and logged as a partial write.
- Batching: a full `batch_size` of lines (default 10000) is written at once, a partial batch every
  `batch_timeout` (default 1 s), and at 8 MB of line protocol (the server refuses bodies
  above 10 MB). Retries only for network errors, 5xx and 429:
  `max_retries` (default 3) at `retry_delay` (default 1 s, each logged as a warning);
  then the server counts as unavailable (one error log), the batch is kept and retried
  with the wait doubling up to 1 min, at debug, until it is written (info). A longer
  `Retry-After` of the server wins, at most 1 min. While the writer waits its input
  fills, and the router drops new polls for it, so an outage costs the newest polls,
  not a batch every few seconds. Other HTTP errors (bad token, unknown database) and
  errors of the client itself drop the batch at once (logged). A partial
  write (the server rejects single lines and stores the rest) counts as written: the
  first rejected line is logged as a warning, further batches with rejected lines at
  debug, and info when every line is accepted again. The last batch is written when the
  input is closed on shutdown. The client does not connect at startup.
- A value line protocol cannot store (anything but float64, int64, uint64, bool,
  string) is skipped with a warning, so it cannot fail the batch of every device.
- Uses the v3 write API with partial writes accepted (the client starts from the
  library's default write options; `accept_partial=false` would make one bad line
  reject the whole batch); gzip above 1000 bytes; `timeout` per write request (default
  10 s, also with `insecure`, which skips certificate checks). `no_sync` makes InfluxDB
  answer before the write is in its WAL on disk (faster on slow storage; a crash can
  lose the last WAL flush).

### MQTT writer
- Broker `address` `tcp://`/`mqtt://` or `tls://`/`ssl://`/`mqtts://` (no scheme = tcp;
  other schemes fail at startup; no port = 1883, with TLS 8883). TLS verifies the broker certificate against the host
  name; `insecure` uses TLS without verification (also for `tcp://`). MQTT v5, keep-alive
  30 s, clean start, 10 s connect timeout, 10 s publish timeout (QoS 1/2 wait for the
  acknowledgement; a timed-out publish counts as a publish error).
- Connects on the first poll and reconnects after a publish error or a lost connection,
  with backoff (1 s doubling to 30 s; the first redial after a publish error is
  immediate, the backoff is reset by the next successful publish). A message the broker
  rejects with an error reason code (e.g. ACL) is logged and the session kept. Points
  that arrive while no connection is possible are **dropped**; the count is logged on
  the next successful connect. Failed connects and publishes in a row are logged like
  failed polls: two warnings, one error, then debug.
- Publishing: with QoS 1/2 the points of a poll are published in parallel (at most 64
  waiting for their acknowledgement; the broker's receive maximum may limit them more),
  so a poll costs about one round trip, not one per point. The next poll starts when
  all are answered, so the messages of a topic stay in order. QoS 0 publishes in order
  and skips the rest of a poll after a failed publish. A poll with failed publishes
  drops the session once.
- The connection serialises whole packets (`packets.NewThreadSafeConn`): paho writes
  from several goroutines and a `tls.Conn` would interleave their frames.
- Availability: `<topic>/availability` gets a retained `online` (QoS 1) after every
  connect and `offline` on stop (at most 2 s, so a hanging broker cannot hold the
  shutdown); the CONNECT carries the same topic with `offline` as last will, which the
  broker publishes when the connection breaks without a DISCONNECT.
- Home Assistant discovery (`discovery_prefix`, usually `homeassistant`; empty = off):
  before the first value of a point on a session, a retained config message (QoS 1) on
  `<prefix>/<sensor|binary_sensor>/<topic>/<device>_<point>/config` (IDs reduced to
  letters, digits, `_` and `-`) names the state topic, `value_template`
  `{{ value_json.value }}` (bools: `ON`/`OFF`, a binary sensor; only HTTP and MQTT bools and
  `expr` results are bools, a Modbus `bool` is the number 1 or 0), the unit, the
  availability topic and one Home Assistant device per datalogger device. `expire_after`
  is three poll intervals plus one timeout per request of a poll (Modbus direct mode: per
  point; range mode: per range), at least 1 min: availability only covers datalogger
  itself, so without it a dead device would keep its last value. MQTT devices have no
  interval, so their values do not expire. A failed
  config publish is logged and tried again with the next poll.
- Topic: `<topic>/<device>/<point>` (`topic` default `datalogger`); payload
  `{"value": …, "unit": "…", "timestamp": "<RFC3339Nano>"}` (NaN/±Inf values are
  `null`, as in the API); `qos` 0–2, `retain`.
- `client_id` defaults to `logger-<8 random chars>`; username/password are optional.
- Topic and payload format are a public interface; changing them is a breaking change (`!`).

### CSV writer
- Columns: `timestamp` (RFC3339Nano), `device`, `point`, `value`, `unit`; header written
  when the file is empty. A text value starting with `=`, `+`, `-`, `@`, tab or CR is
  prefixed with `'` (OWASP CSV injection), so a spreadsheet shows it instead of running
  it as a formula; numbers are never changed. Rows are buffered and flushed when no further poll is queued
  (a single poll reaches the file at once, a backlog in large blocks) and on shutdown. A
  failed write or flush is logged and the file reopened; the rows buffered then are lost.
  The first failure is an error, repeats are logged at debug until a flush works again
  (then info), so a full disk does not log an error per block of rows.
- Rotation: when the file is older than `max_age` (checked after each poll, so a poll
  stays in one file; the age of an
  existing file counts from the timestamp of its first row, so restarts do not reset it),
  it is renamed to `<file>.<YYYYMMDD-HHMMSS>` (UTC, like the timestamps in the file; one
  second later if that backup exists)
  and a new file is started. `max_backups`: 0 = keep none,
  > 0 = keep that many, < 0 = keep all; only files with exactly that name pattern are
  ever deleted.
  If the rename fails (a file bind-mounted on its own, a read-only directory), the
  writer keeps appending to the file and tries again after 1 minute; the first failure
  is logged as an error, repeats at debug, the next rotation at info.
- A path that cannot be opened fails startup.
- The directory is created if missing. In the container, write below `/app/data`
  (mounted from `./data`); with the package, below `/var/lib/datalogger` (the working
  directory of the service and the only one it may write to).

### API output
- `listen` (`host:port`, required) is bound at startup; a port in use fails startup.
  `token` (optional) requires `Authorization: Bearer <token>` on `/api/…` (compared in
  constant time, never logged); `/healthz` and the documentation are always open.
- Documentation: `GET /` is an HTML page (no JavaScript, nothing loaded from elsewhere),
  `GET /openapi.json` an OpenAPI 3.1 spec; both are static files in `api/docs`, embedded
  in the binary and naming no device or point. A test requests every path of the spec
  and decodes its examples into the response types, so a change to a route or field
  must update the spec.
- Keeps the latest point per device and point in memory (nothing persisted); points of
  devices not in `devices` are ignored, `exclude_points` never arrive.
- `GET /api/devices` → `{"devices": [{"device", "points": <count>, "age_ms": <newest> |
  null}]}` sorted by name; `GET /api/devices/{device}` → `{"device", "points": {<point>:
  {"value", "unit", "timestamp", "age_ms"}}}`; `GET /api/devices/{device}/{point}` →
  `{"device", "point", "value", "unit", "timestamp", "age_ms"}`. Errors are
  `{"error": "…"}` with 404 (unknown device, point without value) or 401.
- `timestamp` is the reading time (RFC3339Nano, UTC); `age_ms` = now − timestamp on the
  injected clock, per request. NaN/±Inf values are `null` (no JSON form).
- Server timeouts: read header/read/write 5 s, idle 60 s. On shutdown running requests
  get 2 s (on the injected clock), then their connections are closed.
- Paths and response format are a public interface; changing them is a breaking change
  (`!`).

### Webhook writer
- `url` (`http://` or `https://` with a host; anything else fails startup), `method` POST
  (default) or PUT, `headers` sent as given (after `Content-Type: application/json` and
  `Idempotency-Key`, so they may replace them; never logged). `Idempotency-Key` is a
  random key per batch (26 characters), the same on every retry of it, so an endpoint
  that stored a batch whose answer was lost can drop the retry; `insecure` skips certificate checks, `timeout` per
  request (default 10 s).
- Body: a JSON array of readings `[{"device", "point", "value", "unit", "timestamp":
  "<RFC3339Nano>"}]`, the fields of the API and MQTT payloads (NaN/±Inf are `null`). A
  value JSON cannot encode is skipped with a warning, so it cannot fail the request.
- Batching: a poll is sent at once unless further polls are queued; those join the same
  request, up to `max_batch` readings (default 1000; a larger poll is split). No timer:
  a single poll is never delayed.
- A redirect is followed only when it keeps the method (307, 308); after a 301, 302 or
  303 Go would send a GET without the body, so it counts as any other status (also for
  InfluxDB writes).
- Any 2xx is a success. Transport errors, 5xx and 429 are retried like InfluxDB:
  `max_retries` (default 3) at `retry_delay` (default 1 s; a longer `Retry-After`,
  seconds or a date, wins, at most 1 min), then the endpoint counts as unavailable (one
  error log) and the batch is kept and retried, the wait doubling up to 1 min, until it
  is accepted (info). Other statuses (bad token, rejected payload) drop the batch at
  once, logged with the status and the start of the response body. Up to 64 KiB of
  every response is read so the connection is reused.
- URLs in errors are reduced to scheme, host and path (tokens in the query are not
  logged). The client does not connect at startup.
- The body format is a public interface; changing it is a breaking change (`!`).

### Spool (store and forward)
- `spool: {dir, max_size_mb}` on an InfluxDB or webhook output (validation rejects it on
  others and requires `dir`; the output name names the file and has no `/`). Those
  writers keep a batch through an outage, so their queue fills; with a spool the polls
  that find it full go to disk instead of being dropped. Their queue holds 8 polls
  (`buffer_size` is not used), so an outage reaches the disk at once; what is queued in
  memory, and the batch being sent, are lost on a restart.
- File: one line per poll, a JSON array of points with their value as text and its Go
  kind (`f`, `i`, `u`, `b`, `s`), so int64, uint64, NaN and ±Inf keep their type. The
  read position is saved in `<file>.offset` at most once per second and on stop;
  delivery is at least once (after a crash up to a second of polls is sent again). A
  line cut short by a crash is removed at startup, a line that cannot be decoded is
  skipped (warned). Once everything was handed over the file is emptied.
- When the file is full and at least a quarter of it was handed over, the rest is
  rewritten without that part (`<file>.tmp`, then renamed; the saved position is removed
  first), so new polls fit while an outage is replayed. That needs free disk space
  for the copy.
- `max_size_mb` (default 100) bounds the file; a poll that does not fit, or cannot be
  written, is dropped (warned once, info with the count when the spool takes polls
  again). The status reports the polls on disk as `spooled`.
- A spool directory that cannot be created fails startup with exit 1.

### Transforms (`expr`, `lookups`, `exclude_points`)
- A point's `expr` ([expr-lang](https://expr-lang.org)) replaces its value after
  `scale`/`offset`. The environment: `value` (this point), `points.<name>` (every point
  of the same poll, before any expression ran; nil if not read in this poll) and
  `lookups.<name>[code]` (top-level `lookups`: integer code → text; nil for an unknown
  code, so `?? "unknown"` works).
- Only points of the same device are visible: other devices poll on their own schedule
  and share no snapshot.
- Results: numbers are delivered as float64 (like the readers), bools and strings stay,
  nil skips the point for this poll, anything else is a runtime error.
- Compiled once in `transform.New`; syntax errors, unknown variables and unknown
  `points.x`/`lookups.x` names (checked by walking the AST) fail startup. A runtime
  error skips the point: warned once per point, then debug, info when it works again.
- `exclude_points` on an output lists `device/point` names that output does not
  receive; e.g. helper points that only feed an expression.

### Configuration
- One YAML file (`-config`, required); template with every option: `example/config.yaml`.
- At least one device and one output are required; device and output names must be
  unique; outputs may only reference existing devices; `exclude_points` entries must be
  `device/point` with a device of that output and an existing point; API `listen` must be
  `host:port`; every device needs at least one point; point names are unique per
  device; device and point names must not contain `/`; no two CSV outputs write the
  same file; the `topic`, devices and
  non-excluded points of an MQTT output must not contain `+` or `#` (wildcards: a broker
  closes the connection); Modbus devices on one serial port have the same serial
  settings; a device of an InfluxDB output sends at most 499 points that
  are not excluded (a table holds 500 columns, one of them `time`) and none named
  `time`; `poll_interval` > 0; `timeout` > 0 (Modbus and HTTP;
  an MQTT device rejects both and needs a `topic` without wildcards for every point, which
  must not lead back to itself through the MQTT outputs and devices of the same broker,
  compared by the host and port dialled, without resolving names);
  Modbus `parity` is N, E or O; `ranges` are only allowed in range mode and each is
  `start-end` with registers 0–65535 and start ≤ end.
- Every device and output has a `type` and the block of that type, named like it
  (`modbus:`, `http:`, `influxdb:`, `mqtt:`, `csv:`, `api:`, `webhook:`) and holding
  every setting only that type uses; validation requires that block and rejects a block
  of another type.
- Unknown keys are an error (a typo would otherwise fall back to a default silently).
- Durations (`durationHook` in `config/duration.go`): a number without a unit is seconds
  (YAML numbers were nanoseconds before); units `ms`, `s`, `min` (or `m`), `h`, also
  combined (`1h30min`); smaller units are rejected.
- `config.Load` reads the file, fills defaults (`applyDefaults`: Modbus and HTTP device `timeout` =
  the poll interval, at least 3 s and at most 10 s; point `scale` 1, Modbus `count` from
  the type; HTTP method GET and response type json;
  MQTT topic `datalogger` and client ID `logger-<random>`) and then
  runs `Validate()`, which only checks and never changes the config.
- No environment overrides (see section 8). Secrets (InfluxDB token, MQTT password)
  belong in the local `config.yaml` (gitignored, mounted read-only in the container),
  never in `example/config.yaml` with real values.

---

## 8. Design Decisions

- **Drop instead of block:** a full output channel drops the poll for that output only. A
  stalled output must not stop polling or starve other outputs. Tune with `buffer_size`.
- **No retained messages in the MQTT input:** a broker replays them on every connect;
  stamped on arrival, an old value would look like a new reading. A sensor that only
  publishes on change has no value until its next change.
- **A `Report` callback for poll outcomes:** readers tell `app` whether a poll (or an MQTT
  session) worked. The status and `-once` need it, and the data channel only carries
  points: a failed poll sends nothing.
- **Receive-time timestamps in UTC:** readings are stamped when the device answered, so
  slow polls do not shift data; UTC matches InfluxDB and keeps CSV unambiguous. A value
  read on its own (Modbus direct mode) keeps its own time, even if that costs InfluxDB
  one row per read; values decoded from one block (range mode) or one response (HTTP)
  share the time of that block, one row per poll.
- **Producers-first shutdown:** sources stop first, outputs drain afterwards, so no reading
  that was already taken is lost on a normal stop. A drain deadline (7 s) cancels the
  writers, so a hanging endpoint costs the queued data but never an unclean exit (files
  closed, connections ended); a hard deadline (8 s, below Docker's 10 s) is the
  backstop.
- **Soft vs. hard startup failures:** components connect lazily and retry, so one device
  or broker that is down does not stop the others; settings a client library rejects are
  configuration errors and fail startup, where they are noticed at once.
- **Spool as a component in `app`, not in the writers:** one implementation serves every
  output that keeps a batch through an outage; the writers stay unchanged and the
  routers still never block (they send to the spool's queue). JSON lines with typed
  values instead of gob: readable with standard tools and one record per line, so a
  crash costs at most the last line.
- **Drop while an output is disconnected (MQTT):** buffering in memory for an unbounded
  outage would only move the loss; the dropped count is logged instead.
- **Exit on component death:** a reader/writer that ends unexpectedly is a bug or an
  unrecoverable state; exiting 1 and letting the container restart the process is simpler
  and safer than restarting single components in-process.
- **Range mode fails whole polls:** the points of one range are meant to be a consistent
  snapshot; a partial snapshot would mix old gaps with new values.
- **One register type per Modbus device:** keeps range planning simple; devices that need
  both are configured twice.
- **Transforms with expr-lang, not config keys:** sign changes, status codes, bit fields
  and values that depend on another point need more than a fixed set of keys (`invert`,
  `bit`, …); expr compiles at startup, runs without side effects and is cheap per point.
  Expressions run in the router on one poll at a time, so `points` is a consistent
  snapshot and no state is shared between devices.
- **Exclude instead of per-output transforms:** a decoded value is a separate point (e.g.
  `status` and `status_text` on the same register); outputs that cannot store it skip it
  with `exclude_points`, so every point has one value for all outputs.
- **InfluxDB schema with one row per timestamp:** table = device, one column per point,
  one row per poll whose points share a time. A query reads the columns it needs without
  filtering by point, several points come from one query, rows shrink by the number of
  points per poll, and every point gets its own column type (text next to numbers). The
  cost: at most 499 points per device. Points with their own read time (Modbus direct
  mode) get rows of their own rather than a time that is not theirs; queries that
  aggregate with `date_bin` and skip `NULL` work on both.
- **Config only from the YAML file, no env overrides:** the config is mostly lists of
  devices/outputs that env vars cannot address sensibly; the gitignored `config.yaml`,
  mounted read-only, serves as the secret file.
- **Packages with a fixed system user, as release assets:** the `.deb`/`.rpm` files are
  attached to the GitHub release (an apt/yum repository would need an external service).
  The service runs as the `datalogger` user that `preinstall` creates (in `dialout` for
  serial ports; kept on removal, it owns the data) rather than root or `DynamicUser`:
  familiar to debug (`sudo -u datalogger`) and independent of the systemd version. The
  unit is hardened (`ProtectSystem=strict`, no capabilities, no `PrivateDevices` because
  of `/dev/tty*`) and may only write its `StateDirectory`, `/var/lib/datalogger`, which
  is also its working directory. The package ships the config only as an example and
  creates `/etc/datalogger` 0750 `root:datalogger`; it does not enable the service (it
  would fail before the config is written), and an upgrade restarts it if it runs.
- **API docs as static files, no Swagger UI:** three routes need no generator; a
  plain page and a hand-written spec are embedded, work offline and need no vendored
  JavaScript that Renovate cannot track. Tests keep the spec and the handlers in step.
- **API without TLS:** the API speaks plain HTTP; HTTPS belongs to a reverse proxy
  (certificates, renewal and access logs are its job). The README tells users with a
  token to put one in front and bind `listen` to localhost.
- **API output serves latest values only:** no history, no staleness setting; `age_ms`
  lets the client decide what is too old, and history belongs in InfluxDB or CSV. The
  values live in a mutex-guarded map inside the writer: its goroutine is the only
  writer, the HTTP handlers of the same component read copies, so nothing is shared
  between components. The port is bound in the factory so a port in use fails startup.
- **Bus goroutine instead of a shared client:** devices on one RS-485 port must
  not send at the same time, and the client library keeps the slave ID as state of the
  connection. A mutex around a shared client would hold a lock across I/O (section
  9.1); a goroutine that owns the port and takes requests over a channel keeps the
  hand-over by channel. Sharing is automatic, without an option: separate connections
  to one port never work. TCP devices use a bus of their own for the same reason the
  port does at shutdown: the library cannot cancel a read, and a reader that waits for
  one would hold the shutdown for up to the device timeout; a reader on a bus stops
  waiting when its context ends.
- **Health from a status socket, not a heartbeat file:** the process answers
  `-healthcheck` itself over a Unix socket, so the check proves it is not hung (no answer
  within 2 s) and sees what is wrong: a component that stopped, or an output whose queue
  holds polls but has taken none for `status.StallAfter` (5 min; measured between `Status`
  calls, which the healthcheck makes every 30 s). A device without data is only reported
  (its failed polls in a row and last error, which its reader passes to
  `deviceState.report` after each poll), since a restart does not fix a device that is
  off. Counters are atomics written by the routers (`deviceState`, `outputState`) and read
  by `Status`; the queues are created in `newApp`, so `Status` works before and during
  `Run`. No TCP port and no API output are needed; the image ships an empty `/tmp` (1777)
  so it runs as any user, and the systemd unit uses its `RuntimeDirectory` (its `/tmp` is
  private).
- **Hand-written fake clock instead of a mock:** `clock.Clock`/`clock.Ticker` are faked by
  `clocktest.Fake`, not by mockery. Tests need time that moves consistently across tickers
  and `After` (`Advance`); call expectations cannot model that.

---

## 9. Code Rules

### Principles
- Simple first: straight-line code, stdlib before a dependency, no abstraction before a
  second real use.
- One way to do each thing; code reads as if one person wrote it.

### 9.1 Architecture (MUST)
- **Dependency injection:** every dependency a type uses (client, dialer, clock, logger,
  channel) is passed in through its constructor; nothing is created inside methods.
- **Interfaces only at boundaries:** an interface exists for external I/O (Modbus, HTTP,
  InfluxDB and MQTT clients and dialers) and for time (`clock.Clock`, see section 8),
  declared by the consumer next to the code that uses it and kept small (only the
  methods it calls). Shared contracts are exported by their package:
  `datasource.DeviceReader`, `output.Writer`, `clock.Clock`. In-process parts
  (`transform.Transformer`, the API store) are concrete types.
- **Accept interfaces, return concrete types:** constructors return `*Reader`, `*Writer`,
  `*LibDialer`, …; the exception is `api.Listen`, which returns a `net.Listener` like
  `net.Listen`.
- **Composition root:** `internal/app` is the only code that names concrete reader/writer
  types; it creates them through `Create*` factories that switch on the config type and
  return a typed error for an unknown one.
- **Required dependencies:** all dependencies are required. `New(Deps)` validates them
  once and returns `ErrMissingDependency` naming every missing field.
  The exceptions are `poll.Loop` and `retry.Retrier`: struct literals that an already
  validated reader or writer fills completely. No optional
  components behind `if x != nil`; a feature that can be switched off is a separate
  component. Missing **data** (no reading yet) is normal and returns an explicit answer.
- **Functional options** (MAY) only for optional *settings* with a default, and only from
  three of them on; never for dependencies.
- **No global state:** no package-level loggers, singletons, caches or lookup tables
  (build them in a constructor). Allowed package-level variables: `Err…` sentinels and the
  linker-set build info in `main` (`Version`, `Commit`, `BuildDate`, `GoVersion`, marked
  `//nolint:gochecknoglobals // written by the linker at build time`). No `init()` with
  side effects. Files embedded with `//go:embed` are allowed (the linter exempts them).
- **Lifecycle:** every goroutine has an owner that starts it, can stop it and waits for
  it. Waiting loops use the injected `clock.Clock`, capture `now` once per iteration and
  derive everything from it. Every channel has a documented owner (the sender closes)
  and a documented behaviour when full (section 5). Component exits are watched with
  channels, never with sleep-polling. Never hold a lock across I/O or a channel send.
  `os.Exit` only in `main`.

### 9.2 Errors (MUST)
- Wrap with `%w` and the operation (`read chunk %d-%d: %w`); add the package name once,
  where the error leaves the package (`modbus: read chunk 0-124: …`). Don't wrap when it
  adds nothing.
- **Sentinels** (`ErrMissingDependency`, `ErrComponentStopped`) for conditions callers
  branch on; **custom types** when callers need data. Both work with `errors.Is`/`As`.
- **Never swallow** an error: handle it, return it, or log it with the reason it is safe
  to continue. `_ = f()` needs a `//nolint` with an explanation.
- **Log once**, at the boundary that handles the error; lower layers return, they do not
  log and return.
- Error strings: lowercase, no trailing punctuation.
- **Panic only for invariants:** a state the code has already ruled out (e.g. a range
  checked at construction, a library call that cannot fail with the given arguments),
  marked `//nolint:forbidigo // invariant: <why it cannot happen>`. Never for input, I/O
  or runtime conditions; those return errors, and startup errors go back to `main`,
  which exits 1.

### 9.3 Logging
- One `zerolog.Logger` is built in `main` (`-log-format console`, the default, or `json`
  for one object per line) and injected; every component gets
  `log.With().Str("component", name).Logger()`.
- Constant messages, data in fields: `.Str("device", name).Err(err).Msg(...)`; no
  `Msgf`, no `fmt.Sprintf` into `Msg`.
- Levels: `debug` per poll/point detail, `info` lifecycle, `warn` recovered problems,
  `error` failures that need attention. Per-point detail stays at debug, so it costs
  nothing when debug is off (zerolog returns a nil event for a disabled level).
- Never log secrets: InfluxDB token, MQTT password, HTTP and webhook headers, URLs with
  credentials.

### 9.4 Style (MUST, enforced by golangci-lint)
- gofumpt + goimports; import groups stdlib / third-party / project
  (`github.com/dombyte/datalogger`).
- Lines ≤ 100 chars (tab width 4), functions ≤ 40 lines and ≤ 40 statements,
  cyclomatic complexity < 8, ≤ 5 parameters (use a struct beyond that).
- No magic numbers outside constants; a constant with a comment beats a config knob
  nobody sets. Add options only when real use needs them (YAGNI; no abstraction before a
  second real use).
- Naming: packages lowercase and singular; files lowercase with underscores; one-letter
  receivers, consistent per type; stdlib acronyms (`ID`, `URL`, `HTTP`); `Err…` sentinels,
  `…Error` types; functions verb + noun; no stutter (`csv.Writer`, not `csv.CSVWriter`),
  no `Get` prefix. Packages are named by what they provide.
- Layout: all code under `internal/` (no `pkg/`), at most 3 levels below it; no
  `util`/`common`/`helpers` packages.
- Docs: package doc and doc comments on exported types MUST, on exported functions
  SHOULD; they start with the name. Inline comments explain **why**. Non-obvious design
  decisions go into section 8 of this file, not into long code comments.

### 9.5 Testing
- stdlib `testing` + testify (`require` for preconditions, `assert` for checks) + mockery
  mocks (section 2) + `clocktest.Fake`.
- Table-driven tests with named cases; `t.Parallel()` where there is no shared state.
- Unit tests use no network, no real clock and no sleeps: mocks, the fake clock,
  `httptest`, `t.TempDir()`. Tests against a real device, broker or DB are integration
  tests behind `//go:build integration` and are not part of `go test ./...`.
- Always run with `-race`. New code comes with tests; a bug fix comes with a regression
  test that fails before the fix.
- Coverage (SHOULD): ≥ 90 % per package with logic, ≥ 100 % for packages with five or more
  complex functions; `cmd/datalogger` and `app` are covered by the startup test instead.
- Don't test unreachable branches and don't keep them for coverage: delete them, or turn
  them into invariant panics (section 9.2). An uncovered invariant panic is an accepted
  gap below the coverage target, and so is a handled error that only a broken file
  system or a client that went away can cause.

### 9.6 Performance
- Measure first: a `perf:` change comes with a benchmark (`for b.Loop()`) and `benchstat`
  numbers.
- Batch at boundaries: one channel send per poll, one InfluxDB write per batch. Reuse HTTP
  clients and connections.
- Not without a profile: `sync.Pool`, struct field reordering, `unsafe`, custom codecs.

---

## 10. Tooling, CI and Releases

- **Checks** (`make check` locally, `checks.yml` in CI, same pinned tool versions):
  `golangci-lint fmt` diff, `golangci-lint run`, deadcode, govulncheck, build,
  `go test -race`; CI also checks `go mod tidy` and mock drift. `scripts/pre-commit.sh`
  is check-only: it never rewrites or stages files.
- **Linters** (`.golangci.yml`, golangci-lint v2): revive, staticcheck, govet, unused,
  errcheck, errorlint, gosec, gocyclo, dupl, mnd, lll, misspell, unconvert, perfsprint,
  whitespace, importas, goprintffuncname, ineffassign, wastedassign, durationcheck,
  makezero, tparallel, copyloopvar, intrange, bodyclose, rowserrcheck, sqlclosecheck,
  gochecknoglobals, forbidigo (`panic` outside invariants), nolintlint (every `//nolint` names the linter and
  gives a reason). Tests are excluded from revive, dupl, errcheck, gosec, lll,
  gochecknoglobals, forbidigo and mnd.
- **Tool versions** are pinned (the `tool` directives in `go.mod`, the golangci-lint
  action `version:`) and bumped deliberately, the same locally and in CI.
- **Renovate** (`renovate.json`) updates dependencies for exactly the ecosystems used here:
  `gomod`, `dockerfile`, `docker-compose`, `github-actions`; every gomod update runs
  `go mod tidy`. Every pinned version in the repo is tracked, the golangci-lint
  `version:` of the CI action included (the `github-actions` manager reads that input).
  A pin no built-in manager sees needs a `customManagers` regex, added in the same change
  that adds the pin; today there is none, and a regex for a pin a built-in manager already
  tracks opens a duplicate PR per update. Updates that need manual work (Go module
  majors, golangci-lint majors) are disabled with a `description` saying why. Text that
  only describes a pinning pattern must not match such a regex. GitHub vulnerability alerts stay enabled;
  Renovate's `vulnerabilityAlerts` reads them.
- **Auto-merge:** Renovate proposes a version only once it is 3 days old
  (`minimumReleaseAge`; security updates at once) and merges minor, patch and digest
  updates itself with a merge commit once the required checks pass, only between 00:00
  and 06:00 Europe/Berlin (`automergeSchedule`). Renovate merges, not GitHub
  (`platformAutomerge: false`): GitHub's auto-merge is armed when the PR is opened and
  would ignore the schedule. Majors stay manual PRs. Releases are still tagged by hand.
- **Images:** `Dockerfile` (dev) and `Dockerfile.goreleaser` build `scratch` images with
  CA certs and tzdata from pinned base images; `.dockerignore`/`.gitignore` keep local
  config, data and build output out.
- **Releases:** SemVer tags `vX.Y.Z` (pre-releases `vX.Y.Z-alphaN`/`-betaN`/`-rcN`) only
  on commits on `main`. `release.yml` triggers only on SemVer-shaped tags; a guard job
  checks the exact tag format and that the tag is on `main`, then the checks rerun
  (`checks.yml`), then goreleaser
  (`go mod verify` only, `-trimpath`, reproducible via `CommitDate`, `goamd64: v1`) builds
  the archives, the `.deb`/`.rpm` packages (`mtime` = `CommitDate`) and the images.
  Image tags: `vX.Y.Z` always; `vX.Y`, `vX`, `latest` only for
  stable releases. The changelog is grouped from commit subjects (section 11.2);
  pre-releases compare against the last stable tag.
- **Build info** (`Version`, `Commit`, `BuildDate`, `GoVersion`) is set via ldflags
  (`make build`, goreleaser) and shown by `-version` and in the startup log.

---

## 11. Git Workflow

### 11.1 Branches
- Changes go through a PR from a `type/description` branch (`feat/…`, `fix/…`, `docs/…`,
  `refactor/…`, `chore/…`, `ci/…`). The maintainer MAY commit or merge directly into
  `main` after `make check` passes (ruleset bypass for the admin role; bots such as
  Renovate always need a PR with green checks).
- `main` is protected by two repository rulesets: "main: signed commits" (every commit
  signed, no bypass) and "main: required checks" (the `checks.yml` jobs `Gate`,
  `golangci-lint` and `Build, test, deadcode, govulncheck` must pass with "branches must
  be up to date"; the admin role may bypass it).
- CI minutes: `checks.yml` runs on every PR, every direct push to `main` and every
  release tag, but not again on the merge commit of a PR. A `gate` job asks the API
  (`repos/{repo}/commits/{sha}/pulls`) whether the pushed commit is a PR's
  `merge_commit_sha`; if so the other jobs are skipped, and if the call fails they run.
  This is safe only because "up to date" is on: the PR run tested the same tree that lands
  on `main`. A newer push to a PR cancels its superseded run; runs on `main` and tags
  always finish, and one release per tag runs at a time.
- Merge with a regular merge commit; squash or rebase only when the user confirms. Only
  rewrite history that is not on a remote.
- **Batching:** several small changes MAY share one PR. Create one batch branch from
  `main`; cut each change as its own local `type/description` branch from it, run
  `make check`, merge it back with `git merge --no-ff` (never push these branches). Push
  the batch branch once all changes are merged and open one PR.

### 11.2 Commits (MUST)

[Conventional Commits](https://www.conventionalcommits.org):
`<type>[(<scope>)][!]: <imperative, lowercase subject>`

| Type | Use for | Changelog group |
|---|---|---|
| `feat` | new or changed user-visible behaviour | Features |
| `fix` | bug fixes, incl. security hardening | Bug fixes |
| `perf` | performance improvements | Performance |
| `refactor` | restructuring without behaviour change | Refactoring |
| `docs` | README, AGENTS.md, comment-only changes | Documentation |
| `chore`, `build`, `ci`, `test`, `style` | tooling, CI, tests, formatting | Maintenance |
| `<type>(deps)` | dependency and toolchain bumps | Dependencies |

- `!` before the colon marks a breaking change for users upgrading (config keys, MQTT
  topic/payload, CSV columns, InfluxDB schema, API paths/format); a `BREAKING CHANGE:` footer alone is not
  enough, the changelog reads only the subject.
- Subject: imperative, lowercase first word, no trailing period, ≤ 72 characters.
- Merge commits keep git's default message.
- **No AI signatures:** no `Co-Authored-By:` AI trailer, no "generated by" line, in
  commits, PR descriptions or release notes.

Scopes used here: `config`, `modbus`, `http`, `csv`, `influxdb`, `mqtt`, `api`, `routing`,
`shutdown`, `transform`, `webhook`, `release`, `docker`, `ci`, `deps`

```
feat(mqtt): support TLS client certificates
fix(modbus): stop backoff wait on shutdown
refactor(config): move defaults out of Validate
feat(influxdb)!: store unit as field instead of tag
```

### 11.3 Review Criteria
The required CI checks MUST be green before a PR is merged.

- **Blocker:** does not build, failing tests, lint/format/gosec findings; global state,
  a panic that is not an invariant, a concrete type where an interface belongs, a dependency created inside a
  method; swallowed errors; new code without tests, drifted mocks; AI signatures or
  non-conventional commit subjects; secrets in code, config or logs.
- **Must fix:** missing package/type docs; a breaking change without `!`; a rule in this
  file that no longer matches the code.
- **Should fix:** duplication, nesting deeper than 4 levels, unclear names, missing
  function docs, coverage below the targets in 9.5.

### 11.4 Security
- Validate input at the boundary: config in `config.Validate`, device responses in the
  reader that parses them.
- Every outgoing call has a timeout (device `timeout`, MQTT connect/publish timeout,
  webhook and InfluxDB client); clients verify certificates unless the documented
  `insecure` option is set.
- HTTP clients close connections idle for 30 s, before most servers close them: a
  request on a connection the server is closing fails, and Go does not resend a POST.
- Secrets only in the gitignored `config.yaml` (section 8), never committed or logged.
- Dependencies: Renovate plus `govulncheck` in CI and in `make check`.

---

## 12. Adding a Device or Output Type

1. New package under `internal/datasource/<type>` or `internal/output/<type>` implementing
   the reader or writer contract: `Settings`, `Deps` checked in `New`, small interfaces
   for its client (listed in `.mockery.yaml`), the injected `clock.Clock` for any waiting,
   and no connecting in the constructor.
2. Config: add the type's struct as a pointer field on `Device`/`Output`, named and
   tagged like the type, to the block check in its `Validate`, its validation, and a
   commented example in `example/config.yaml`.
3. Composition root: add the `case` and a `create…` function in `internal/app/factory.go`
   that maps config onto `Settings` and creates the real client. Nothing else may
   reference the new package; update section 4.
4. Behaviour: document timestamps, error/backoff behaviour and any public format (topics,
   columns, schema) in section 7.
5. Tests with mocks/fakes only (no real device, broker or DB); an optional integration test
   behind the build tag.
6. README: user-facing documentation of the new type.
7. `make check` passes; branch `feat/…`, commit `feat(<scope>): …`.

---

## 13. Backlog

Known gaps to the rules above, one branch each; update this list when an item is done.

- None.
