package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// -once prints what every device answers and writes to no output.
func TestOnce(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/broken" {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(`{"power": 1234567.5, "state": "on"}`))
	}))
	t.Cleanup(server.Close)

	tests := []struct {
		name, path, point string
		code              int
		want              []string
	}{
		{"all points", "/", "state", 0, []string{"1234567.5", "W", `"on"`}},
		{"missing point", "/", "gone", 1, []string{"1234567.5", "gone", "no value"}},
		{"failed poll", "/broken", "state", 1, []string{"error: HTTP error: 500", "no value"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			csvPath := filepath.Join(dir, "data.csv")
			path := filepath.Join(dir, "config.yaml")
			require.NoError(t, os.WriteFile(path, []byte(`
devices:
  - name: meter
    type: http
    poll_interval: 1h
    http: {address: "`+server.URL+tt.path+`"}
    points:
      - {name: power, json_path: power, unit: W}
      - {name: `+tt.point+`, json_path: `+tt.point+`}
outputs:
  - name: csv
    type: csv
    devices: [meter]
    csv: {file_path: "`+csvPath+`", max_age: 24h}
`), 0o600))

			var stdout, stderr bytes.Buffer
			code := run([]string{"datalogger", "-config", path, "-once"}, &stdout, &stderr)

			assert.Equal(t, tt.code, code, stderr.String())
			for _, want := range tt.want {
				assert.Contains(t, stdout.String(), want)
			}
			assert.NoFileExists(t, csvPath)
		})
	}
}

// -once reports a Modbus device that cannot be reached.
func TestOnceReportsAnUnreachableModbusDevice(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(`
devices:
  - name: inverter
    type: modbus
    poll_interval: 1h
    modbus: {address: "tcp://127.0.0.1:1", slave_id: 1, register_mode: direct}
    points: [{name: power, type: uint16}]
outputs:
  - name: api
    type: api
    devices: [inverter]
    api: {listen: "127.0.0.1:0"}
`), 0o600))

	var stdout, stderr bytes.Buffer
	code := run([]string{"datalogger", "-config", path, "-once"}, &stdout, &stderr)

	assert.Equal(t, 1, code, stderr.String())
	assert.Regexp(t, `inverter\s+error: connect`, stdout.String())
}

// Regression: the config loader lowercases table names, so a lookup with a capital
// letter was unknown to the expression that used it.
func TestCheckAcceptsACamelCaseLookup(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(`
lookups:
  inverterStatus: {1: "Run"}
devices:
  - name: d
    type: http
    poll_interval: 1s
    http: {address: "http://192.0.2.1", response_type: text}
    points: [{name: s, expr: 'lookups.inverterStatus[1]'}]
outputs:
  - name: o
    type: csv
    devices: [d]
    csv: {file_path: x.csv}
`), 0o600))
	var stdout, stderr bytes.Buffer
	code := run([]string{"datalogger", "-check", "-config", path}, &stdout, &stderr)
	assert.Equal(t, 0, code, stderr.String())
}
