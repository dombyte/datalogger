package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Regression: a number too large for its field wrapped around (register: 70000 read
// register 4464) and the config passed the check.
func TestLoadRejectsNumbersThatDoNotFit(t *testing.T) {
	t.Parallel()
	const template = `
devices:
  - name: d
    type: modbus
    poll_interval: 1s
    modbus: {address: "tcp://x:502", slave_id: SLAVE, register_mode: direct}
    points:
      - {name: p, register: REGISTER, type: uint16}
outputs:
  - {name: o, type: csv, devices: [d], csv: {file_path: x.csv}}
`
	tests := []struct {
		name     string
		slave    string
		register string
		wantErr  bool
	}{
		{name: "largest values", slave: "255", register: "65535"},
		{name: "register too large", slave: "1", register: "70000", wantErr: true},
		{name: "negative register", slave: "1", register: "-1", wantErr: true},
		{name: "slave too large", slave: "300", register: "1", wantErr: true},
		{name: "fraction", slave: "1", register: "1.5", wantErr: true},
		{name: "huge float", slave: "1", register: "1e9", wantErr: true},
		{name: "quoted too large", slave: "1", register: `"70000"`, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "config.yaml")
			yaml := strings.NewReplacer("SLAVE", tt.slave, "REGISTER", tt.register).Replace(template)
			require.NoError(t, os.WriteFile(path, []byte(yaml), 0o600))
			_, err := Load(path)
			assert.Equal(t, tt.wantErr, err != nil, "error: %v", err)
		})
	}
}
