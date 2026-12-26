package main

import (
	"bytes"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/eclipse/paho.golang/packets"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// broker accepts one client and, after its subscription, publishes a retained message
// and then a live one on the topic "plug".
func broker(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			cp, err := packets.ReadPacket(conn)
			if err != nil {
				return
			}
			switch p := cp.Content.(type) {
			case *packets.Connect:
				_, err = (&packets.Connack{}).WriteTo(conn)
			case *packets.Subscribe:
				_, _ = (&packets.Suback{PacketID: p.PacketID, Reasons: []byte{1}}).WriteTo(conn)
				old := &packets.Publish{Topic: "plug", Retain: true, Payload: []byte(`{"w": 1}`)}
				_, _ = old.WriteTo(conn)
				live := &packets.Publish{Topic: "plug", Payload: []byte(`{"w": 230}`)}
				_, err = live.WriteTo(conn)
			}
			if err != nil {
				return
			}
		}
	}()
	return listener.Addr().String()
}

// An MQTT device is done when every point has arrived; a retained message is no
// reading.
func TestOnceReadsAnMQTTDevice(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(`
devices:
  - name: plug
    type: mqtt
    mqtt: {address: "tcp://`+broker(t)+`", topic: plug}
    points:
      - {name: power, json_path: w, unit: W}
outputs:
  - name: mqtt
    type: mqtt
    devices: [plug]
    mqtt: {address: "tcp://127.0.0.1:1"}
`), 0o600))

	var stdout, stderr bytes.Buffer
	code := run([]string{"datalogger", "-config", path, "-once"}, &stdout, &stderr)

	assert.Equal(t, 0, code, stderr.String())
	assert.Regexp(t, `plug\s+power\s+230\s+W`, stdout.String())
}
