package mqttconn

import (
	"context"
	"io"
	"net"
	"testing"

	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewParsesTheAddress(t *testing.T) {
	t.Parallel()
	tests := []struct {
		address, host string
		insecure, tls bool
		wantErr       bool
	}{
		{address: "broker:1883", host: "broker:1883"},
		{address: "mqtt://broker:1883", host: "broker:1883"},
		{address: "mqtts://broker:8883", host: "broker:8883", tls: true},
		{address: "ssl://broker:8883", host: "broker:8883", tls: true},
		{address: "tcp://broker:1883", host: "broker:1883", insecure: true, tls: true},
		{address: "broker", host: "broker:1883"},
		{address: "tcp://[::1]", host: "[::1]:1883"},
		{address: "mqtts://broker", host: "broker:8883", tls: true},
		{address: "tcp://broker", host: "broker:8883", insecure: true, tls: true},
		{address: "ftp://broker", wantErr: true},
		{address: "tcp://", wantErr: true},
		{address: "tcp://bro ker:1", wantErr: true},
	}
	for _, tt := range tests {
		b, err := New(Settings{Address: tt.address, Insecure: tt.insecure})
		if tt.wantErr {
			assert.Error(t, err, tt.address)
			continue
		}
		require.NoError(t, err, tt.address)
		assert.Equal(t, tt.host, b.host, tt.address)
		assert.Equal(t, tt.tls, b.useTLS, tt.address)
	}
}

func TestConnectFailsWhenNothingListens(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, listener.Close())
	b, err := New(Settings{Address: listener.Addr().String()})
	require.NoError(t, err)

	_, err = b.Connect(context.Background(), paho.ClientConfig{}, nil)
	assert.ErrorContains(t, err, "dial")
}

// The size limit reaches the broker in CONNECT.
func TestConnectSendsMaximumPacketSize(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	got := make(chan *packets.Properties, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		cp, err := packets.ReadPacket(conn)
		if err != nil {
			return
		}
		got <- cp.Content.(*packets.Connect).Properties
		_, _ = (&packets.Connack{}).WriteTo(conn)
		// Until the client hangs up: a keep-alive ping may come before its DISCONNECT.
		_, _ = io.Copy(io.Discard, conn)
	}()
	b, err := New(Settings{Address: listener.Addr().String(), MaxPacketSize: 1024})
	require.NoError(t, err)

	client, err := b.Connect(context.Background(), paho.ClientConfig{}, nil)
	require.NoError(t, err)
	properties := <-got
	require.NotNil(t, properties.MaximumPacketSize)
	assert.Equal(t, uint32(1024), *properties.MaximumPacketSize)
	assert.Nil(t, properties.RequestProblemInfo, "left at the default")
	require.NoError(t, client.Disconnect(&paho.Disconnect{}))
}
