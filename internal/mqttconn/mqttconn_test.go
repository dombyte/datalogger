package mqttconn

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http/httptest"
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

// fakeBroker answers one CONNECT on listener with reason and returns what it received.
func fakeBroker(t *testing.T, listener net.Listener, reason byte) <-chan *packets.Connect {
	t.Helper()
	t.Cleanup(func() { _ = listener.Close() })
	got := make(chan *packets.Connect, 1)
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
		got <- cp.Content.(*packets.Connect)
		_, _ = (&packets.Connack{ReasonCode: reason}).WriteTo(conn)
		// Until the client hangs up: a keep-alive ping may come before its DISCONNECT.
		_, _ = io.Copy(io.Discard, conn)
	}()
	return got
}

// The size limit reaches the broker in CONNECT.
func TestConnectSendsMaximumPacketSize(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	got := fakeBroker(t, listener, 0)
	b, err := New(Settings{Address: listener.Addr().String(), MaxPacketSize: 1024})
	require.NoError(t, err)

	client, err := b.Connect(context.Background(), paho.ClientConfig{}, nil)
	require.NoError(t, err)
	properties := (<-got).Properties
	require.NotNil(t, properties.MaximumPacketSize)
	assert.Equal(t, uint32(1024), *properties.MaximumPacketSize)
	assert.Nil(t, properties.RequestProblemInfo, "left at the default")
	require.NoError(t, client.Disconnect(&paho.Disconnect{}))
}

// tlsListener listens with the self-signed certificate of httptest.
func tlsListener(t *testing.T) net.Listener {
	t.Helper()
	server := httptest.NewTLSServer(nil)
	t.Cleanup(server.Close)
	listener, err := tls.Listen("tcp", "127.0.0.1:0", server.TLS.Clone())
	require.NoError(t, err)
	return listener
}

func TestConnectWithTLSAndLogin(t *testing.T) {
	t.Parallel()
	listener := tlsListener(t)
	got := fakeBroker(t, listener, 0)
	b, err := New(Settings{
		Address: "mqtts://" + listener.Addr().String(), Insecure: true,
		Username: "user", Password: "example",
	})
	require.NoError(t, err)

	client, err := b.Connect(context.Background(), paho.ClientConfig{}, nil)
	require.NoError(t, err)
	connect := <-got
	assert.Equal(t, "user", connect.Username)
	assert.Equal(t, "example", string(connect.Password))
	require.NoError(t, client.Disconnect(&paho.Disconnect{}))
}

func TestConnectRejectsAnUnknownCertificate(t *testing.T) {
	t.Parallel()
	listener := tlsListener(t)
	fakeBroker(t, listener, 0)
	b, err := New(Settings{Address: "mqtts://" + listener.Addr().String()})
	require.NoError(t, err)

	_, err = b.Connect(context.Background(), paho.ClientConfig{}, nil)
	assert.ErrorContains(t, err, "tls handshake")
}

func TestConnectReportsARefusal(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	const notAuthorized = 0x87
	fakeBroker(t, listener, notAuthorized)
	b, err := New(Settings{Address: listener.Addr().String()})
	require.NoError(t, err)

	_, err = b.Connect(context.Background(), paho.ClientConfig{}, nil)
	assert.ErrorContains(t, err, "connect:")
}

// An address without a port dials the registered one.
func TestHostPort(t *testing.T) {
	t.Parallel()
	broker, err := New(Settings{Address: "broker"})
	require.NoError(t, err)
	assert.Equal(t, "broker:1883", broker.HostPort())
}
