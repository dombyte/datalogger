// Package mqttconn opens MQTT v5 connections to a broker, over TCP or TLS.
package mqttconn

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"
)

const (
	// keepAliveSeconds is the MQTT keep-alive interval sent in CONNECT.
	keepAliveSeconds = 30

	// connectTimeout bounds the TCP/TLS dial and the CONNECT handshake.
	connectTimeout = 10 * time.Second

	// plainPort and tlsPort are the registered MQTT ports.
	plainPort = "1883"
	tlsPort   = "8883"
)

// Settings configures the connection to a broker.
type Settings struct {
	Address  string // tcp://host:port, tls:// or ssl://; no scheme means tcp
	ClientID string
	Username string // optional
	Password string // optional
	Insecure bool   // TLS without certificate verification (also turns tcp:// into TLS)
	// MaxPacketSize, if set, tells the broker not to send larger packets; the client
	// would hold each one in memory.
	MaxPacketSize uint32
}

// Broker is a broker that can be connected to.
type Broker struct {
	settings   Settings
	host       string // host:port
	serverName string // host, checked against the broker certificate
	useTLS     bool
}

// HostPort returns the host:port that Connect dials.
func (b *Broker) HostPort() string { return b.host }

// New checks the address without connecting.
func New(s Settings) (*Broker, error) {
	address := s.Address
	if !strings.Contains(address, "://") {
		address = "tcp://" + address
	}
	u, err := url.Parse(address)
	if err != nil {
		return nil, fmt.Errorf("mqtt: address: %w", err)
	}
	tlsScheme, ok := schemeUsesTLS(u.Scheme)
	if !ok {
		return nil, fmt.Errorf("mqtt: address: unsupported scheme %q", u.Scheme)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("mqtt: address %q has no host", s.Address)
	}
	useTLS := tlsScheme || s.Insecure
	return &Broker{
		settings: s, host: hostPort(u, useTLS), serverName: u.Hostname(), useTLS: useTLS,
	}, nil
}

// hostPort returns host:port, with the standard MQTT port for an address without one.
func hostPort(u *url.URL, useTLS bool) string {
	switch {
	case u.Port() != "":
		return u.Host
	case useTLS:
		return net.JoinHostPort(u.Hostname(), tlsPort)
	default:
		return net.JoinHostPort(u.Hostname(), plainPort)
	}
}

// schemeUsesTLS reports whether a supported scheme means TLS; ok is false for
// unsupported schemes.
func schemeUsesTLS(scheme string) (useTLS, ok bool) {
	switch scheme {
	case "tcp", "mqtt":
		return false, true
	case "tls", "ssl", "mqtts":
		return true, true
	default:
		return false, false
	}
}

// Connect dials the broker and completes the CONNECT handshake with a clean session.
// config holds the caller's handlers (its ClientID and Conn are set here); will, if not
// nil, is published by the broker when the connection breaks.
func (b *Broker) Connect(
	ctx context.Context, config paho.ClientConfig, will *paho.WillMessage,
) (*paho.Client, error) {
	ctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()

	conn, err := b.dialConn(ctx)
	if err != nil {
		return nil, err
	}

	// paho writes from several goroutines (publishes, pings, acknowledgements); a
	// tls.Conn would interleave their frames, the wrapper serialises the writes.
	config.ClientID, config.Conn = b.settings.ClientID, packets.NewThreadSafeConn(conn)
	client := paho.NewClient(config)
	connect := &paho.Connect{
		ClientID:    b.settings.ClientID,
		KeepAlive:   keepAliveSeconds,
		CleanStart:  true,
		WillMessage: will,
	}
	if b.settings.MaxPacketSize > 0 {
		// RequestProblemInfo is the protocol's default; false would drop reason strings.
		connect.Properties = &paho.ConnectProperties{
			MaximumPacketSize: &b.settings.MaxPacketSize, RequestProblemInfo: true,
		}
	}
	if b.settings.Username != "" {
		connect.Username, connect.UsernameFlag = b.settings.Username, true
		connect.Password, connect.PasswordFlag = []byte(b.settings.Password), true
	}
	if _, err := client.Connect(ctx, connect); err != nil {
		_ = config.Conn.Close() // the CONNECT error is the one to report
		return nil, fmt.Errorf("connect: %w", err)
	}
	return client, nil
}

// dialConn opens the TCP connection, wrapped in TLS when configured.
func (b *Broker) dialConn(ctx context.Context) (net.Conn, error) {
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", b.host)
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}
	if !b.useTLS {
		return conn, nil
	}

	tlsConn := tls.Client(conn, &tls.Config{
		ServerName:         b.serverName,
		InsecureSkipVerify: b.settings.Insecure,
		MinVersion:         tls.VersionTLS12,
	})
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		_ = conn.Close() // the handshake error is the one to report
		return nil, fmt.Errorf("tls handshake: %w", err)
	}
	return tlsConn, nil
}
