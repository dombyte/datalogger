package mqtt

import (
	"context"
	"fmt"
	"time"

	"github.com/eclipse/paho.golang/paho"

	"github.com/dombyte/datalogger/internal/mqttconn"
)

// publishTimeout bounds one publish: with QoS 1 and 2 it waits for the broker's
// acknowledgement, which a broker that hangs would delay until the keep-alive fails.
const publishTimeout = 10 * time.Second

// Publisher is an open MQTT session; Dial returns a *paho.Client with a publish timeout.
type Publisher interface {
	Publish(ctx context.Context, p *paho.Publish) (*paho.PublishResponse, error)
	Disconnect(d *paho.Disconnect) error
	Done() <-chan struct{} // closed when the connection is gone
}

// Dialer opens a new MQTT session.
type Dialer interface {
	Dial(ctx context.Context) (Publisher, error)
}

// ConnSettings configures the broker connection.
type ConnSettings struct {
	Address  string // tcp://host:port, tls:// or ssl://; no scheme means tcp
	ClientID string
	Username string // optional
	Password string // optional
	Insecure bool   // TLS without certificate verification (also turns tcp:// into TLS)
	// WillTopic, if set, gets a retained "offline" from the broker when the connection
	// is lost without a DISCONNECT (the last will).
	WillTopic string
}

// PahoDialer dials with github.com/eclipse/paho.golang (MQTT v5).
type PahoDialer struct {
	broker         *mqttconn.Broker
	willTopic      string
	publishTimeout time.Duration
}

// NewDialer checks the address without connecting.
func NewDialer(s ConnSettings) (*PahoDialer, error) {
	broker, err := mqttconn.New(mqttconn.Settings{
		Address: s.Address, ClientID: s.ClientID, Username: s.Username, Password: s.Password,
		Insecure: s.Insecure,
	})
	if err != nil {
		return nil, err
	}
	return &PahoDialer{broker: broker, willTopic: s.WillTopic, publishTimeout: publishTimeout}, nil
}

// Dial connects to the broker and completes the CONNECT handshake.
func (d *PahoDialer) Dial(ctx context.Context) (Publisher, error) {
	var will *paho.WillMessage
	if d.willTopic != "" {
		will = &paho.WillMessage{Topic: d.willTopic, Payload: []byte(Offline), QoS: 1, Retain: true}
	}
	client, err := d.broker.Connect(ctx, paho.ClientConfig{}, will)
	if err != nil {
		return nil, err
	}
	return session{Client: client, publishTimeout: d.publishTimeout}, nil
}

// session is a paho client whose publishes time out.
type session struct {
	*paho.Client
	publishTimeout time.Duration
}

// Publish sends p and waits at most publishTimeout for the broker's acknowledgement.
func (s session) Publish(ctx context.Context, p *paho.Publish) (*paho.PublishResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, s.publishTimeout)
	defer cancel()
	resp, err := s.Client.Publish(ctx, p)
	if err != nil {
		return resp, fmt.Errorf("publish: %w", err)
	}
	return resp, nil
}
