package mqtt

import (
	"context"

	"github.com/eclipse/paho.golang/paho"

	"github.com/dombyte/datalogger/internal/mqttconn"
)

// Session is an open MQTT connection; Dial returns a *paho.Client.
type Session interface {
	Subscribe(ctx context.Context, s *paho.Subscribe) (*paho.Suback, error)
	Disconnect(d *paho.Disconnect) error
	Done() <-chan struct{} // closed when the connection is gone
}

// Dialer opens a new MQTT session that passes every message to onMessage.
type Dialer interface {
	Dial(ctx context.Context, onMessage func(topic string, payload []byte)) (Session, error)
}

// PahoDialer dials with github.com/eclipse/paho.golang (MQTT v5).
type PahoDialer struct {
	broker *mqttconn.Broker
}

// NewDialer checks the address without connecting.
func NewDialer(s mqttconn.Settings) (*PahoDialer, error) {
	s.MaxPacketSize = maxPayloadSize
	broker, err := mqttconn.New(s)
	if err != nil {
		return nil, err
	}
	return &PahoDialer{broker: broker}, nil
}

// Dial connects to the broker. onMessage is called for one message after the other; a
// message is acknowledged when it returns.
func (d *PahoDialer) Dial(
	ctx context.Context, onMessage func(topic string, payload []byte),
) (Session, error) {
	received := func(p paho.PublishReceived) (bool, error) {
		// A retained message is an old value; stamped now it would look like a reading.
		if !p.Packet.Retain {
			onMessage(p.Packet.Topic, p.Packet.Payload)
		}
		return true, nil
	}
	config := paho.ClientConfig{
		OnPublishReceived: []func(paho.PublishReceived) (bool, error){received},
	}
	client, err := d.broker.Connect(ctx, config, nil)
	if err != nil {
		return nil, err
	}
	return client, nil
}
