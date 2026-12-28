package config

import (
	"fmt"
	"slices"
	"strings"

	"github.com/dombyte/datalogger/internal/mqttconn"
)

// mqttTopic is a topic on a broker.
type mqttTopic struct{ broker, topic string }

// mqttPublish is a point an output publishes after a message arrived, and where.
type mqttPublish struct {
	to            mqttTopic
	output, point string
}

// loopSearch is a depth-first search for a cycle of topics.
type loopSearch struct {
	published  map[mqttTopic][]mqttPublish // after a message on the topic
	path, done map[mqttTopic]bool
}

// validateMQTTLoops checks that no message an MQTT device reads leads, through the MQTT
// outputs and other MQTT devices, back to its own topic: it would circle forever.
func (c *Config) validateMQTTLoops() error {
	s := loopSearch{
		published: map[mqttTopic][]mqttPublish{},
		path:      map[mqttTopic]bool{},
		done:      map[mqttTopic]bool{},
	}
	var read []mqttTopic // in the order of the config, for a stable error
	for _, d := range c.Devices {
		if d.Type != "mqtt" {
			continue
		}
		for _, p := range d.Points {
			from := mqttTopic{brokerID(d.MQTT.Address, d.MQTT.Insecure), p.Topic}
			read = append(read, from)
			s.published[from] = append(s.published[from], c.mqttPublished(d.Name, p.Name)...)
		}
	}
	for _, from := range read {
		if err := s.visit(from); err != nil {
			return err
		}
	}
	return nil
}

// mqttPublished returns where the MQTT outputs publish a point.
func (c *Config) mqttPublished(device, point string) []mqttPublish {
	entry := device + pathSeparator + point
	var published []mqttPublish
	for _, o := range c.Outputs {
		if o.Type != "mqtt" || !slices.Contains(o.Devices, device) ||
			slices.Contains(o.ExcludePoints, entry) {
			continue
		}
		to := mqttTopic{
			brokerID(o.Mqtt.Address, o.Mqtt.Insecure), o.Mqtt.Topic + pathSeparator + entry,
		}
		published = append(published, mqttPublish{to: to, output: o.Name, point: entry})
	}
	return published
}

// visit follows what is published after a message on from; it fails when that leads
// back to a topic on the way there.
func (s *loopSearch) visit(from mqttTopic) error {
	if s.done[from] {
		return nil
	}
	s.path[from] = true
	for _, p := range s.published[from] {
		if s.path[p.to] {
			return fmt.Errorf("output %s: publishing %s to %s closes a loop: an MQTT device "+
				"reads it and leads back there", p.output, p.point, p.to.topic)
		}
		if err := s.visit(p.to); err != nil {
			return err
		}
	}
	s.path[from], s.done[from] = false, true
	return nil
}

// brokerID is the host and port a connection dials, so that spellings of one broker
// compare equal. Names are not resolved.
func brokerID(address string, insecure bool) string {
	broker, err := mqttconn.New(mqttconn.Settings{Address: address, Insecure: insecure})
	if err != nil {
		return address // rejected when the component is created
	}
	return strings.ToLower(broker.HostPort())
}
