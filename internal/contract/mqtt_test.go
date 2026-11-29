package contract

import (
	"strings"
	"testing"
)

const mqttHead = "version: 1\nservice: Service\ngroups:\n  - prefix: /\n    use: []\n    routes:\n      - GET /health:\n"

func TestParse_MQTT(t *testing.T) {
	c, err := Parse([]byte(mqttHead + `mqtt:
  subscribe:
    - devices/{id}/telemetry:
        payload: Telemetry
        qos: 1
    - devices/{id}/status:
        payload:
          online: bool!
        name: DeviceStatus
  publish:
    - devices/{id}/command:
        payload: Command
        qos: 1
        retain: true
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if len(c.MQTT.Subscribe) != 2 || len(c.MQTT.Publish) != 1 {
		t.Fatalf("got %+v", c.MQTT)
	}
	s0, s1, p0 := c.MQTT.Subscribe[0], c.MQTT.Subscribe[1], c.MQTT.Publish[0]
	if s0.Topic != "devices/{id}/telemetry" || s0.Payload.Ref != "Telemetry" || s0.QoS != 1 || s0.Loc.Line != 10 {
		t.Errorf("s0 = %+v", s0)
	}
	if s1.Name != "DeviceStatus" || len(s1.Payload.Fields) != 1 || s1.Payload.Fields[0].Name != "online" {
		t.Errorf("s1 = %+v", s1)
	}
	if !p0.Retain || p0.QoS != 1 {
		t.Errorf("p0 = %+v", p0)
	}
}

func TestParse_MQTTErrors(t *testing.T) {
	tests := []struct{ name, body, want string }{
		{"unknown mqtt key", "mqtt:\n  listen: x\n", `unknown mqtt key "listen"`},
		{"unknown entry key", "mqtt:\n  subscribe:\n    - a/b:\n        payload: T\n        ttl: 1\n", `unknown mqtt topic key "ttl"`},
		{"not a list", "mqtt:\n  subscribe:\n    a/b:\n      payload: T\n", "subscribe must be a list"},
		{"qos not int", "mqtt:\n  subscribe:\n    - a/b:\n        payload: T\n        qos: high\n", "qos must be an integer"},
		{"retain not bool", "mqtt:\n  publish:\n    - a/b:\n        payload: T\n        retain: maybe\n", "retain must be true or false"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(mqttHead + tt.body))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want %q", err, tt.want)
			}
		})
	}
}
