package ir

import (
	"testing"

	"github.com/0to1a/apic/internal/contract"
)

func TestValidate_MQTT(t *testing.T) {
	tests := []struct{ name, mqtt, want string }{
		{"qos out of range", "  subscribe:\n    - a/b:\n        payload: T\n        qos: 3\n", "line 15: "},
		{"retain on subscribe", "  subscribe:\n    - a/b:\n        payload: T\n        retain: true\n", "retain is only valid on publish"},
		{"missing payload", "  subscribe:\n    - a/b:\n        qos: 1\n", `"payload" is required`},
		{"literal plus", "  subscribe:\n    - a/+/b:\n        payload: T\n", "wildcard"},
		{"literal hash", "  subscribe:\n    - a/#:\n        payload: T\n", "wildcard"},
		{"partial level", "  subscribe:\n    - a/{id}x/b:\n        payload: T\n", "whole topic level"},
		{"duplicate", "  subscribe:\n    - a/b:\n        payload: T\n    - a/b:\n        payload: T\n", "duplicate"},
		{"same filter", "  subscribe:\n    - a/{id}/x:\n        payload: T\n    - a/{dev}/x:\n        payload: T\n", `same filter "a/+/x" as "a/{id}/x"`},
		{"dollar sys", "  subscribe:\n    - $SYS/x:\n        payload: T\n", "reserved"},
		{"dollar share", "  subscribe:\n    - $share/g/a:\n        payload: T\n", "reserved"},
		{"both directions", "  subscribe:\n    - a/b:\n        payload: T\n  publish:\n    - a/b:\n        payload: T\n", `struct name "ABMessage"`},
		{"unknown payload type", "  subscribe:\n    - a/b:\n        payload: Nope\n", `unknown type "Nope"`},
		{"collides with route", "  subscribe:\n    - health:\n        payload: T\n        name: GetHealth\n", `method name "GetHealth" already used by GET /health`},
		{"collides with type", "  subscribe:\n    - a:\n        payload: T\n        name: T\n", `"TMessage"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			doc := "version: 1\nservice: Service\ntypes:\n  T:\n    x: str!\n  TMessage:\n    y: str!\ngroups:\n  - prefix: /\n    use: []\n    routes:\n      - GET /health:\nmqtt:\n" + tt.mqtt
			assertOneError(t, validateYAML(t, doc), tt.want)
		})
	}
}

func TestResolve_MQTT(t *testing.T) {
	c, err := contract.Parse([]byte(`
version: 1
service: Service
types:
  Telemetry:
    temp: num!
groups:
  - prefix: /
    use: []
    routes:
      - GET /health:
mqtt:
  subscribe:
    - devices/{id}/telemetry:
        payload: Telemetry
        qos: 1
  publish:
    - devices/{id}/command:
        payload:
          cmd: str!
          extends: Telemetry
        retain: true
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if errs := Validate(c); len(errs) != 0 {
		t.Fatalf("Validate: %v", errs)
	}
	r, err := Resolve(c)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	s, p := r.MQTTSubscribe[0], r.MQTTPublish[0]
	if s.Filter != "devices/+/telemetry" || s.MethodName != "DevicesByIDTelemetry" || s.QoS != 1 || s.Retain || s.Message.Name != "DevicesByIDTelemetryMessage" {
		t.Errorf("sub = %+v", s)
	}
	if len(s.Params) != 1 || s.Params[0] != "id" {
		t.Errorf("params = %v", s.Params)
	}
	f := s.Message.Fields
	if len(f) != 2 || f[0].GoName != "ID" || f[0].Source != SourceTopic || f[0].SourceName != "id" || f[1].GoName != "Temp" || f[1].Source != SourceBody {
		t.Errorf("sub fields = %+v", f)
	}
	if StructTag(f[0]) != `topic:"id" json:"-"` {
		t.Errorf("tag = %s", StructTag(f[0]))
	}
	if p.MethodName != "PublishDevicesByIDCommand" || p.Message.Name != "DevicesByIDCommandMessage" || !p.Retain || p.Topic != "devices/{id}/command" || len(p.Message.Fields) != 3 {
		t.Errorf("pub = %+v", p)
	}
	found := 0
	for _, ty := range r.MQTTTypes {
		if ty.Name == s.Message.Name || ty.Name == p.Message.Name {
			found++
		}
	}
	if found != 2 {
		t.Errorf("message structs not appended to MQTTTypes")
	}
	for _, ty := range r.Types {
		if ty.Name == s.Message.Name || ty.Name == p.Message.Name {
			t.Errorf("message struct %s in Types: it would reach the TypeScript output", ty.Name)
		}
	}
}
