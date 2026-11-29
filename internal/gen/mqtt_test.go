package gen

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/0to1a/apic/internal/contract"
	"github.com/0to1a/apic/internal/ir"
)

// goRun runs the go command in dir and fails the test on error.
func goRun(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("go", args...)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go %v failed: %v\n%s", args, err, out)
	}
}

const healthOnly = `
version: 1
service: Service
groups:
  - prefix: /
    use: []
    routes:
      - GET /health:
`

// TestGenerate_EmitsMQTTPackage checks that the runtime mqtt package is
// emitted under mqtt/ exactly when the contract has an mqtt: block, as
// verbatim copies of its non-test sources behind the generated header.
func TestGenerate_EmitsMQTTPackage(t *testing.T) {
	files := generateExample(t)

	entries, err := os.ReadDir("runtime/mqtt")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		want["mqtt/"+name] = true
		src, err := os.ReadFile(filepath.Join("runtime/mqtt", name))
		if err != nil {
			t.Fatal(err)
		}
		if got := string(files["mqtt/"+name]); got != runtimeHeader+string(src) {
			t.Errorf("mqtt/%s is not the generated header plus runtime/mqtt/%s", name, name)
		}
	}
	if len(want) == 0 {
		t.Fatal("no runtime/mqtt sources found")
	}
	for name, content := range files {
		if !strings.HasPrefix(string(content), runtimeHeader) {
			t.Errorf("%s does not start with the generated header", name)
		}
		if strings.HasPrefix(name, "mqtt/") && !want[name] {
			t.Errorf("unexpected emitted file %s (test files and notes/ must not be emitted)", name)
		}
	}
	for name := range want {
		if _, ok := files[name]; !ok {
			t.Errorf("%s not emitted", name)
		}
	}

	for name := range generateYAML(t, healthOnly) {
		if strings.HasPrefix(name, "mqtt/") {
			t.Errorf("%s emitted for a contract without mqtt:", name)
		}
	}
}

// TestGenerate_MQTTNeedsImportPath: gen/mqtt.go imports <importPath>/mqtt,
// so an mqtt contract without one is an error, while others don't need it.
func TestGenerate_MQTTNeedsImportPath(t *testing.T) {
	data, err := os.ReadFile("testdata/example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c, err := contract.Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := ir.Resolve(c)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Generate(resolved, ""); err == nil {
		t.Fatal("expected an error for an mqtt contract without an import path")
	}
	resolved.MQTTSubscribe, resolved.MQTTPublish = nil, nil
	if _, err := Generate(resolved, ""); err != nil {
		t.Fatalf("Generate without mqtt and import path: %v", err)
	}
}

// TestGenerate_NoMQTTStillEmitsMQTTGo: like crons.go, mqtt.go is always
// emitted so a removed mqtt: block can't leave a stale one behind.
func TestGenerate_NoMQTTStillEmitsMQTTGo(t *testing.T) {
	files := generateYAML(t, healthOnly)
	if got := string(files["mqtt.go"]); got != runtimeHeader+"package gen\n" {
		t.Fatalf("mqtt.go without mqtt: = %q, want the header and package clause only", got)
	}
	dir := writeModule(t, files)
	goRun(t, dir, "build", "./...")
	goRun(t, dir, "vet", "./...")
}

// TestGenerate_MQTTVariantsBuild covers template branches the example
// doesn't: subscribe-only, publish-only, and topics without params.
func TestGenerate_MQTTVariantsBuild(t *testing.T) {
	for name, block := range map[string]string{
		"subscribe only": "  subscribe:\n    - a/{x}/b:\n        payload:\n          v: int!\n    - status:\n        payload:\n          ok: bool!\n        qos: 2\n",
		"publish only":   "  publish:\n    - a/b:\n        payload:\n          v: int!\n        retain: true\n",
	} {
		t.Run(name, func(t *testing.T) {
			dir := writeModule(t, generateYAML(t, healthOnly+"mqtt:\n"+block))
			goRun(t, dir, "build", "./...")
			goRun(t, dir, "vet", "./...")
		})
	}
}

// TestGenerate_MQTTIntegration runs the generated glue against the embedded
// broker: RunMQTT delivers subscribed messages to the Service (dropping bad
// payloads and handler errors without stalling the topic) and PublishX builds
// topic + payload.
func TestGenerate_MQTTIntegration(t *testing.T) {
	dir := writeModule(t, generateExample(t))
	if err := os.WriteFile(filepath.Join(dir, "gen", "mqtt_integration_test.go"), []byte(mqttIntegrationSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	goRun(t, dir, "test", "./...")
}

const mqttIntegrationSrc = `package gen

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"example.com/testapp/gen/mqtt"
)

type mqttService struct {
	Service
	got chan *DevicesByIDTelemetryMessage
}

func (s *mqttService) DevicesByIDTelemetry(ctx context.Context, msg *DevicesByIDTelemetryMessage) error {
	s.got <- msg
	if msg.Temp < 0 {
		return fmt.Errorf("too cold")
	}
	return nil
}

type logs struct {
	mu    sync.Mutex
	lines []string
}

func (l *logs) Printf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *logs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "\n")
}

// A generated client ID can never be resumed, so it must not leave a
// persistent session behind: clean start, whatever SessionExpiry says.
func TestMQTTClientConfig(t *testing.T) {
	cc, err := mqttClientConfig(MQTTConfig{URL: "tcp://x", SessionExpiry: time.Hour}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(cc.ClientID, "service-") || len(cc.ClientID) != len("service-")+8 || cc.SessionExpiry != 0 {
		t.Fatalf("generated ID config = %q, expiry %v; want service-<8 hex>, 0", cc.ClientID, cc.SessionExpiry)
	}
	cc, err = mqttClientConfig(MQTTConfig{URL: "tcp://x", ClientID: "app-1", SessionExpiry: time.Hour}, nil)
	if err != nil || cc.ClientID != "app-1" || cc.SessionExpiry != time.Hour {
		t.Fatalf("explicit ID config = %q, expiry %v, %v", cc.ClientID, cc.SessionExpiry, err)
	}
	_ = MQTTUser{Rules: []MQTTACLRule{{Filter: "devices/#", Read: true}}}
}

func TestMQTT(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ids := make(chan string, 1)
	m, err := OpenMQTT(ctx, MQTTConfig{Listen: "127.0.0.1:0", Auth: func(id, _ string, _ []byte) bool {
		select {
		case ids <- id:
		default:
		}
		return true
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	svc := &mqttService{got: make(chan *DevicesByIDTelemetryMessage, 100)}
	log := &logs{}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- RunMQTT(runCtx, m, svc, WithLogger(log)) }()

	// RunMQTT subscribes asynchronously: publish until the first one arrives.
	var first *DevicesByIDTelemetryMessage
	for first == nil {
		if err := m.conn.Publish(ctx, "devices/d1/telemetry", []byte("{\"temp\":1}"), 1, false); err != nil {
			t.Fatal(err)
		}
		select {
		case first = <-svc.got:
		case <-time.After(20 * time.Millisecond):
		case <-ctx.Done():
			t.Fatal("RunMQTT never delivered a message")
		}
	}
	if first.ID != "d1" || first.Temp != 1 || first.Battery != nil {
		t.Fatalf("first = %+v", first)
	}

	// Same concrete topic, so these are handled in order after the bad ones.
	for _, payload := range []string{"{", "{\"battery\":3}", "{\"temp\":-5}", "{\"temp\":7,\"battery\":80}"} {
		if err := m.conn.Publish(ctx, "devices/d 2/telemetry", []byte(payload), 1, false); err != nil {
			t.Fatal(err)
		}
	}
	for {
		var msg *DevicesByIDTelemetryMessage
		select {
		case msg = <-svc.got:
		case <-ctx.Done():
			t.Fatal("message after a bad payload was not delivered")
		}
		if msg.Temp == 7 {
			if msg.ID != "d 2" || msg.Battery == nil || *msg.Battery != 80 {
				t.Fatalf("msg = %+v", msg)
			}
			break
		}
	}
	for _, want := range []string{"invalid JSON", "body.temp", "too cold"} {
		if !strings.Contains(log.String(), want) {
			t.Errorf("log missing %q:\n%s", want, log)
		}
	}

	cmds := make(chan *mqtt.Message, 1)
	if err := m.conn.Subscribe(ctx, "devices/+/command", 1, func(_ context.Context, msg *mqtt.Message) error {
		cmds <- msg
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.PublishDevicesByIDCommand(ctx, &DevicesByIDCommandMessage{ID: "d1", Cmd: "reboot"}); err != nil {
		t.Fatal(err)
	}
	select {
	case c := <-cmds:
		if c.Topic != "devices/d1/command" || string(c.Payload) != "{\"cmd\":\"reboot\",\"args\":null}" || c.QoS != 1 {
			t.Fatalf("command = %s %s qos %d", c.Topic, c.Payload, c.QoS)
		}
	case <-ctx.Done():
		t.Fatal("command not received")
	}
	// External mode: a client of the embedded broker, with a generated ID.
	ext, err := OpenMQTT(ctx, MQTTConfig{URL: "tcp://" + m.conn.(*mqtt.Broker).Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer ext.Close()
	if id := <-ids; !strings.HasPrefix(id, "service-") || len(id) != len("service-")+8 {
		t.Errorf("external client ID = %q, want service-<8 hex>", id)
	}
	if err := ext.PublishDevicesByIDCommand(ctx, &DevicesByIDCommandMessage{ID: "d9", Cmd: "ext"}); err != nil {
		t.Fatal(err)
	}
	select {
	case c := <-cmds:
		if c.Topic != "devices/d9/command" || string(c.Payload) != "{\"cmd\":\"ext\",\"args\":null}" {
			t.Fatalf("external command = %s %s", c.Topic, c.Payload)
		}
	case <-ctx.Done():
		t.Fatal("external command not received")
	}

	for _, id := range []string{"", "a/b", "+", "#"} {
		err := m.PublishDevicesByIDCommand(ctx, &DevicesByIDCommandMessage{ID: id, Cmd: "x"})
		if st, ok := err.(*Status); !ok || st.Code != InvalidArgument {
			t.Errorf("PublishDevicesByIDCommand(ID %q) = %v, want InvalidArgument", id, err)
		}
	}

	stop()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("RunMQTT = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunMQTT did not return after ctx was cancelled")
	}
}

// A refused subscription makes RunMQTT return, and it is logged (final
// review #6): RunMQTT usually runs in a goroutine whose error nobody reads.
func TestMQTTSubscribeRefusedLogged(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	broker, err := OpenMQTT(ctx, MQTTConfig{Listen: "127.0.0.1:0", ACL: func(_, _, topic string, write bool) bool {
		return write || topic != "devices/+/telemetry"
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	ext, err := OpenMQTT(ctx, MQTTConfig{URL: "tcp://" + broker.conn.(*mqtt.Broker).Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer ext.Close()
	log := &logs{}
	if err := RunMQTT(ctx, ext, &mqttService{}, WithLogger(log)); err == nil {
		t.Fatal("RunMQTT = nil, want the refusal")
	}
	if !strings.Contains(log.String(), "apic: mqtt subscribe devices/+/telemetry: ") {
		t.Fatalf("log = %q, want the refused subscription", log)
	}
}

// TestMQTTNetwork drives the glue over real TCP with our own MQTT 5 client as
// the device, in both modes: embedded (the app is the broker) and external
// (the app is a client of a second embedded broker standing in for e.g.
// Mosquitto).
func TestMQTTNetwork(t *testing.T) {
	t.Run("embedded", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		app, err := OpenMQTT(ctx, MQTTConfig{Listen: "127.0.0.1:0"})
		if err != nil {
			t.Fatal(err)
		}
		defer app.Close()
		exerciseMQTT(t, ctx, app, app.conn.(*mqtt.Broker).Addr().String())
	})
	t.Run("external", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		b, err := mqtt.NewBroker(mqtt.BrokerConfig{Listen: "127.0.0.1:0"})
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Start(); err != nil {
			t.Fatal(err)
		}
		defer b.Close()
		addr := b.Addr().String()
		app, err := OpenMQTT(ctx, MQTTConfig{URL: "tcp://" + addr})
		if err != nil {
			t.Fatal(err)
		}
		defer app.Close()
		if _, ok := app.conn.(*mqtt.Client); !ok {
			t.Fatalf("URL set but conn is %T, want *mqtt.Client", app.conn)
		}
		exerciseMQTT(t, ctx, app, addr)
	})
}

// exerciseMQTT runs app's RunMQTT and talks to it through network clients of
// the broker at addr.
func exerciseMQTT(t *testing.T, ctx context.Context, app *MQTT, addr string) {
	svc := &mqttService{got: make(chan *DevicesByIDTelemetryMessage, 100)}
	log := &logs{}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- RunMQTT(runCtx, app, svc, WithLogger(log)) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Errorf("RunMQTT = %v", err)
		}
	}()

	dev, err := mqtt.Dial(ctx, mqtt.ClientConfig{URL: "tcp://" + addr})
	if err != nil {
		t.Fatal(err)
	}
	defer dev.Close()
	publish := func(topic, payload string) {
		t.Helper()
		// QoS 1: nil means the server acknowledged it.
		if err := dev.Publish(ctx, topic, []byte(payload), 1, false); err != nil {
			t.Fatalf("publish %s %s: %v", topic, payload, err)
		}
	}

	// RunMQTT subscribes asynchronously: publish until the first one arrives.
	var first *DevicesByIDTelemetryMessage
	for first == nil {
		publish("devices/42/telemetry", "{\"temp\":21.5,\"battery\":90}")
		select {
		case first = <-svc.got:
		case <-time.After(20 * time.Millisecond):
		case <-ctx.Done():
			t.Fatal("RunMQTT never delivered a network message")
		}
	}
	if first.ID != "42" || first.Temp != 21.5 || first.Battery == nil || *first.Battery != 90 {
		t.Fatalf("first = %+v", first)
	}

	// Bad payloads are logged, acked and dropped; each topic keeps flowing.
	// A space/unicode level is a valid string parameter, passed verbatim.
	const odd = "devices/dev 42 é/telemetry"
	publish("devices/42/telemetry", "{")
	publish("devices/42/telemetry", "{\"battery\":1}")
	publish(odd, "{\"temp\":")
	publish(odd, "{\"temp\":3}")
	publish("devices/42/telemetry", "{\"temp\":4}")
	seen := map[string]float64{}
	for seen["42"] != 4 || seen["dev 42 é"] != 3 {
		select {
		case msg := <-svc.got:
			if msg.Temp == 21.5 { // a late duplicate from the retry loop
				continue
			}
			if want := map[string]float64{"42": 4, "dev 42 é": 3}[msg.ID]; msg.Temp != want || seen[msg.ID] != 0 {
				t.Fatalf("unexpected message %+v", msg)
			}
			seen[msg.ID] = msg.Temp
		case <-ctx.Done():
			t.Fatalf("messages after bad payloads not delivered; got %v\nlog:\n%s", seen, log)
		}
	}
	for _, want := range []string{"devices/42/telemetry: dropped message: INVALID_ARGUMENT: invalid JSON", "body.temp", odd + ": dropped message: INVALID_ARGUMENT: invalid JSON"} {
		if !strings.Contains(log.String(), want) {
			t.Errorf("log missing %q:\n%s", want, log)
		}
	}

	// PublishX reaches a network subscriber.
	sub, err := mqtt.Dial(ctx, mqtt.ClientConfig{URL: "tcp://" + addr})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	cmds := make(chan *mqtt.Message, 1)
	if err := sub.Subscribe(ctx, "devices/+/command", 1, func(_ context.Context, msg *mqtt.Message) error {
		cmds <- msg
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.PublishDevicesByIDCommand(ctx, &DevicesByIDCommandMessage{ID: "42", Cmd: "reboot", Args: []string{"now"}}); err != nil {
		t.Fatal(err)
	}
	select {
	case c := <-cmds:
		if c.Topic != "devices/42/command" || string(c.Payload) != "{\"cmd\":\"reboot\",\"args\":[\"now\"]}" || c.QoS != 1 {
			t.Fatalf("command = %s %s qos %d", c.Topic, c.Payload, c.QoS)
		}
	case <-ctx.Done():
		t.Fatal("command not received by the network subscriber")
	}
}
`
