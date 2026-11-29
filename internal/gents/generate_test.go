package gents

import (
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/0to1a/apic/internal/contract"
	"github.com/0to1a/apic/internal/ir"
)

var update = flag.Bool("update", false, "write the golden file instead of comparing against it")

// TestGenerate_Golden compares Generate's output for testdata/example.yaml
// against the committed golden file testdata/example.ts. Run with -update
// to (re)write it after an intentional codegen change.
func TestGenerate_Golden(t *testing.T) {
	data, err := os.ReadFile("testdata/example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c, err := contract.Parse(data)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if errs := ir.Validate(c); len(errs) != 0 {
		t.Fatalf("Validate: %v", errs)
	}
	resolved, err := ir.Resolve(c)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	got, err := Generate(resolved)
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}

	const goldenPath = "testdata/example.ts"
	if *update {
		if err := os.WriteFile(goldenPath, got, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}

	want, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read golden (run `go test ./internal/gents/... -update` if this is expected): %v", err)
	}
	if string(want) != string(got) {
		t.Errorf("output does not match golden. Run `go test ./internal/gents/... -update` if this change is expected.\n--- got ---\n%s", got)
	}
}

// TestGenerate_StreamClient runs testdata/stream_client.test.ts against the
// generated client with Node's built-in TypeScript support. Skipped when no
// node on PATH can run .ts files directly (Node < 22.18 / 23.6).
func TestGenerate_StreamClient(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node not found")
	}
	if err := exec.Command("node", "-e", "process.exit(process.features.typescript ? 0 : 1)").Run(); err != nil {
		t.Skip("node cannot run TypeScript directly")
	}

	dir := t.TempDir()
	for name, src := range map[string]string{"api.ts": "testdata/example.ts", "stream_client.test.ts": "testdata/stream_client.test.ts"} {
		data, err := os.ReadFile(src)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("node", "stream_client.test.ts")
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("node stream_client.test.ts failed: %v\n%s", err, out)
	}
}

// TestGenerate_NoMQTTTypes: MQTT has no TypeScript output, so the MQTT
// message structs stay out of it (final review #7).
func TestGenerate_NoMQTTTypes(t *testing.T) {
	data, err := os.ReadFile("../gen/testdata/example.yaml") // has an mqtt: block
	if err != nil {
		t.Fatal(err)
	}
	c, err := contract.Parse(data)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	resolved, err := ir.Resolve(c)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if len(resolved.MQTTSubscribe) == 0 {
		t.Fatal("example has no MQTT topics")
	}
	got, err := Generate(resolved)
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	for _, m := range append(resolved.MQTTSubscribe, resolved.MQTTPublish...) {
		if strings.Contains(string(got), "interface "+m.Message.Name+" ") {
			t.Errorf("TypeScript output has MQTT message %s", m.Message.Name)
		}
	}
}
