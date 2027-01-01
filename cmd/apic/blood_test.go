package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const bloodRoutes = `version: 1
service: Service
groups:
  - prefix: /
    use: []
    routes:
      - GET /health:
          resp:
            status: str!
`

func writeContract(t *testing.T, content string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "apic.yaml"), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// blood: without out: writes no Go at all; with out: it writes both.
func TestBlood_GoIsOptional(t *testing.T) {
	for name, tc := range map[string]struct {
		header string
		wantGo bool
	}{
		"blood only":    {"blood: server/api.blood\n", false},
		"blood and out": {"blood: server/api.blood\nout: gen/\n", true},
		"neither":       {"", true},
	} {
		t.Run(name, func(t *testing.T) {
			dir := writeContract(t, tc.header+bloodRoutes)
			var out, errOut bytes.Buffer
			if err := runGenerate(dir, false, &out, &errOut); err != nil {
				t.Fatalf("generate: %v\n%s", err, errOut.String())
			}
			if _, err := os.Stat(filepath.Join(dir, "gen", "types.go")); (err == nil) != tc.wantGo {
				t.Errorf("Go output: %v, want it: %v", err, tc.wantGo)
			}
			if err := runDiff(dir, &out, &errOut); err != nil {
				t.Errorf("diff after generate: %v\n%s", err, errOut.String())
			}
		})
	}
}

func TestBlood_DiffFindsDrift(t *testing.T) {
	dir := writeContract(t, "blood: api.blood\n"+bloodRoutes)
	var out, errOut bytes.Buffer
	if err := runDiff(dir, &out, &errOut); err == nil || !strings.Contains(errOut.String(), "api.blood (missing)") {
		t.Errorf("missing: %v, %s", err, errOut.String())
	}
	if err := runGenerate(dir, false, &out, &errOut); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "api.blood"), []byte("namespace api\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	errOut.Reset()
	if err := runDiff(dir, &out, &errOut); err == nil || !strings.Contains(errOut.String(), "api.blood (modified)") {
		t.Errorf("modified: %v, %s", err, errOut.String())
	}
}

// What only Go can express is refused, not dropped.
func TestBlood_Refusals(t *testing.T) {
	var out, errOut bytes.Buffer
	dir := writeContract(t, "blood: api.blood\ncrons:\n  - cleanup:\n      every: 1h\n"+bloodRoutes)
	if err := runGenerate(dir, false, &out, &errOut); err == nil || !strings.Contains(err.Error(), "crons") {
		t.Errorf("crons: %v %s", err, errOut.String())
	}
	dir = writeContract(t, "blood: api.blood\n"+bloodRoutes)
	if err := runGenerate(dir, true, &out, &errOut); err == nil || !strings.Contains(err.Error(), "--stubs") {
		t.Errorf("stubs: %v", err)
	}
}
