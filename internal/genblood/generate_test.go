package genblood

import (
	"flag"
	"os"
	"strings"
	"testing"

	"github.com/0to1a/apic/internal/contract"
	"github.com/0to1a/apic/internal/ir"
)

var update = flag.Bool("update", false, "write the golden file instead of comparing against it")

func generate(t *testing.T, src string) (string, error) {
	t.Helper()
	c, err := contract.Parse([]byte(src))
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
	got, err := Generate(resolved, "api")
	return string(got), err
}

// TestGenerate_Golden compares Generate's output for testdata/example.yaml
// against testdata/example.blood. Run with -update after an intentional change.
func TestGenerate_Golden(t *testing.T) {
	src, err := os.ReadFile("testdata/example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	got, err := generate(t, string(src))
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	const goldenPath = "testdata/example.blood"
	if *update {
		if err := os.WriteFile(goldenPath, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(want) != got {
		t.Errorf("output does not match golden. Run `go test ./internal/genblood/... -update` if this change is expected.\n--- got ---\n%s", got)
	}
}

const route = "version: 1\nservice: S\n%TYPES%groups:\n  - prefix: /\n    use: []\n    routes:\n      - %ROUTE%\n"

func contractOf(types, r string) string {
	return strings.NewReplacer("%TYPES%", types, "%ROUTE%", r).Replace(route)
}

func TestGenerate_Errors(t *testing.T) {
	for name, tc := range map[string]struct{ src, want string }{
		"reserved type name": {contractOf("types:\n  Route:\n    id: str!\n", "GET /a:"), `"Route"`},
		"body struct collides with a type": {
			contractOf("types:\n  SaveBody:\n    id: str!\n", "POST /a:\n          name: Save\n          body:\n            x: str!"), `"SaveBody"`},
		"header names that become equal": {
			contractOf("", "GET /a:\n          name: Get\n          header:\n            X-A: str\n            x_a: str"), "x_a"},
	} {
		t.Run(name, func(t *testing.T) {
			c, err := contract.Parse([]byte(tc.src))
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			resolved, err := ir.Resolve(c)
			if err != nil {
				// Resolve already refuses names that also collide in Go.
				if strings.Contains(err.Error(), "more than once") {
					return
				}
				t.Fatalf("Resolve: %v", err)
			}
			if _, err := Generate(resolved, "api"); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("err = %v, want it to name %s", err, tc.want)
			}
		})
	}
}

func TestNamespace(t *testing.T) {
	for path, want := range map[string]string{
		"server/api.blood": "api", "api_gen.blood": "api_gen",
		"server/api": "", "server/api.ts": "", "server/my-api.blood": "", "match.blood": "", "api_tests.blood": "",
	} {
		got, err := Namespace(path)
		if got != want || (err != nil) != (want == "") {
			t.Errorf("Namespace(%q) = %q, %v; want %q", path, got, err, want)
		}
	}
}

func TestQuote(t *testing.T) {
	if got := quote(`/$metadata/"x"`); got != `"/$$metadata/\"x\""` {
		t.Errorf("quote = %s", got)
	}
}
