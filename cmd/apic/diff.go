package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/spf13/cobra"

	"github.com/0to1a/apic/internal/ir"
)

func newDiffCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "diff",
		Short: "Check whether the generated output is up to date with apic.yaml",
		RunE: func(cmd *cobra.Command, args []string) error {
			return runDiff(".", cmd.OutOrStdout(), cmd.ErrOrStderr())
		},
	}
}

// runDiff regenerates every output in memory and compares it byte for byte
// against what's on disk. It never touches service.go (the stub file) — that
// file is out of scope for this check entirely.
func runDiff(dir string, stdout, stderr io.Writer) error {
	c, resolved, err := loadAndResolve(dir, stderr)
	if err != nil {
		return err
	}

	var diffs []string
	if wantsGo(c) {
		if diffs, err = diffGo(dir, outDir(dir, c), resolved, stderr); err != nil {
			return err
		}
	}
	single, err := generateSingleFiles(dir, c, resolved)
	if err != nil {
		return err
	}
	for _, f := range single {
		if got, readErr := os.ReadFile(f.path); readErr != nil {
			diffs = append(diffs, f.path+" (missing)")
		} else if !bytes.Equal(got, f.content) {
			diffs = append(diffs, f.path+" (modified)")
		}
	}

	if len(diffs) == 0 {
		fmt.Fprintln(stdout, "up to date")
		return nil
	}
	sort.Strings(diffs)
	for _, name := range diffs {
		fmt.Fprintf(stderr, "%s: out of date\n", name)
	}
	return fmt.Errorf("generated output is out of date with apic.yaml (%d file(s))", len(diffs))
}

// diffGo lists the files of the Go package in out that are missing, modified
// or no longer generated.
func diffGo(dir, out string, resolved *ir.ContractIR, stderr io.Writer) ([]string, error) {
	files, err := generateGo(dir, out, resolved, stderr)
	if err != nil {
		return nil, err
	}

	var names []string
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)

	var diffs []string
	for _, name := range names {
		want := files[name]
		path := filepath.Join(out, name)
		got, readErr := os.ReadFile(path)
		if readErr != nil {
			diffs = append(diffs, path+" (missing)")
			continue
		}
		if !bytes.Equal(got, want) {
			diffs = append(diffs, path+" (modified)")
		}
	}

	produced := map[string]bool{}
	for _, name := range names {
		produced[name] = true
	}
	if entries, readErr := os.ReadDir(out); readErr == nil {
		for _, e := range entries {
			if !e.IsDir() && strings.HasSuffix(e.Name(), ".go") && !produced[e.Name()] {
				diffs = append(diffs, filepath.Join(out, e.Name())+" (stale, no longer generated)")
			}
		}
	}

	if entries, readErr := os.ReadDir(filepath.Join(out, "mqtt")); readErr == nil {
		for _, e := range entries {
			if _, ok := files["mqtt/"+e.Name()]; !ok && e.Type().IsRegular() && strings.HasSuffix(e.Name(), ".go") {
				diffs = append(diffs, filepath.Join(out, "mqtt", e.Name())+" (stale, no longer generated)")
			}
		}
	}

	return diffs, nil
}
