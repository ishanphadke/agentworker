package main

import (
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestBinaryAgainstRealSamples builds the actual binary and runs it, to
// check the wiring in main() end to end rather than just the functions it
// calls. It uses samples that reference no subgraphs, since the test
// fixtures under internal/engine/testdata/workflows resolve subgraph
// sources relative to the workflows root rather than the sample's own
// directory, which does not match how this CLI resolves them.
func TestBinaryAgainstRealSamples(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping build+exec integration test in -short mode")
	}

	bin := filepath.Join(t.TempDir(), "agentworker")
	build := exec.Command("go", "build", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building binary: %v\n%s", err, out)
	}

	repoRoot, err := filepath.Abs("../..")
	if err != nil {
		t.Fatalf("resolving repo root: %v", err)
	}

	t.Run("valid sample", func(t *testing.T) {
		path := filepath.Join(repoRoot, "internal/engine/testdata/workflows/valid/incident-triage.yaml")
		cmd := exec.Command(bin, "agent", "validate", path)
		out, err := cmd.CombinedOutput()

		if err != nil {
			t.Fatalf("agent validate exited with error: %v\noutput:\n%s", err, out)
		}
		if !strings.Contains(string(out), "is valid") {
			t.Errorf("output = %q, want it to report success", out)
		}
	})

	t.Run("invalid sample", func(t *testing.T) {
		path := filepath.Join(repoRoot, "internal/engine/testdata/workflows/invalid/route-without-edge.yaml")
		cmd := exec.Command(bin, "agent", "validate", path)
		out, err := cmd.CombinedOutput()

		exitErr, ok := err.(*exec.ExitError)
		if !ok {
			t.Fatalf("agent validate did not fail as expected, err=%v\noutput:\n%s", err, out)
		}
		if exitErr.ExitCode() != 1 {
			t.Errorf("exit code = %d, want 1", exitErr.ExitCode())
		}
		if !strings.Contains(string(out), "failed validation") {
			t.Errorf("output = %q, want it to say validation failed", out)
		}
	})
}
