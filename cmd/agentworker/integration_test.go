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

	// The shipped sample is the one a user is told to try first, so the
	// binary running it is the claim worth checking rather than the
	// definitions this package writes itself.
	t.Run("running the shipped sample", func(t *testing.T) {
		cmd := exec.Command(bin, "agent", "run",
			"--home", t.TempDir(),
			"--allow", "uppercase(ship it*)",
			"--set", `parts=["ship it","tests pass"]`,
			filepath.Join(repoRoot, "agents/shout.yaml"))
		out, err := cmd.CombinedOutput()

		if err != nil {
			t.Fatalf("agent run exited with error: %v\noutput:\n%s", err, out)
		}
		if !strings.Contains(string(out), `"SHIP IT\n\nTESTS PASS"`) {
			t.Errorf("output = %q, want the tool node's write", out)
		}
	})

	t.Run("the shipped sample parks with nothing allowed", func(t *testing.T) {
		cmd := exec.Command(bin, "agent", "run",
			"--home", t.TempDir(),
			"--set", `parts=["ship it"]`,
			filepath.Join(repoRoot, "agents/shout.yaml"))
		out, err := cmd.CombinedOutput()

		exitErr, ok := err.(*exec.ExitError)
		if !ok {
			t.Fatalf("agent run did not park as expected, err=%v\noutput:\n%s", err, out)
		}
		if exitErr.ExitCode() != 3 {
			t.Errorf("exit code = %d, want 3 (parked)\noutput:\n%s", exitErr.ExitCode(), out)
		}
		if !strings.Contains(string(out), "waiting for a person") {
			t.Errorf("output = %q, want it to say what the run is waiting for", out)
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
