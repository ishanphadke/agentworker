package functions

import (
	"context"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// TestReleaseGateRunsEndToEnd is the integration proof the beads issue asks
// for: a graph loaded from YAML, dispatched through a real engine.Registry,
// and driven to completion by a real engine.Executor, with only this
// package's Runner registered. Every node in it is kind: function, and the
// four builtins it exercises (verify_signatures, changelog_has_entry,
// all_checks_passed, assemble_brief) are drawn straight from the shipped
// library rather than test doubles.
//
// The shape is release-checklist.yaml's function backbone with the join
// removed: two independent checks feed a gate that decides ready or
// blocked, then a brief summarizes whatever failures the checks recorded.
// Real input (which artifacts exist, what the changelog says) is not
// something a pure function can produce, so it is seeded directly into the
// starting checkpoint the way a tool node's output would be in a full run.
const releaseGateDef = `
version: v1
name: release-gate
entry: verify

state:
  artifacts:     { type: array, reducer: append }
  changelog:     string
  version:       string
  checks_passed: { type: integer, reducer: add }
  required:      integer
  failures:      { type: array, reducer: append }
  brief:         string

nodes:
  verify:
    kind: function
    fn: verify_signatures
    args:
      files: artifacts
    routes: [signed, unsigned]

  changelog_check:
    kind: function
    fn: changelog_has_entry
    args:
      changelog: changelog
      release: version
    routes: [present, missing]

  gate:
    kind: function
    fn: all_checks_passed
    args:
      passed: checks_passed
      required: required
    routes: [ready, blocked]

  finish:
    kind: function
    fn: assemble_brief
    args:
      parts: failures

edges:
  verify:
    signed: changelog_check
    unsigned: changelog_check
  changelog_check:
    present: gate
    missing: gate
  gate:
    ready: finish
    blocked: finish
`

func newReleaseGateExecutor(t *testing.T) (*engine.Executor, *engine.MemoryCheckpointer) {
	t.Helper()
	g, err := engine.Load([]byte(releaseGateDef), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if err := engine.Validate(g); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	reg := engine.NewRegistry().Register(engine.KindFunction, NewRunner(Builtins()))
	cp := engine.NewMemoryCheckpointer()
	return &engine.Executor{Graph: g, Runner: reg, Checkpointer: cp}, cp
}

// seed writes the starting checkpoint a real tool node would have produced,
// then hands the thread to the executor as if resuming a run already in
// progress. This is how external input reaches a graph of nothing but
// function nodes, which by design can only read state, never fetch it.
func seed(ctx context.Context, t *testing.T, cp *engine.MemoryCheckpointer, threadID string, channels []engine.Channel, values engine.Writes) {
	t.Helper()
	state := engine.NewState(channels)
	if err := state.Merge(channels, map[string]engine.Writes{"seed": values}); err != nil {
		t.Fatalf("seeding state: %v", err)
	}
	if _, err := cp.Save(ctx, &engine.Checkpoint{
		ThreadID: threadID,
		Status:   engine.StatusRunning,
		State:    state,
		Next:     []string{"verify"},
		Attempts: map[string]int{},
	}); err != nil {
		t.Fatalf("saving seed checkpoint: %v", err)
	}
}

func TestReleaseGateRunsEndToEnd(t *testing.T) {
	ctx := context.Background()

	t.Run("clean release reaches ready with an empty brief", func(t *testing.T) {
		e, cp := newReleaseGateExecutor(t)
		seed(ctx, t, cp, "clean", e.Graph.Channels, engine.Writes{
			"artifacts": []any{
				map[string]any{"name": "agentworker-linux-amd64.tar.gz", "signed": true},
				map[string]any{"name": "agentworker-darwin-arm64.tar.gz", "signed": true},
			},
			"changelog": "## v1.2.0\n- Fixed the retry ceiling\n\n## v1.1.0\n- Initial release",
			"version":   "v1.2.0",
			"required":  2,
		})

		final, err := e.Run(ctx, "clean")
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if final.Status != engine.StatusSucceeded {
			t.Fatalf("status = %v, want succeeded", final.Status)
		}
		if passed, _ := final.State.Get("checks_passed"); passed != 2 {
			t.Errorf("checks_passed = %v, want 2", passed)
		}
		if brief, _ := final.State.Get("brief"); brief != "" {
			t.Errorf("brief = %q, want empty (no failures)", brief)
		}
	})

	t.Run("unsigned artifact blocks the gate and the brief names it", func(t *testing.T) {
		e, cp := newReleaseGateExecutor(t)
		seed(ctx, t, cp, "unsigned", e.Graph.Channels, engine.Writes{
			"artifacts": []any{
				map[string]any{"name": "agentworker-linux-amd64.tar.gz", "signed": true},
				map[string]any{"name": "agentworker-darwin-arm64.tar.gz", "signed": false},
			},
			"changelog": "## v1.2.0\n- Fixed the retry ceiling",
			"version":   "v1.2.0",
			"required":  2,
		})

		final, err := e.Run(ctx, "unsigned")
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if final.Status != engine.StatusSucceeded {
			t.Fatalf("status = %v, want succeeded", final.Status)
		}
		// verify_signatures failed, so checks_passed only ever picks up
		// changelog_has_entry's contribution: 1, short of required: 2.
		if passed, _ := final.State.Get("checks_passed"); passed != 1 {
			t.Errorf("checks_passed = %v, want 1", passed)
		}
		wantBrief := "agentworker-darwin-arm64.tar.gz is unsigned"
		if brief, _ := final.State.Get("brief"); brief != wantBrief {
			t.Errorf("brief = %q, want %q", brief, wantBrief)
		}
	})
}

// A number channel holding something no int can represent is what a
// checkpoint round-trip can hand a gate, since JSON carries 1e300 back
// intact and nothing between here and there checks it against the channel's
// declared type. Clamping it to the largest int would open the gate on a
// count nobody wrote, so the gate has to fail and leave by its error route.
const garbageCountDef = `
version: v1
name: garbage-count
entry: gate

state:
  checks_passed: { type: number, reducer: add }
  required:      integer
  failures:      { type: array, reducer: append }
  brief:         string
  digest:        string

nodes:
  gate:
    kind: function
    fn: all_checks_passed
    args:
      passed: checks_passed
      required: required
    routes: [ready, blocked]

  released:
    kind: function
    fn: assemble_brief
    args:
      parts: failures

  halted:
    kind: function
    fn: record_empty_window

edges:
  gate:
    ready: released
    blocked: released
    error: halted
`

func TestGarbageCountTakesTheErrorRouteRatherThanOpeningTheGate(t *testing.T) {
	ctx := context.Background()

	g, err := engine.Load([]byte(garbageCountDef), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if err := engine.Validate(g); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	cp := engine.NewMemoryCheckpointer()
	e := &engine.Executor{
		Graph:        g,
		Runner:       engine.NewRegistry().Register(engine.KindFunction, NewRunner(Builtins())),
		Checkpointer: cp,
	}

	state := engine.NewState(g.Channels)
	if err := state.Merge(g.Channels, map[string]engine.Writes{
		"seed": {"checks_passed": 1e300, "required": 3},
	}); err != nil {
		t.Fatalf("seeding state: %v", err)
	}
	if _, err := cp.Save(ctx, &engine.Checkpoint{
		ThreadID: "garbage",
		Status:   engine.StatusRunning,
		State:    state,
		Next:     []string{"gate"},
		Attempts: map[string]int{},
	}); err != nil {
		t.Fatalf("saving seed checkpoint: %v", err)
	}

	final, err := e.Run(ctx, "garbage")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if digest, _ := final.State.Get("digest"); digest == "" {
		t.Errorf("the run did not reach the error route: digest is empty, state = %#v", final.State)
	}
}
