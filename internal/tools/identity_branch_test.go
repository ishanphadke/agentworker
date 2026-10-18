package tools

import (
	"context"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/observability"
)

// placedSanely fails the test on a span placed with an entry later than
// its step, which Validate would have refused on the way in.
func placedSanely(t *testing.T, spans []observability.Span) {
	t.Helper()
	if len(spans) == 0 {
		t.Fatal("no spans recorded")
	}
	for _, s := range spans {
		if s.Node != "" && s.Entry > s.Step {
			t.Errorf("span %s seq %d has entry %d after step %d", s.SessionID, s.Seq, s.Entry, s.Step)
		}
	}
}

// A fork of a parked checkpoint resumes in the fork, whose checkpoints
// are numbered afresh. The source thread parked x at seq 3, so a carried
// entry of 3 would be later than the fork's resume step, 2, every span x
// recorded would be refused, and the approved call would run untraced.
// The fork drops the entry, so the resumed call starts a new one.
func TestForkOfAParkResumesWithAFreshEntry(t *testing.T) {
	const def = `
version: v1
name: fork_park
entry: a
nodes:
  a: { kind: function, fn: notify, routes: [next] }
  b: { kind: function, fn: notify, routes: [next] }
  c: { kind: function, fn: notify, routes: [next] }
  x:
    kind: tool
    tool: note
    routes: [done]
  z: { kind: function, fn: notify }
edges:
  a:
    next: b
  b:
    next: c
  c:
    next: x
  x:
    done: z
`
	r := newIdentityRig(t, def, func(node string, run int) move {
		switch node {
		case "x":
			return move{calls: []string{"ask-x"}}
		case "z":
			return move{}
		}
		return move{route: "next"}
	})
	r.agent.resumed["x"] = move{route: "done"}
	ctx := context.Background()
	parked, err := r.e.Run(ctx, "t1")
	if err != nil || parked.Status != engine.StatusAwaitingApproval || parked.Seq != 3 {
		t.Fatalf("Run = %+v, %v, want a park at seq 3", parked, err)
	}
	head, err := r.e.Fork(ctx, "t1", parked.Seq, "t2")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if len(head.Entries) != 0 {
		t.Errorf("fork head carries entries %v, want none", head.Entries)
	}
	if _, err := r.e.Approve(ctx, "t2", head.Seq, RouteApprove, nil); err != nil {
		t.Fatalf("Approve in the fork: %v", err)
	}
	final, err := r.e.Run(ctx, "t2")
	if err != nil || final.Status != engine.StatusSucceeded {
		t.Fatalf("Run in the fork = %+v, %v, want success", final, err)
	}
	spans := r.spansOf(t, "t2")
	placedSanely(t, spans)
	if got := entryOf(t, spans, "ask-x"); got.Outcome != observability.OutcomeRan || got.Attempt != 1 {
		t.Errorf("approved call in the fork recorded outcome %q attempt %d, want ran, 1", got.Outcome, got.Attempt)
	}
}

// A fork of a checkpoint written partway through an agent loop carries on
// the loop in the fork, where the source's entry, 2, would be later than
// the fork's first step, 1.
func TestForkOfAMidLoopCheckpointStartsANewEntry(t *testing.T) {
	const def = `
version: v1
name: fork_loop
entry: a
nodes:
  a: { kind: function, fn: notify, routes: [next] }
  b: { kind: function, fn: notify, routes: [next] }
  x:
    kind: tool
    tool: note
    routes: [done]
  z: { kind: function, fn: notify }
edges:
  a:
    next: b
  b:
    next: x
  x:
    done: z
`
	r := newIdentityRig(t, def, func(node string, run int) move {
		switch {
		case node == "x" && run < 2:
			return move{calls: []string{"round"}, more: true}
		case node == "x":
			return move{calls: []string{"last"}, route: "done"}
		case node == "z":
			return move{}
		}
		return move{route: "next"}
	})
	ctx := context.Background()
	if _, err := r.e.Run(ctx, "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	all, err := r.e.Checkpointer.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if all[3].Entries["x"] != 2 {
		t.Fatalf("seq 3 entries %v, want x's loop entry 2 carried: the case under test", all[3].Entries)
	}
	if _, err := r.e.Fork(ctx, "t1", 3, "t2"); err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if final, err := r.e.Run(ctx, "t2"); err != nil || final.Status != engine.StatusSucceeded {
		t.Fatalf("Run in the fork = %+v, %v, want success", final, err)
	}
	placedSanely(t, r.spansOf(t, "t2"))
}

// A rewind onto a checkpoint written partway through an agent loop used
// to carry the loop's entry into the rewound run, whose budget is also the
// one from before the rewind, so its failed attempt took the same node,
// entry and attempt as the failure it replaced. The rewind drops the
// entry, and the two failures are told apart.
func TestRewindOntoAMidLoopCheckpointStartsANewEntry(t *testing.T) {
	const def = `
version: v1
name: rewind_loop
entry: a
nodes:
  a: { kind: function, fn: notify, routes: [next] }
  x:
    kind: tool
    tool: note
edges:
  a:
    next: x
`
	r := newIdentityRig(t, def, func(node string, run int) move {
		switch {
		case node != "x":
			return move{route: "next"}
		case run == 0:
			return move{calls: []string{"round1"}, more: true}
		case run == 1:
			return move{calls: []string{"history1-fail"}, fail: true}
		default:
			return move{calls: []string{"history2-fail"}, fail: true}
		}
	})
	ctx := context.Background()
	if _, err := r.e.Run(ctx, "t1"); err == nil {
		t.Fatal("x failed with no retry and no error route, so the run should have failed")
	}
	if _, err := r.e.Rewind(ctx, "t1", 1); err != nil {
		t.Fatalf("Rewind onto the mid-loop checkpoint: %v", err)
	}
	if _, err := r.e.Run(ctx, "t1"); err == nil {
		t.Fatal("x failed again, so the rewound run should have failed")
	}
	spans := r.spans(t)
	first, second := entryOf(t, spans, "history1-fail"), entryOf(t, spans, "history2-fail")
	if first.Attempt != 1 || second.Attempt != 1 {
		t.Fatalf("attempts %d and %d, want both 1: the case under test", first.Attempt, second.Attempt)
	}
	if first.Entry == second.Entry {
		t.Errorf("both failures in entry %d, want the rewound run in a new one", first.Entry)
	}
	wantLabels(t, "first history's failed attempt", labels(spans, byAttempt("x", first.Entry, 1)), "history1-fail", "round1")
	wantLabels(t, "second history's failed attempt", labels(spans, byAttempt("x", second.Entry, 1)), "history2-fail")
}

// countingRig runs one tool node over a forged checkpoint whose entry is
// later than any step, a context no executor path should build, so the
// tests below can show the handler is refused before it runs.
func countingRig(t *testing.T, allow, ask []string) (*engine.Executor, *int) {
	t.Helper()
	ran := 0
	count := Tool{
		Name:    "count",
		Surface: func(map[string]any) string { return "count" },
		Handler: func(context.Context, map[string]any) (engine.Writes, error) { ran++; return nil, nil },
	}
	rec, err := observability.OpenSQLiteRecorder(":memory:")
	if err != nil {
		t.Fatalf("OpenSQLiteRecorder: %v", err)
	}
	t.Cleanup(func() { rec.Close() })
	reg := NewRegistry()
	mustRegister(t, reg, count)
	tr, err := NewToolRunner(reg, mustRuleSet(t, nil, ask, allow), rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}
	g, err := engine.Load([]byte(`
version: v1
name: counting
entry: x
nodes:
  x: { kind: tool, tool: count }
`), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return &engine.Executor{Graph: g, Runner: tr, Checkpointer: engine.NewMemoryCheckpointer()}, &ran
}

func TestDispatchRefusesBeforeRunningWhenItsSpanCouldNotRecord(t *testing.T) {
	e, ran := countingRig(t, []string{"count"}, nil)
	ctx := context.Background()
	if _, err := e.Checkpointer.Save(ctx, &engine.Checkpoint{
		ThreadID: "t1", Status: engine.StatusRunning, State: engine.NewState(nil),
		Next: []string{"x"}, Entries: map[string]int{"x": 99},
	}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	_, err := e.Run(ctx, "t1")
	if err == nil || !strings.Contains(err.Error(), "could not record") {
		t.Errorf("Run error = %v, want the call refused for its span", err)
	}
	if *ran != 0 {
		t.Errorf("the handler ran %d times, want none: its span could never have been recorded", *ran)
	}
}

func TestFinishRefusesBeforeRunningWhenItsSpanCouldNotRecord(t *testing.T) {
	e, ran := countingRig(t, nil, []string{"count"})
	ctx := context.Background()
	parked, err := engine.ParkFor(Ask{Tool: "count", Surface: "count", Rule: "count"}, "count")
	if err != nil {
		t.Fatalf("ParkFor: %v", err)
	}
	if _, err := e.Checkpointer.Save(ctx, &engine.Checkpoint{
		ThreadID: "t1", Status: engine.StatusAwaitingApproval, Node: "x", State: engine.NewState(nil),
		Next: []string{"x"}, Entries: map[string]int{"x": 99},
		ParkPayload: parked.ParkPayload, ParkSurface: parked.ParkSurface,
	}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if _, err := e.Approve(ctx, "t1", 0, RouteApprove, nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	_, err = e.Run(ctx, "t1")
	if err == nil || !strings.Contains(err.Error(), "could not record") {
		t.Errorf("Run error = %v, want the approved call refused for its span", err)
	}
	if *ran != 0 {
		t.Errorf("the approved handler ran %d times, want none: its span could never have been recorded", *ran)
	}
}
