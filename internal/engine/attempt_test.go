package engine

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
)

// seen is what one Runner call found on its context.
type seen struct {
	thread  string
	node    string
	attempt int
	entry   int
	step    int
}

func (s seen) String() string {
	return fmt.Sprintf("%s/%s#%d(entry %d, step %d)", s.thread, s.node, s.attempt, s.entry, s.step)
}

// seenOn reads everything an attempt's context carries, failing when any
// of it is missing.
func seenOn(ctx context.Context, id string) (seen, error) {
	thread, _ := ThreadID(ctx)
	node, okNode := NodeID(ctx)
	attempt, okAttempt := Attempt(ctx)
	entry, okEntry := Entry(ctx)
	step, okStep := Step(ctx)
	if !okNode || !okAttempt || !okEntry || !okStep {
		return seen{}, fmt.Errorf("node %q ran with node %v, attempt %v, entry %v, step %v set", id, okNode, okAttempt, okEntry, okStep)
	}
	return seen{thread, node, attempt, entry, step}, nil
}

// recordingRunner fails each node's first fail[node] calls and records
// what every call found on its context.
type recordingRunner struct {
	fail  map[string]int
	calls map[string]int
	seen  []seen
}

func (r *recordingRunner) Run(ctx context.Context, n *Node, _ *State) (Result, error) {
	s, err := seenOn(ctx, n.ID)
	if err != nil {
		return Result{}, err
	}
	r.seen = append(r.seen, s)
	r.calls[n.ID]++
	if r.calls[n.ID] <= r.fail[n.ID] {
		return Result{}, fmt.Errorf("%s failure %d", n.ID, r.calls[n.ID])
	}
	return Result{Route: "next"}, nil
}

// Each attempt is handed its own node and its own number, counted from 1,
// and the number goes on rising when an error route brings the run back
// to the node, since the budget it counts is the run's and not the
// entry's. A node that never failed sees 1. The entry is the step the node
// was entered at, shared by the retries inside it and new on the error
// route's re-entry. The thread was not seeded with Start, so its first
// step writes seq 0.
func TestExecuteHandsEachAttemptItsNodeAndNumber(t *testing.T) {
	const def = `
version: v1
name: attempts
entry: work
nodes:
  work:
    kind: tool
    tool: web_fetch
    routes: [next]
    retry: { per_entry: 2, max_entries: 2 }
  after: { kind: function, fn: notify }
edges:
  work:
    next: after
    error: work
`
	r := &recordingRunner{fail: map[string]int{"work": 3}, calls: map[string]int{}}
	e, _ := newExec(t, def, r)
	if _, err := e.Run(context.Background(), "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	want := []seen{
		{"t1", "work", 1, 0, 0},
		{"t1", "work", 2, 0, 0},
		{"t1", "work", 3, 1, 1},
		{"t1", "work", 4, 1, 1},
		{"t1", "after", 1, 2, 2},
	}
	if !reflect.DeepEqual(r.seen, want) {
		t.Errorf("attempts saw %v, want %v", r.seen, want)
	}
}

// A thread seeded with Start has its seed at seq 0, so its first step
// writes seq 1, and that is the entry node's entry and step.
func TestExecuteStepIsTheSeqTheStepWrites(t *testing.T) {
	r := &recordingRunner{calls: map[string]int{}}
	e, cp := newExec(t, linearGraph, r)
	if _, err := e.Start(context.Background(), "t1", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if _, err := e.Run(context.Background(), "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	all, err := cp.List(context.Background(), "t1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	for _, s := range r.seen {
		if s.entry != s.step {
			t.Errorf("%v: a node entered and run in one step has entry == step", s)
		}
		if s.step >= len(all) || all[s.step].Node != s.node {
			t.Errorf("%v: checkpoint %d was not written by this node's step", s, s.step)
		}
	}
	if len(r.seen) != 3 || r.seen[0].step != 1 {
		t.Errorf("seen %v, want three nodes starting at step 1", r.seen)
	}
}

// loopRunner continues its node with More for its first rounds runs, the
// way an agent loop does, and records what each run's context carried.
type loopRunner struct {
	rounds int
	runs   int
	seen   []seen
}

func (r *loopRunner) Run(ctx context.Context, n *Node, _ *State) (Result, error) {
	s, err := seenOn(ctx, n.ID)
	if err != nil {
		return Result{}, err
	}
	r.seen = append(r.seen, s)
	if n.ID != "loop" {
		return Result{}, nil
	}
	r.runs++
	if r.runs < r.rounds {
		return Result{More: true}, nil
	}
	return Result{Route: "next"}, nil
}

// An agent loop that continues across super-steps with More stays in the
// entry it began, each continuation in a step of its own. The node after
// it is entered fresh.
func TestExecuteAgentLoopKeepsItsEntryAcrossSteps(t *testing.T) {
	const def = `
version: v1
name: loop
entry: loop
nodes:
  loop: { kind: tool, tool: web_fetch, routes: [next] }
  after: { kind: function, fn: notify }
edges:
  loop:
    next: after
`
	r := &loopRunner{rounds: 3}
	e, _ := newExec(t, def, r)
	if _, err := e.Run(context.Background(), "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	want := []seen{
		{"t1", "loop", 1, 0, 0},
		{"t1", "loop", 1, 0, 1},
		{"t1", "loop", 1, 0, 2},
		{"t1", "after", 1, 3, 3},
	}
	if !reflect.DeepEqual(r.seen, want) {
		t.Errorf("loop saw %v, want %v", r.seen, want)
	}
}

// Outside a node attempt none is set, so a Runner or a dispatcher can tell
// "no node" from a node named "", and LocateSpan leaves a span unplaced.
func TestNodeIDAndAttemptAreUnsetOutsideAnAttempt(t *testing.T) {
	ctx := WithThreadID(context.Background(), "t1")
	if id, ok := NodeID(ctx); ok {
		t.Errorf("NodeID = %q, true on a context no attempt built", id)
	}
	if n, ok := Attempt(ctx); ok {
		t.Errorf("Attempt = %d, true on a context no attempt built", n)
	}
	if n, ok := Entry(ctx); ok {
		t.Errorf("Entry = %d, true on a context no attempt built", n)
	}
	if n, ok := Step(ctx); ok {
		t.Errorf("Step = %d, true on a context no attempt built", n)
	}
	span := observability.Span{SessionID: "t1", Tool: "x", Verdict: permissions.VerdictDeny}
	if got := LocateSpan(ctx, span); got != span {
		t.Errorf("LocateSpan outside an attempt = %+v, want the span unchanged", got)
	}
}

// Inside an attempt LocateSpan stamps all four, and the span it returns is
// one Validate accepts.
func TestLocateSpanStampsEveryField(t *testing.T) {
	ctx := withAttempt(withEntry(WithThreadID(context.Background(), "t1"), 3, 5), "work", 2)
	got := LocateSpan(ctx, observability.Span{SessionID: "t1", Tool: "x", Verdict: permissions.VerdictDeny})
	if got.Node != "work" || got.Attempt != 2 || got.Entry != 3 || got.Step != 5 {
		t.Errorf("LocateSpan = node %q attempt %d entry %d step %d, want work, 2, 3, 5", got.Node, got.Attempt, got.Entry, got.Step)
	}
	if err := got.Validate(); err != nil {
		t.Errorf("located span does not validate: %v", err)
	}
}
