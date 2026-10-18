package engine

import (
	"context"
	"fmt"
	"reflect"
	"testing"
)

// seen is what one Runner call found on its context.
type seen struct {
	thread  string
	node    string
	attempt int
}

func (s seen) String() string { return fmt.Sprintf("%s/%s#%d", s.thread, s.node, s.attempt) }

// recordingRunner fails each node's first fail[node] calls and records
// what every call found on its context.
type recordingRunner struct {
	fail  map[string]int
	calls map[string]int
	seen  []seen
}

func (r *recordingRunner) Run(ctx context.Context, n *Node, _ *State) (Result, error) {
	thread, _ := ThreadID(ctx)
	node, okNode := NodeID(ctx)
	attempt, okAttempt := Attempt(ctx)
	if !okNode || !okAttempt {
		return Result{}, fmt.Errorf("node %q ran with node set %v and attempt set %v", n.ID, okNode, okAttempt)
	}
	r.seen = append(r.seen, seen{thread, node, attempt})
	r.calls[n.ID]++
	if r.calls[n.ID] <= r.fail[n.ID] {
		return Result{}, fmt.Errorf("%s failure %d", n.ID, r.calls[n.ID])
	}
	return Result{Route: "next"}, nil
}

// Each attempt is handed its own node and its own number, counted from 1,
// and the number goes on rising when an error route brings the run back
// to the node, since the budget it counts is the run's and not the
// entry's. A node that never failed sees 1.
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
		{"t1", "work", 1},
		{"t1", "work", 2},
		{"t1", "work", 3},
		{"t1", "work", 4},
		{"t1", "after", 1},
	}
	if !reflect.DeepEqual(r.seen, want) {
		t.Errorf("attempts saw %v, want %v", r.seen, want)
	}
}

// Outside a node attempt neither is set, so a Runner or a dispatcher can
// tell "no node" from a node named "".
func TestNodeIDAndAttemptAreUnsetOutsideAnAttempt(t *testing.T) {
	ctx := WithThreadID(context.Background(), "t1")
	if id, ok := NodeID(ctx); ok {
		t.Errorf("NodeID = %q, true on a context no attempt built", id)
	}
	if n, ok := Attempt(ctx); ok {
		t.Errorf("Attempt = %d, true on a context no attempt built", n)
	}
}
