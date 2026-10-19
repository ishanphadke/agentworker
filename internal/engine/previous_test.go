package engine

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
)

// prior is what one Runner call found PreviousAttempt reporting, with the
// error reduced to its text so a want list can be written out.
type prior struct {
	node    string
	attempt int
	ok      bool
	prev    int
	entry   int
	err     string
}

func (p prior) String() string {
	if !p.ok {
		return fmt.Sprintf("%s#%d(no previous)", p.node, p.attempt)
	}
	return fmt.Sprintf("%s#%d(after #%d of entry %d, err %q)", p.node, p.attempt, p.prev, p.entry, p.err)
}

// priorRunner fails each node's first fail[node] calls, routes each node
// by the script in routes, and records what PreviousAttempt reported on
// every call.
type priorRunner struct {
	fail   map[string]int
	routes map[string][]string
	calls  map[string]int
	seen   []prior
}

func (r *priorRunner) Run(ctx context.Context, n *Node, _ *State) (Result, error) {
	attempt, _ := Attempt(ctx)
	p := prior{node: n.ID, attempt: attempt}
	if prev, ok := PreviousAttempt(ctx); ok {
		p.ok, p.prev, p.entry, p.err = true, prev.Attempt, prev.Entry, prev.Error
	}
	r.seen = append(r.seen, p)
	r.calls[n.ID]++
	if r.calls[n.ID] <= r.fail[n.ID] {
		return Result{}, fmt.Errorf("%s failure %d", n.ID, r.calls[n.ID])
	}
	var route string
	if script := r.routes[n.ID]; len(script) > 0 {
		route, r.routes[n.ID] = script[0], script[1:]
	}
	return Result{Route: route}, nil
}

func newPriorRunner(fail map[string]int, routes map[string][]string) *priorRunner {
	if routes == nil {
		routes = map[string][]string{}
	}
	return &priorRunner{fail: fail, routes: routes, calls: map[string]int{}}
}

// A retry inside an entry and a retry in a later entry, through the error
// route, are both told which failed attempt they follow, in which entry,
// and its error. A first attempt, and a node that never failed, are told
// nothing.
func TestPreviousAttemptInsideAndAcrossEntries(t *testing.T) {
	const def = `
version: v1
name: previous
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
	r := newPriorRunner(map[string]int{"work": 3}, map[string][]string{"work": {"next"}})
	e, _ := newExec(t, def, r)
	if _, err := e.Start(context.Background(), "t1", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if _, err := e.Run(context.Background(), "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	want := []prior{
		{node: "work", attempt: 1},
		{node: "work", attempt: 2, ok: true, prev: 1, entry: 1, err: "work failure 1"},
		{node: "work", attempt: 3, ok: true, prev: 2, entry: 1, err: "work failure 2"},
		{node: "work", attempt: 4, ok: true, prev: 3, entry: 2, err: "work failure 3"},
		{node: "after", attempt: 1},
	}
	if !reflect.DeepEqual(r.seen, want) {
		t.Errorf("attempts saw\n  %v\nwant\n  %v", r.seen, want)
	}
}

// The failure is found from the checkpoints, so a process that never saw
// it finds it too: the run parks on a human node between the failure and
// the re-entry, and a fresh Executor over the same store resumes it.
func TestPreviousAttemptSurvivesANewExecutor(t *testing.T) {
	const def = `
version: v1
name: previous-restart
entry: work
nodes:
  work:
    kind: tool
    tool: web_fetch
    routes: [next]
    retry: { max_entries: 2 }
  review:
    kind: human
    prompt: Look at what failed.
    routes: [again]
  after: { kind: function, fn: notify }
edges:
  work:
    next: after
    error: review
  review:
    again: work
`
	ctx := context.Background()
	first := newPriorRunner(map[string]int{"work": 1}, nil)
	e, cp := newExec(t, def, first)
	if _, err := e.Start(ctx, "t1", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	parked, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != StatusAwaitingApproval {
		t.Fatalf("run stopped at %v, want it parked on review", parked.Status)
	}

	second := newPriorRunner(nil, map[string][]string{"work": {"next"}})
	fresh := &Executor{Graph: mustGraph(t, def), Runner: second, Checkpointer: cp}
	if _, err := fresh.Approve(ctx, "t1", parked.Seq, "again", nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if _, err := fresh.Run(ctx, "t1"); err != nil {
		t.Fatalf("Run after approve: %v", err)
	}
	want := []prior{
		{node: "work", attempt: 2, ok: true, prev: 1, entry: 1, err: "work failure 1"},
		{node: "after", attempt: 1},
	}
	if !reflect.DeepEqual(second.seen, want) {
		t.Errorf("after a new executor, attempts saw\n  %v\nwant\n  %v", second.seen, want)
	}
}

// A node that ran and succeeded after its failure is not retrying it the
// next time a cycle brings the run back: the attempt before that one
// succeeded, and telling it otherwise would describe a failure it does not
// follow.
func TestPreviousAttemptForgetsAFailureANodeHasSinceSucceededAfter(t *testing.T) {
	const def = `
version: v1
name: previous-cycle
entry: work
nodes:
  work:
    kind: tool
    tool: web_fetch
    routes: [next]
    retry: { max_entries: 2 }
  check:
    kind: function
    fn: notify
    routes: [again, done]
  end: { kind: function, fn: notify }
edges:
  work:
    next: check
    error: work
  check:
    again: work
    done: end
`
	r := newPriorRunner(map[string]int{"work": 1}, map[string][]string{
		"work":  {"next", "next"},
		"check": {"again", "done"},
	})
	e, _ := newExec(t, def, r)
	if _, err := e.Start(context.Background(), "t1", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if _, err := e.Run(context.Background(), "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	want := []prior{
		{node: "work", attempt: 1},
		{node: "work", attempt: 2, ok: true, prev: 1, entry: 1, err: "work failure 1"},
		{node: "check", attempt: 1},
		{node: "work", attempt: 2},
		{node: "check", attempt: 1},
		{node: "end", attempt: 1},
	}
	if !reflect.DeepEqual(r.seen, want) {
		t.Errorf("attempts saw\n  %v\nwant\n  %v", r.seen, want)
	}
}

// A failure the same entry recovered from is not what the node's next
// entry follows: a later try in that entry succeeded.
func TestPreviousAttemptForgetsAFailureItsEntryRecoveredFrom(t *testing.T) {
	const def = `
version: v1
name: previous-recovered
entry: work
nodes:
  work:
    kind: tool
    tool: web_fetch
    routes: [next]
    retry: { per_entry: 2, max_entries: 2 }
  check:
    kind: function
    fn: notify
    routes: [again, done]
  end: { kind: function, fn: notify }
edges:
  work:
    next: check
    error: work
  check:
    again: work
    done: end
`
	r := newPriorRunner(map[string]int{"work": 1}, map[string][]string{
		"work":  {"next", "next"},
		"check": {"again", "done"},
	})
	e, _ := newExec(t, def, r)
	if _, err := e.Start(context.Background(), "t1", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if _, err := e.Run(context.Background(), "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	want := []prior{
		{node: "work", attempt: 1},
		{node: "work", attempt: 2, ok: true, prev: 1, entry: 1, err: "work failure 1"},
		{node: "check", attempt: 1},
		{node: "work", attempt: 2},
		{node: "check", attempt: 1},
		{node: "end", attempt: 1},
	}
	if !reflect.DeepEqual(r.seen, want) {
		t.Errorf("attempts saw\n  %v\nwant\n  %v", r.seen, want)
	}
}

// The record travels on the checkpoints, so nothing earlier in the
// history needs to survive for a retry to be told what failed: here the
// checkpoint the failing step ran from has been pruned.
func TestPreviousAttemptSurvivesAPrunedHistory(t *testing.T) {
	const def = `
version: v1
name: previous-pruned
entry: work
nodes:
  work:
    kind: tool
    tool: web_fetch
    routes: [next]
    retry: { max_entries: 2 }
  review:
    kind: human
    prompt: Look at what failed.
    routes: [again]
  after: { kind: function, fn: notify }
edges:
  work:
    next: after
    error: review
  review:
    again: work
`
	ctx := context.Background()
	r := newPriorRunner(map[string]int{"work": 1}, map[string][]string{"work": {"next"}})
	e, cp := newExec(t, def, r)
	if _, err := e.Start(ctx, "t1", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	parked, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	all, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	var keep []int
	for _, c := range all[1:] {
		keep = append(keep, c.Seq)
	}
	if _, err := cp.Prune(ctx, "t1", keep); err != nil {
		t.Fatalf("Prune: %v", err)
	}
	if _, err := e.Approve(ctx, "t1", parked.Seq, "again", nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if _, err := e.Run(ctx, "t1"); err != nil {
		t.Fatalf("Run after approve: %v", err)
	}
	want := prior{node: "work", attempt: 2, ok: true, prev: 1, entry: 1, err: "work failure 1"}
	if got := r.seen[1]; got != want {
		t.Errorf("work's retry over a pruned history saw %v, want %v", got, want)
	}
}

// priorScript answers each call to a node from a script of results, in
// order, and records what PreviousAttempt reported on every call.
type priorScript struct {
	script map[string][]Result
	seen   []prior
}

func (r *priorScript) Run(ctx context.Context, n *Node, _ *State) (Result, error) {
	attempt, _ := Attempt(ctx)
	p := prior{node: n.ID, attempt: attempt}
	if prev, ok := PreviousAttempt(ctx); ok {
		p.ok, p.prev, p.entry, p.err = true, prev.Attempt, prev.Entry, prev.Error
	}
	r.seen = append(r.seen, p)
	next := r.script[n.ID][0]
	r.script[n.ID] = r.script[n.ID][1:]
	if next.Route == "fail" {
		return Result{}, errors.New("failed while continuing")
	}
	return next, nil
}

// An attempt that continues across steps with More and then fails was in
// the entry it began, not the step it failed in, and the retry is told
// that entry, since that is what its spans carry.
func TestPreviousAttemptNamesTheEntryAContinuingAttemptBegan(t *testing.T) {
	const def = `
version: v1
name: previous-continuing
entry: work
nodes:
  work:
    kind: tool
    tool: web_fetch
    retry: { max_entries: 2 }
edges:
  work:
    error: work
`
	r := &priorScript{script: map[string][]Result{
		"work": {{More: true}, {Route: "fail"}, {}},
	}}
	e, _ := newExec(t, def, r)
	if _, err := e.Start(context.Background(), "t1", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if _, err := e.Run(context.Background(), "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	want := []prior{
		{node: "work", attempt: 1},
		{node: "work", attempt: 1},
		{node: "work", attempt: 2, ok: true, prev: 1, entry: 1, err: "failed while continuing"},
	}
	if !reflect.DeepEqual(r.seen, want) {
		t.Errorf("attempts saw\n  %v\nwant\n  %v", r.seen, want)
	}
}
