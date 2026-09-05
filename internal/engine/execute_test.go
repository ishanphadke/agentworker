package engine

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// scripted is one queued outcome for a node.
type scripted struct {
	res Result
	err error
}

// scriptRunner returns queued outcomes per node, so a test can make a node
// fail twice and then succeed. A node with no script succeeds silently, and
// a node that runs past its script repeats its last outcome, which is how
// an always-failing node is expressed.
type scriptRunner struct {
	mu     sync.Mutex
	script map[string][]scripted
	calls  map[string]int
}

func newRunner() *scriptRunner {
	return &scriptRunner{script: map[string][]scripted{}, calls: map[string]int{}}
}

func (r *scriptRunner) on(id string, outcomes ...scripted) *scriptRunner {
	r.script[id] = outcomes
	return r
}

func (r *scriptRunner) Run(ctx context.Context, n *Node, s *State) (Result, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	i := r.calls[n.ID]
	r.calls[n.ID]++

	seq, ok := r.script[n.ID]
	if !ok || len(seq) == 0 {
		return Result{}, nil
	}
	if i >= len(seq) {
		i = len(seq) - 1
	}
	return seq[i].res, seq[i].err
}

func (r *scriptRunner) count(id string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls[id]
}

// parkRunner is a stub that parks on one call and finishes on the answer
// that follows, which is the shape Result.Park exists for. Run and Resume
// are separate functions here for the same reason they are separate methods
// on the interface: a test that wants one is not silently given the other.
type parkRunner struct {
	run    func(ctx context.Context, n *Node, s *State) (Result, error)
	resume func(ctx context.Context, n *Node, s *State, a Answer) (Result, error)
}

func (p parkRunner) Run(ctx context.Context, n *Node, s *State) (Result, error) {
	return p.run(ctx, n, s)
}

func (p parkRunner) Resume(ctx context.Context, n *Node, s *State, a Answer) (Result, error) {
	return p.resume(ctx, n, s, a)
}

func mustGraph(t *testing.T, def string) *Graph {
	t.Helper()
	g, err := Load([]byte(def), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return g
}

func newExec(t *testing.T, def string, r Runner) (*Executor, *MemoryCheckpointer) {
	t.Helper()
	cp := NewMemoryCheckpointer()
	return &Executor{Graph: mustGraph(t, def), Runner: r, Checkpointer: cp}, cp
}

const linearGraph = `
version: v1
name: linear
entry: a
state:
  log: { type: array, reducer: append }
nodes:
  a: { kind: function, fn: step, routes: [next] }
  b: { kind: function, fn: step, routes: [next] }
  c: { kind: function, fn: step }
edges:
  a:
    next: b
  b:
    next: c
`

func TestExecuteRunsToCompletion(t *testing.T) {
	r := newRunner().
		on("a", scripted{res: Result{Route: "next", Writes: Writes{"log": "a"}}}).
		on("b", scripted{res: Result{Route: "next", Writes: Writes{"log": "b"}}}).
		on("c", scripted{res: Result{Writes: Writes{"log": "c"}}})

	e, cp := newExec(t, linearGraph, r)
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != StatusSucceeded {
		t.Errorf("status = %v, want succeeded", final.Status)
	}

	log, _ := final.State.Get("log")
	items, _ := log.([]any)
	if len(items) != 3 || items[0] != "a" || items[2] != "c" {
		t.Errorf("log = %v, want the three nodes in order", items)
	}

	saved, _ := cp.List(context.Background(), "t1")
	if len(saved) < 3 {
		t.Errorf("got %d checkpoints, want one per super-step plus the terminal one", len(saved))
	}
}

func TestExecuteFollowsRoutes(t *testing.T) {
	const def = `
version: v1
name: branch
entry: pick
state:
  taken: string
nodes:
  pick: { kind: function, fn: choose, routes: [left, right] }
  left: { kind: function, fn: l }
  right: { kind: function, fn: r }
edges:
  pick:
    left: left
    right: right
`
	r := newRunner().
		on("pick", scripted{res: Result{Route: "right"}}).
		on("right", scripted{res: Result{Writes: Writes{"taken": "right"}}})

	e, _ := newExec(t, def, r)
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if v, _ := final.State.Get("taken"); v != "right" {
		t.Errorf("taken = %v, want right", v)
	}
	if r.count("left") != 0 {
		t.Error("the untaken branch should not have run")
	}
}

// Fan-out is the voting pattern. Every forked node observes the same input
// state and their writes merge through the append reducer, so none is lost.
func TestExecuteFanOutMergesEveryWrite(t *testing.T) {
	const def = `
version: v1
name: vote
entry: start
state:
  scores: { type: array, reducer: append }
nodes:
  start: { kind: function, fn: noop, routes: [go] }
  a: { kind: model, model: fast, prompt: p }
  b: { kind: model, model: fast, prompt: p }
  c: { kind: model, model: fast, prompt: p }
edges:
  start:
    go: [a, b, c]
`
	r := newRunner().
		on("start", scripted{res: Result{Route: "go"}}).
		on("a", scripted{res: Result{Writes: Writes{"scores": 1}}}).
		on("b", scripted{res: Result{Writes: Writes{"scores": 2}}}).
		on("c", scripted{res: Result{Writes: Writes{"scores": 3}}})

	e, _ := newExec(t, def, r)
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	scores, _ := final.State.Get("scores")
	items, _ := scores.([]any)
	if len(items) != 3 {
		t.Fatalf("scores = %v, want all three samples", items)
	}
}

// Two nodes writing one replace channel in a step is the conflict the state
// layer refuses, and the executor surfaces it rather than picking a winner.
func TestExecuteSurfacesMergeConflicts(t *testing.T) {
	const def = `
version: v1
name: clash
entry: start
state:
  answer: string
nodes:
  start: { kind: function, fn: noop, routes: [go] }
  a: { kind: model, model: fast, prompt: p }
  b: { kind: model, model: fast, prompt: p }
edges:
  start:
    go: [a, b]
`
	r := newRunner().
		on("start", scripted{res: Result{Route: "go"}}).
		on("a", scripted{res: Result{Writes: Writes{"answer": "from a"}}}).
		on("b", scripted{res: Result{Writes: Writes{"answer": "from b"}}})

	e, _ := newExec(t, def, r)
	_, err := e.Run(context.Background(), "t1")
	if err == nil {
		t.Fatal("two writers on a replace channel should be an error")
	}
	if !strings.Contains(err.Error(), "replace reducer cannot combine") {
		t.Errorf("want the merge conflict, got: %v", err)
	}
}

// A crash costs only the step in flight. The process dies leaving a running
// checkpoint, and the next Run picks up from it rather than from the entry.
func TestExecuteResumesFromTheLastCheckpoint(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	g := mustGraph(t, linearGraph)

	// What a process killed after finishing node a would have left behind.
	state := NewState(g.Channels)
	if err := state.Merge(g.Channels, map[string]Writes{"a": {"log": "a"}}); err != nil {
		t.Fatalf("seeding state: %v", err)
	}
	if _, err := cp.Save(ctx, &Checkpoint{
		ThreadID: "t1",
		Status:   StatusRunning,
		Node:     "a",
		State:    state,
		Next:     []string{"b"},
		Attempts: map[string]int{},
	}); err != nil {
		t.Fatalf("seeding checkpoint: %v", err)
	}

	r := newRunner().
		on("a", scripted{res: Result{Route: "next", Writes: Writes{"log": "a"}}}).
		on("b", scripted{res: Result{Route: "next", Writes: Writes{"log": "b"}}}).
		on("c", scripted{res: Result{Writes: Writes{"log": "c"}}})

	e := &Executor{Graph: g, Runner: r, Checkpointer: cp}
	final, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if final.Status != StatusSucceeded {
		t.Errorf("status = %v, want succeeded", final.Status)
	}
	if r.count("a") != 0 {
		t.Errorf("node a ran %d times on resume, want 0: its work was already checkpointed", r.count("a"))
	}

	log, _ := final.State.Get("log")
	items, _ := log.([]any)
	if len(items) != 3 || items[0] != "a" {
		t.Errorf("log = %v, want a's checkpointed write plus b and c", items)
	}
}

// A run that failed for a reason the graph could not handle stays failed.
// Rewinding to an earlier checkpoint is the way back, not calling Run again.
func TestExecuteDoesNotRestartAFinishedRun(t *testing.T) {
	r := newRunner().on("b", scripted{err: errors.New("boom")})
	e, _ := newExec(t, linearGraph, r)

	if _, err := e.Run(context.Background(), "t1"); err == nil {
		t.Fatal("the run should have failed at b")
	}
	before := r.count("a") + r.count("b")

	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("a second Run on a failed thread should be a no-op: %v", err)
	}
	if final.Status != StatusFailed {
		t.Errorf("status = %v, want it to stay failed", final.Status)
	}
	if got := r.count("a") + r.count("b"); got != before {
		t.Errorf("nodes ran again: %d then %d", before, got)
	}
}

// A transient failure inside one entry is invisible to the graph.
func TestExecuteRetriesWithinAnEntry(t *testing.T) {
	const def = `
version: v1
name: flaky
entry: work
nodes:
  work:
    kind: tool
    tool: web_fetch
    retry: { per_entry: 3, max_entries: 1 }
`
	r := newRunner().on("work",
		scripted{err: errors.New("timeout")},
		scripted{err: errors.New("timeout")},
		scripted{res: Result{}},
	)

	e, _ := newExec(t, def, r)
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("two transient failures should be absorbed: %v", err)
	}
	if final.Status != StatusSucceeded {
		t.Errorf("status = %v, want succeeded", final.Status)
	}
	if r.count("work") != 3 {
		t.Errorf("work ran %d times, want 3", r.count("work"))
	}
}

// A retry exists to give a node another go at the state as it stood when
// the step began. A node that changed what it was handed on a failing
// attempt would otherwise hand its own leftovers down to its own retry,
// which is the one thing a retry is there to rule out.
//
// The mutation check is off because the mutation is the subject here
// rather than a bug the test is trying to catch, the same reason
// TestNodeCannotMutateWhatItsSiblingsRead turns it off.
func TestExecuteRetryStartsFromTheStateTheStepBeganWith(t *testing.T) {
	const def = `
version: v1
name: poison
entry: work
state:
  items: array
  saw: string
nodes:
  work:
    kind: tool
    tool: web_fetch
    retry: { per_entry: 3, max_entries: 1 }
`
	undetected(t)

	// Both failing attempts mutate, so an attempt handed one shared copy
	// of the state fails this whether the copy was made once for the entry
	// or once and then passed along.
	attempts := 0
	r := RunnerFunc(func(ctx context.Context, n *Node, s *State) (Result, error) {
		items, _ := s.Get("items")
		list := items.([]any)
		attempts++
		if attempts < 3 {
			list[0] = fmt.Sprintf("poisoned by attempt %d", attempts)
			return Result{}, errors.New("failed on the way out")
		}
		return Result{Writes: Writes{"saw": list[0]}}, nil
	})

	e, _ := newExec(t, def, r)
	if _, err := e.Start(context.Background(), "t1", Writes{"items": []any{"original"}}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("the third attempt succeeded, so the run should have: %v", err)
	}
	if attempts != 3 {
		t.Fatalf("work ran %d times, want the two failures and the retry that succeeded", attempts)
	}
	// The retry read the state as it stood at the start of the step, and
	// the attempt that succeeded is still the one whose writes reach the
	// checkpoint.
	if got, _ := final.State.Get("saw"); got != "original" {
		t.Errorf("the retry read items[0] = %v, want %q", got, "original")
	}
}

// Once the retries in an entry are spent the node fails, and the error
// route decides what happens next.
func TestExecuteTakesTheErrorRoute(t *testing.T) {
	const def = `
version: v1
name: recover
entry: work
state:
  handled: string
nodes:
  work:
    kind: tool
    tool: web_fetch
    retry: { per_entry: 2, max_entries: 1 }
  cleanup: { kind: function, fn: notify }
edges:
  work:
    error: cleanup
`
	r := newRunner().
		on("work", scripted{err: errors.New("down")}).
		on("cleanup", scripted{res: Result{Writes: Writes{"handled": "yes"}}})

	e, _ := newExec(t, def, r)
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("the error route should have handled it: %v", err)
	}
	if v, _ := final.State.Get("handled"); v != "yes" {
		t.Errorf("cleanup did not run, handled = %v", v)
	}
	if r.count("work") != 2 {
		t.Errorf("work ran %d times, want its 2 per-entry attempts", r.count("work"))
	}
}

// The ceiling from DESIGN.md: three retries per entry with three entries
// allowed means a node runs at most nine times, even when the error route
// leads straight back to it. A per-entry counter would reset here and spin
// forever.
func TestExecuteErrorRouteBackToSelfIsBounded(t *testing.T) {
	const def = `
version: v1
name: backoff
entry: work
nodes:
  work:
    kind: tool
    tool: web_fetch
    retry: { per_entry: 3, max_entries: 3 }
edges:
  work:
    error: work
`
	r := newRunner().on("work", scripted{err: errors.New("always down")})

	e, _ := newExec(t, def, r)
	_, err := e.Run(context.Background(), "t1")
	if err == nil {
		t.Fatal("a node that never succeeds should eventually fail the run")
	}
	if got := r.count("work"); got != 9 {
		t.Errorf("work ran %d times, want the 3x3 ceiling of 9", got)
	}
}

func TestExecuteFailsWithoutAnErrorRoute(t *testing.T) {
	r := newRunner().on("b", scripted{err: errors.New("boom")})

	e, cp := newExec(t, linearGraph, r)
	final, err := e.Run(context.Background(), "t1")
	if err == nil {
		t.Fatal("a failing node with no error route should fail the run")
	}
	if !strings.Contains(err.Error(), "no error route") {
		t.Errorf("want the missing-route explanation, got: %v", err)
	}
	if final == nil || final.Status != StatusFailed {
		t.Fatalf("want a saved failed checkpoint, got %v", final)
	}

	// The checkpoints survive, because a failure is when someone wants to
	// rewind and look.
	saved, _ := cp.List(context.Background(), "t1")
	if len(saved) == 0 {
		t.Error("a failed run should keep its checkpoints")
	}

	// Rewinding to a failure is only useful if the checkpoint says where it
	// happened. "b" failed, not the "a" that ran before it.
	if final.Node != "b" {
		t.Errorf("failed checkpoint names %q, want the node that failed", final.Node)
	}
}

// The first node failing is the case where naming the previous one has no
// answer at all, since there was none.
func TestExecuteNamesTheEntryNodeWhenItFails(t *testing.T) {
	r := newRunner().on("a", scripted{err: errors.New("boom")})

	e, _ := newExec(t, linearGraph, r)
	final, err := e.Run(context.Background(), "t1")
	if err == nil {
		t.Fatal("want the run to fail")
	}
	if final.Node != "a" {
		t.Errorf("failed checkpoint names %q, want the entry node", final.Node)
	}
}

// A failure belonging to the step rather than to one node names nothing,
// which is better than naming the last node that worked.
func TestExecuteNamesNoNodeForAStepFailure(t *testing.T) {
	r := newRunner().
		on("a", scripted{res: Result{Route: "next"}}).
		on("b", scripted{res: Result{Route: "loop"}})

	const def = `
version: v1
name: spin
entry: a
nodes:
  a: { kind: function, fn: f, routes: [next] }
  b: { kind: function, fn: g, routes: [loop] }
edges:
  a:
    next: b
  b:
    loop: b
`
	e, _ := newExec(t, def, r)
	e.MaxSteps = 5
	final, err := e.Run(context.Background(), "t1")
	if err == nil {
		t.Fatal("want the step ceiling to stop the run")
	}
	if final.Node != "" {
		t.Errorf("failed checkpoint names %q, but no single node failed", final.Node)
	}
}

// An agent loop checkpoints every step, so a crash forty tool calls in
// resumes at the last one rather than the top of the loop.
func TestExecuteCheckpointsEveryAgentStep(t *testing.T) {
	const def = `
version: v1
name: agentic
entry: work
state:
  log: { type: array, reducer: append }
nodes:
  work:
    kind: agent
    model: smart
    budget: { tokens: 1000 }
`
	r := newRunner().on("work",
		scripted{res: Result{More: true, Writes: Writes{"log": "step1"}}},
		scripted{res: Result{More: true, Writes: Writes{"log": "step2"}}},
		scripted{res: Result{Writes: Writes{"log": "done"}}},
	)

	e, cp := newExec(t, def, r)
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != StatusSucceeded {
		t.Errorf("status = %v, want succeeded", final.Status)
	}

	saved, _ := cp.List(context.Background(), "t1")
	var inner int
	for _, c := range saved {
		if c.Depth == 1 && c.Node == "work" {
			inner++
		}
	}
	if inner < 2 {
		t.Errorf("got %d inner checkpoints, want one per agent iteration", inner)
	}

	log, _ := final.State.Get("log")
	if items, _ := log.([]any); len(items) != 3 {
		t.Errorf("log = %v, want every iteration's write", items)
	}
}

// A human node stops the run and waits, and both a planned pause and a
// permission ask land in the same place.
func TestExecuteParksOnAHumanNode(t *testing.T) {
	const def = `
version: v1
name: review
entry: draft
state:
  verdict: string
nodes:
  draft: { kind: function, fn: write, routes: [done] }
  review: { kind: human, prompt: Approve this? , routes: [ok] }
  publish: { kind: function, fn: publish }
edges:
  draft:
    done: review
  review:
    ok: publish
`
	r := newRunner().on("draft", scripted{res: Result{Route: "done"}})

	e, _ := newExec(t, def, r)
	parked, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != StatusAwaitingApproval {
		t.Fatalf("status = %v, want awaiting_approval", parked.Status)
	}
	if parked.Node != "review" {
		t.Errorf("parked on %q, want review", parked.Node)
	}
	if r.count("publish") != 0 {
		t.Error("publish should not run before approval")
	}

	// Running again while parked changes nothing.
	again, err := e.Run(context.Background(), "t1")
	if err != nil || again.Status != StatusAwaitingApproval {
		t.Fatalf("a parked run should stay parked, got %v, %v", again.Status, err)
	}

	if _, err := e.Approve(context.Background(), "t1", parked.Seq, "ok", Writes{"verdict": "approved"}); err != nil {
		t.Fatalf("Approve: %v", err)
	}

	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("run after approval: %v", err)
	}
	if final.Status != StatusSucceeded {
		t.Errorf("status = %v, want succeeded", final.Status)
	}
	if v, _ := final.State.Get("verdict"); v != "approved" {
		t.Errorf("verdict = %v, want the human's write", v)
	}
	if r.count("publish") != 1 {
		t.Errorf("publish ran %d times after approval, want 1", r.count("publish"))
	}
}

// A non-human node can also park the run, discovered from inside its own
// Run call rather than by the executor beforehand the way a human node is
// (see parkedOn). Result.Park is the bridge internal/tools' dispatcher uses
// on a permissions Ask verdict: the run stops and waits exactly like it
// does for a human node, and Approve's non-human branch plus the Answer it
// attaches are what let the same node's Runner finish the call once a
// person answers, rather than Approve resolving a route on its own.
func TestExecuteParksOnResultPark(t *testing.T) {
	const def = `
version: v1
name: ask
entry: guarded
state:
  outcome: string
nodes:
  guarded: { kind: tool, tool: risky, routes: [done] }
  after: { kind: function, fn: noop }
edges:
  guarded:
    done: after
`
	var afterRuns int
	run := parkRunner{
		run: func(ctx context.Context, n *Node, s *State) (Result, error) {
			switch n.ID {
			case "guarded":
				return Result{Park: true}, nil
			case "after":
				afterRuns++
			}
			return Result{}, nil
		},
		resume: func(ctx context.Context, n *Node, s *State, a Answer) (Result, error) {
			return Result{Route: "done", Writes: Writes{"outcome": a.Route}}, nil
		},
	}

	e, _ := newExec(t, def, run)
	parked, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != StatusAwaitingApproval {
		t.Fatalf("status = %v, want awaiting_approval", parked.Status)
	}
	if parked.Node != "guarded" {
		t.Errorf("parked on %q, want guarded", parked.Node)
	}
	if afterRuns != 0 {
		t.Error("after should not run before the ask resolves")
	}

	// Running again while parked changes nothing, same as a human node.
	again, err := e.Run(context.Background(), "t1")
	if err != nil || again.Status != StatusAwaitingApproval {
		t.Fatalf("a parked run should stay parked, got %v, %v", again.Status, err)
	}

	if _, err := e.Approve(context.Background(), "t1", parked.Seq, "approve", nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}

	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("run after approval: %v", err)
	}
	if final.Status != StatusSucceeded {
		t.Errorf("status = %v, want succeeded", final.Status)
	}
	if v, _ := final.State.Get("outcome"); v != "approve" {
		t.Errorf("outcome = %v, want the resumed answer's route", v)
	}
	if afterRuns != 1 {
		t.Errorf("after ran %d times, want 1", afterRuns)
	}
}

// What a parked call would do travels with the park. The Runner says it
// once, on the Result, and the checkpoint a person is shown carries it
// verbatim: the engine stores the string and never reads it, so an inbox
// can show what is being asked without decoding a payload only the Runner
// understands.
func TestResultParkCarriesTheSurfaceOntoTheCheckpoint(t *testing.T) {
	const def = `
version: v1
name: ask
entry: guarded
nodes:
  guarded: { kind: tool, tool: risky }
`
	run := parkRunner{
		run: func(ctx context.Context, n *Node, s *State) (Result, error) {
			return ParkFor(parkedQuestion{Rule: "risky(*)"}, "rm -rf build/")
		},
		resume: func(ctx context.Context, n *Node, s *State, a Answer) (Result, error) {
			return Result{}, nil
		},
	}

	ctx := context.Background()
	e, cp := newExec(t, def, run)
	parked, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != StatusAwaitingApproval {
		t.Fatalf("status = %v, want awaiting_approval", parked.Status)
	}
	if parked.ParkSurface != "rm -rf build/" {
		t.Errorf("ParkSurface = %q, want what the Runner parked with", parked.ParkSurface)
	}

	stored, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if stored.ParkSurface != "rm -rf build/" {
		t.Errorf("stored ParkSurface = %q, want the surface kept on the checkpoint", stored.ParkSurface)
	}
}

// A human node has no Runner to describe a call, and its prompt is the
// thing a person reads instead. Its park carries no surface, and that is
// the ordinary state of such a park rather than a defect in it.
func TestHumanParkCarriesNoSurface(t *testing.T) {
	r := newRunner().on("draft", scripted{res: Result{Route: "routine"}})

	e, _ := newExec(t, reviewGraph, r)
	parked, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != StatusAwaitingApproval || parked.Node != "quick" {
		t.Fatalf("parked = %v on %q, want awaiting_approval on quick", parked.Status, parked.Node)
	}
	if parked.ParkSurface != "" {
		t.Errorf("ParkSurface = %q, want none for a human node", parked.ParkSurface)
	}
}

// Every checkpoint the executor writes names the graph that wrote it, by
// name and by fingerprint, whichever path wrote it: the seed Start saves,
// a step, a human node's park, a Runner's park, both of Approve's branches
// and the terminal one. A resume reads whichever is newest, and a park
// built by Clone from an unstamped checkpoint would otherwise say nothing
// about its definition.
func TestEveryCheckpointTheExecutorWritesNamesItsGraph(t *testing.T) {
	const def = `
version: v1
name: review
entry: work
state:
  outcome: string
nodes:
  work:    { kind: function, fn: noop, routes: [done] }
  gate:    { kind: human, prompt: "ok?", routes: [done] }
  guarded: { kind: tool, tool: risky, routes: [done] }
  after:   { kind: function, fn: noop }
edges:
  work:
    done: gate
  gate:
    done: guarded
  guarded:
    done: after
`
	run := parkRunner{
		run: func(ctx context.Context, n *Node, s *State) (Result, error) {
			switch n.ID {
			case "work":
				return Result{Route: "done"}, nil
			case "guarded":
				return Result{Park: true}, nil
			}
			return Result{}, nil
		},
		resume: func(ctx context.Context, n *Node, s *State, a Answer) (Result, error) {
			return Result{Route: "done"}, nil
		},
	}

	ctx := context.Background()
	e, cp := newExec(t, def, run)
	if _, err := e.Start(ctx, "t1", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	gate, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if gate.Status != StatusAwaitingApproval || gate.Node != "gate" {
		t.Fatalf("parked = %v on %q, want awaiting_approval on gate", gate.Status, gate.Node)
	}
	if _, err := e.Approve(ctx, "t1", gate.Seq, "done", nil); err != nil {
		t.Fatalf("Approve gate: %v", err)
	}
	guarded, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("run after the gate: %v", err)
	}
	if guarded.Status != StatusAwaitingApproval || guarded.Node != "guarded" {
		t.Fatalf("parked = %v on %q, want awaiting_approval on guarded", guarded.Status, guarded.Node)
	}
	if _, err := e.Approve(ctx, "t1", guarded.Seq, "approve", nil); err != nil {
		t.Fatalf("Approve guarded: %v", err)
	}
	final, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("run after the approval: %v", err)
	}
	if final.Status != StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}

	all, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(all) < 7 {
		t.Fatalf("saved %d checkpoints, want at least the seed, a step, two parks, two answers and the end", len(all))
	}
	want := e.Graph.Fingerprint()
	for _, c := range all {
		if c.GraphName != "review" || c.Fingerprint != want {
			t.Errorf("checkpoint %d (%v at %q) names graph %q fingerprint %q, want review and %s",
				c.Seq, c.Status, c.Node, c.GraphName, c.Fingerprint, want)
		}
	}
}

// The failed checkpoint is written by its own path and names its graph too.
func TestAFailedCheckpointNamesItsGraph(t *testing.T) {
	const def = `
version: v1
name: fragile
entry: a
nodes:
  a: { kind: function, fn: step }
`
	r := newRunner().on("a", scripted{err: errors.New("boom")})
	e, _ := newExec(t, def, r)
	failed, err := e.Run(context.Background(), "t1")
	if err == nil {
		t.Fatal("a node failing with no error route should fail the run")
	}
	if failed.Status != StatusFailed {
		t.Fatalf("status = %v, want failed", failed.Status)
	}
	if failed.GraphName != "fragile" || failed.Fingerprint != e.Graph.Fingerprint() {
		t.Errorf("the failed checkpoint names graph %q fingerprint %q, want fragile and %s", failed.GraphName, failed.Fingerprint, e.Graph.Fingerprint())
	}
}

// A park is a promise that someone can finish the call later, and only the
// Runner that raised it can. One that cannot resume would write a
// checkpoint waiting for a person whose answer nothing could act on, so the
// park is refused where it appears, before any person is asked.
func TestParkFromARunnerThatCannotResumeIsRefused(t *testing.T) {
	const def = `
version: v1
name: ask
entry: guarded
nodes:
  guarded: { kind: tool, tool: risky }
`
	run := RunnerFunc(func(ctx context.Context, n *Node, s *State) (Result, error) {
		return Result{Park: true}, nil
	})

	e, cp := newExec(t, def, run)
	final, err := e.Run(context.Background(), "t1")
	if err == nil {
		t.Fatal("a runner that parks without implementing Resumer should be refused, not parked on")
	}
	if !strings.Contains(err.Error(), "guarded") || !strings.Contains(err.Error(), "Resumer") {
		t.Errorf("error should name the node and what it is missing, got: %v", err)
	}
	if final.Status != StatusFailed {
		t.Errorf("status = %v, want failed: nobody could ever answer this park", final.Status)
	}

	stored, err := cp.Latest(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if stored.Status == StatusAwaitingApproval {
		t.Error("an unanswerable park reached the inbox anyway")
	}
}

// The answer reaches the Runner as an argument to a method it had to write,
// rather than as a value hidden in the context of an ordinary Run that a
// Runner can forget to look for. The resuming super-step must therefore
// call Resume and not Run at all, and hand it the payload the park carried.
func TestAParkResumesThroughResumeRatherThanRun(t *testing.T) {
	const def = `
version: v1
name: ask
entry: guarded
state:
  outcome: string
nodes:
  guarded: { kind: tool, tool: risky }
`
	var runs, resumes int
	var got Answer
	run := parkRunner{
		run: func(ctx context.Context, n *Node, s *State) (Result, error) {
			runs++
			return ParkFor(parkedQuestion{Rule: "risky(*)"}, "")
		},
		resume: func(ctx context.Context, n *Node, s *State, a Answer) (Result, error) {
			resumes++
			got = a
			return Result{Writes: Writes{"outcome": a.Route}}, nil
		},
	}

	ctx := context.Background()
	e, _ := newExec(t, def, run)
	parked, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if runs != 1 || resumes != 0 {
		t.Fatalf("before the answer: %d runs and %d resumes, want 1 and 0", runs, resumes)
	}

	if _, err := e.Approve(ctx, "t1", parked.Seq, "approve", nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	final, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("run after approval: %v", err)
	}

	if runs != 1 {
		t.Errorf("Run was called %d times, want 1: the resuming step goes to Resume instead", runs)
	}
	if resumes != 1 {
		t.Errorf("Resume was called %d times, want 1", resumes)
	}
	if got.Route != "approve" || got.Node != "guarded" {
		t.Errorf("Resume got %+v, want the answer for guarded", got)
	}
	question, err := AnswerPayload[parkedQuestion](got)
	if err != nil {
		t.Fatalf("AnswerPayload: %v", err)
	}
	if question.Rule != "risky(*)" {
		t.Errorf("payload rule = %q, want what the park carried", question.Rule)
	}
	if v, _ := final.State.Get("outcome"); v != "approve" {
		t.Errorf("outcome = %v, want the resumed answer's route", v)
	}
}

// A Result.Park cycle has to produce two checkpoints with two different
// times. Both park and Approve's non-human branch build their checkpoint
// from Clone, which copies CreatedAt, and both stores only stamp the field
// when it is unset, so an unattended clone gives the park and the approval
// the timestamp of the step before either happened. They then look
// simultaneous, and BuildReport prices every permission ask at zero no
// matter how long it actually sat in the inbox.
func TestResultParkAndApproveAreTimedApart(t *testing.T) {
	const def = `
version: v1
name: ask
entry: guarded
nodes:
  guarded: { kind: tool, tool: risky }
`
	run := parkRunner{
		run: func(ctx context.Context, n *Node, s *State) (Result, error) {
			return Result{Park: true}, nil
		},
		resume: func(ctx context.Context, n *Node, s *State, a Answer) (Result, error) {
			return Result{}, nil
		},
	}

	e, cp := newExec(t, def, run)
	ctx := context.Background()

	before, err := cp.Save(ctx, &Checkpoint{ThreadID: "t1", Status: StatusRunning, State: NewState(nil), Next: []string{"guarded"}})
	if err != nil {
		t.Fatalf("seeding: %v", err)
	}

	parked, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !parked.CreatedAt.After(before.CreatedAt) {
		t.Fatalf("the parked checkpoint is stamped %v, not later than the step before it at %v",
			parked.CreatedAt, before.CreatedAt)
	}

	// Long enough that a wait reported as zero is a bug rather than a
	// clock too coarse to see one.
	time.Sleep(2 * time.Millisecond)

	approved, err := e.Approve(ctx, "t1", parked.Seq, "approve", nil)
	if err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if !approved.CreatedAt.After(parked.CreatedAt) {
		t.Fatalf("the approval is stamped %v, not later than the park at %v",
			approved.CreatedAt, parked.CreatedAt)
	}
	if approved.Answer == nil {
		t.Fatal("Approve stored no Answer")
	}
	if approved.Answer.Waited != approved.CreatedAt.Sub(parked.CreatedAt) {
		t.Errorf("Answer.Waited = %v, want the gap between the two checkpoints %v",
			approved.Answer.Waited, approved.CreatedAt.Sub(parked.CreatedAt))
	}

	if _, err := e.Run(ctx, "t1"); err != nil {
		t.Fatalf("run after approval: %v", err)
	}

	r, err := BuildReport(ctx, cp, "t1", "ask")
	if err != nil {
		t.Fatalf("BuildReport: %v", err)
	}
	if r.WaitingForHuman < 2*time.Millisecond {
		t.Errorf("WaitingForHuman = %v, want at least the 2ms the ask actually sat unanswered", r.WaitingForHuman)
	}
}

// The sequence in agentworker-oiu: a thread parks on one question, that
// question resolves, and the thread later parks on a different one. An
// answer to the first, replayed from a control that outlived it, must not
// authorize the second. An asynchronous channel keeps its messages around
// and people answer late, so this is ordinary rather than exotic, and it
// lands on the path meant to gate dangerous calls.
func TestApproveRefusesAnAnswerReplayedAgainstALaterQuestion(t *testing.T) {
	const def = `
version: v1
name: two_asks
entry: spend
nodes:
  spend:   { kind: human, prompt: Approve the spend? , routes: [ok] }
  command: { kind: human, prompt: Run the shell command? , routes: [ok, no] }
  shell:   { kind: function, fn: shell }
  skipped: { kind: function, fn: noop }
edges:
  spend:
    ok: command
  command:
    ok: shell
    no: skipped
`
	r := newRunner()
	e, cp := newExec(t, def, r)
	ctx := context.Background()

	spend, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if spend.Node != "spend" || spend.Status != StatusAwaitingApproval {
		t.Fatalf("parked at %q as %v, want spend awaiting_approval", spend.Node, spend.Status)
	}

	if _, err := e.Approve(ctx, "t1", spend.Seq, "ok", nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}

	command, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("run after the first answer: %v", err)
	}
	if command.Node != "command" || command.Status != StatusAwaitingApproval {
		t.Fatalf("parked at %q as %v, want command awaiting_approval", command.Node, command.Status)
	}

	// Someone goes back to the first message and taps Approve.
	if _, err := e.Approve(ctx, "t1", spend.Seq, "ok", nil); err == nil {
		t.Fatal("the answer to spend was replayed and accepted, so it authorized command instead")
	} else if !strings.Contains(err.Error(), "stale") {
		t.Errorf("error should say the answer is stale, got: %v", err)
	}

	still, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if still.Seq != command.Seq || still.Status != StatusAwaitingApproval {
		t.Errorf("the thread moved to checkpoint %d as %v, want it still parked at %d awaiting_approval",
			still.Seq, still.Status, command.Seq)
	}
	if r.count("shell") != 0 {
		t.Errorf("shell ran %d times: a stale approval authorized a call it was never shown for", r.count("shell"))
	}
}

// Clause 2 of the Approve guard for a human node: the route has to be one
// the node declares. advance would refuse a label with no edge anyway, but
// one step later, naming the missing edge rather than the choices, and a
// node with no edges would accept anything. Refusing against n.Routes is
// the same check a parked Runner gets against what it declares through
// Asker, made before anything is written.
func TestApproveRefusesARouteAHumanNodeDoesNotOffer(t *testing.T) {
	const def = `
version: v1
name: review
entry: review
nodes:
  review:  { kind: human, prompt: Ship it? , routes: [ok, rework] }
  publish: { kind: function, fn: publish }
  draft:   { kind: function, fn: draft }
edges:
  review:
    ok: publish
    rework: draft
`
	r := newRunner()
	e, cp := newExec(t, def, r)
	ctx := context.Background()

	parked, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Node != "review" || parked.Status != StatusAwaitingApproval {
		t.Fatalf("parked at %q as %v, want review awaiting_approval", parked.Node, parked.Status)
	}

	_, err = e.Approve(ctx, "t1", parked.Seq, "maybe", nil)
	if err == nil {
		t.Fatal("a route the node never declared was accepted")
	}
	if !strings.Contains(err.Error(), `"ok"`) || !strings.Contains(err.Error(), `"rework"`) {
		t.Errorf("error should name the choices the node offers, got: %v", err)
	}

	still, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if still.Seq != parked.Seq || still.Status != StatusAwaitingApproval {
		t.Errorf("the thread moved to checkpoint %d as %v, want it still parked at %d awaiting_approval",
			still.Seq, still.Status, parked.Seq)
	}
	if n := r.count("publish") + r.count("draft"); n != 0 {
		t.Errorf("a refused answer still routed somewhere: %d downstream runs, want 0", n)
	}
}

// askingRunner is a parkRunner that also declares the choices its park
// offers, which is what lets Approve refuse one it never offered.
type askingRunner struct {
	parkRunner
	routes []string
}

func (a askingRunner) AskRoutes(n *Node) []string { return a.routes }

// Clause 2 of the Approve guard for a parked Runner: the Runner says what
// it offers through Asker, and a route outside that is refused where it is
// chosen rather than one step later inside Resume, which is what lets the
// Runner drop its own check.
func TestApproveRefusesARouteAParkedRunnerDoesNotOffer(t *testing.T) {
	const def = `
version: v1
name: ask
entry: guarded
nodes:
  guarded: { kind: tool, tool: risky }
`
	var resumed int
	run := askingRunner{
		parkRunner: parkRunner{
			run: func(ctx context.Context, n *Node, s *State) (Result, error) {
				return Result{Park: true}, nil
			},
			resume: func(ctx context.Context, n *Node, s *State, a Answer) (Result, error) {
				resumed++
				return Result{}, nil
			},
		},
		routes: []string{"approve", "deny"},
	}

	e, cp := newExec(t, def, run)
	ctx := context.Background()

	parked, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != StatusAwaitingApproval {
		t.Fatalf("status = %v, want awaiting_approval", parked.Status)
	}

	_, err = e.Approve(ctx, "t1", parked.Seq, "maybe", nil)
	if err == nil {
		t.Fatal("a route the runner never offered was accepted, so Resume would have had to check it again")
	}
	if !strings.Contains(err.Error(), `"approve"`) || !strings.Contains(err.Error(), `"deny"`) {
		t.Errorf("error should name the choices the runner offers, got: %v", err)
	}

	still, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if still.Seq != parked.Seq || still.Status != StatusAwaitingApproval || still.Answer != nil {
		t.Errorf("the refusal changed the thread: at checkpoint %d as %v with answer %v, want still parked at %d with none",
			still.Seq, still.Status, still.Answer, parked.Seq)
	}
	if _, err := e.Run(ctx, "t1"); err != nil {
		t.Fatalf("Run while still parked: %v", err)
	}
	if resumed != 0 {
		t.Errorf("Resume ran %d times on a refused answer, want 0", resumed)
	}
}

// Clause 3 of the Approve guard, the agentworker-u72 sequence verbatim: a
// run parks on a tool node, the node's tool is edited in the definition
// while the person decides, and the approval arrives. Nothing else about
// the definition differs. The approval was given for the call the person
// was shown, so it is refused rather than carried to the substituted one,
// and the thread stays parked for whoever runs the new definition.
func TestApproveRefusesAnAnswerAgainstAChangedDefinition(t *testing.T) {
	const parkedUnder = `
version: v1
name: ask
entry: work
nodes:
  work: { kind: tool, tool: uppercase }
`
	const editedTo = `
version: v1
name: ask
entry: work
nodes:
  work: { kind: tool, tool: shell }
`
	var resumed []string
	run := parkRunner{
		run: func(ctx context.Context, n *Node, s *State) (Result, error) {
			return Result{Park: true}, nil
		},
		resume: func(ctx context.Context, n *Node, s *State, a Answer) (Result, error) {
			resumed = append(resumed, n.Tool.Tool)
			return Result{}, nil
		},
	}

	ctx := context.Background()
	e, cp := newExec(t, parkedUnder, run)
	parked, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != StatusAwaitingApproval || parked.Node != "work" {
		t.Fatalf("parked = %v on %q, want awaiting_approval on work", parked.Status, parked.Node)
	}

	// The YAML is edited while the person decides, and the approval
	// arrives at an executor running the edited definition.
	edited := &Executor{Graph: mustGraph(t, editedTo), Runner: run, Checkpointer: cp}
	_, err = edited.Approve(ctx, "t1", parked.Seq, "approve", nil)
	if err == nil {
		t.Fatal("an approval given for uppercase was accepted against shell")
	}
	if !strings.Contains(err.Error(), `"work"`) || !strings.Contains(err.Error(), "changed") {
		t.Errorf("error should name the node and say the definition changed, got: %v", err)
	}

	still, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if still.Seq != parked.Seq || still.Status != StatusAwaitingApproval || still.Answer != nil {
		t.Errorf("the refusal changed the thread: at checkpoint %d as %v with answer %v, want still parked at %d with none",
			still.Seq, still.Status, still.Answer, parked.Seq)
	}
	if _, err := edited.Run(ctx, "t1"); err != nil {
		t.Fatalf("Run while still parked: %v", err)
	}
	if len(resumed) != 0 {
		t.Errorf("a tool ran under an approval given for uppercase: resumed %v, want nothing", resumed)
	}
}

// The ignore list is load-bearing in the other direction. Each of these is
// an edit to the definition while a run is parked that changes nothing
// about the question the person was asked, so the approval is accepted and
// the run continues under the edited definition, through both of Approve's
// branches: the tool node's park and then the human node's.
func TestApproveAcceptsAnAnswerAgainstABookkeepingEdit(t *testing.T) {
	const parkedUnder = `
version: v1
name: ask
description: The original wording.
entry: guarded
state:
  log: { type: array, reducer: append }
nodes:
  guarded: { kind: tool, tool: risky, routes: [done] }
  gate:    { kind: human, prompt: "Ship it?", routes: [ok], expires: 30d }
  after:   { kind: function, fn: noop }
edges:
  guarded:
    done: gate
  gate:
    ok: after
`
	edits := []struct {
		name string
		def  string
	}{
		{"description", strings.Replace(parkedUnder, "description: The original wording.", "description: Reworded.", 1)},
		{"retention", parkedUnder + "retention:\n  on_success: keep_all\n"},
		{"channel reducer", strings.Replace(parkedUnder, "reducer: append", "reducer: replace", 1)},
		{"human expiry", strings.Replace(parkedUnder, "expires: 30d", "expires: never", 1)},
	}
	for _, tc := range edits {
		t.Run(tc.name, func(t *testing.T) {
			if tc.def == parkedUnder {
				t.Fatal("the edit changed nothing, so this case proves nothing")
			}
			var afterRuns int
			run := parkRunner{
				run: func(ctx context.Context, n *Node, s *State) (Result, error) {
					switch n.ID {
					case "guarded":
						return Result{Park: true}, nil
					case "after":
						afterRuns++
					}
					return Result{}, nil
				},
				resume: func(ctx context.Context, n *Node, s *State, a Answer) (Result, error) {
					return Result{Route: "done"}, nil
				},
			}

			ctx := context.Background()
			e, cp := newExec(t, parkedUnder, run)
			parked, err := e.Run(ctx, "t1")
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if parked.Status != StatusAwaitingApproval || parked.Node != "guarded" {
				t.Fatalf("parked = %v on %q, want awaiting_approval on guarded", parked.Status, parked.Node)
			}

			edited := &Executor{Graph: mustGraph(t, tc.def), Runner: run, Checkpointer: cp}
			if _, err := edited.Approve(ctx, "t1", parked.Seq, "approve", nil); err != nil {
				t.Fatalf("Approve after editing the %s: %v", tc.name, err)
			}
			gate, err := edited.Run(ctx, "t1")
			if err != nil {
				t.Fatalf("run after the approval: %v", err)
			}
			if gate.Status != StatusAwaitingApproval || gate.Node != "gate" {
				t.Fatalf("parked = %v on %q, want awaiting_approval on gate", gate.Status, gate.Node)
			}
			if _, err := edited.Approve(ctx, "t1", gate.Seq, "ok", nil); err != nil {
				t.Fatalf("Approve gate after editing the %s: %v", tc.name, err)
			}
			final, err := edited.Run(ctx, "t1")
			if err != nil {
				t.Fatalf("run after the gate: %v", err)
			}
			if final.Status != StatusSucceeded || afterRuns != 1 {
				t.Errorf("status = %v with after run %d times, want succeeded and 1", final.Status, afterRuns)
			}
		})
	}
}

// A checkpoint written before the fingerprint existed has none, and that
// is unknown rather than changed: refusing it would strand every run parked
// before the upgrade, about which nothing is known to be wrong. The answer
// Approve writes is stamped with the live definition, so from that
// checkpoint on the guard holds.
func TestApproveAcceptsAParkWithNoFingerprint(t *testing.T) {
	const def = `
version: v1
name: ask
entry: guarded
nodes:
  guarded: { kind: tool, tool: risky }
`
	var resumed int
	run := parkRunner{
		run: func(ctx context.Context, n *Node, s *State) (Result, error) {
			return Result{Park: true}, nil
		},
		resume: func(ctx context.Context, n *Node, s *State, a Answer) (Result, error) {
			resumed++
			return Result{}, nil
		},
	}

	ctx := context.Background()
	e, cp := newExec(t, def, run)
	parked, err := cp.Save(ctx, &Checkpoint{
		ThreadID: "t1",
		Status:   StatusAwaitingApproval,
		Node:     "guarded",
		State:    NewState(nil),
		Next:     []string{"guarded"},
	})
	if err != nil {
		t.Fatalf("seeding a park written before the fingerprint existed: %v", err)
	}

	approved, err := e.Approve(ctx, "t1", parked.Seq, "approve", nil)
	if err != nil {
		t.Fatalf("Approve refused a park with no fingerprint: %v", err)
	}
	if approved.Fingerprint != e.Graph.Fingerprint() {
		t.Errorf("the answer carries fingerprint %q, want the live definition's %s", approved.Fingerprint, e.Graph.Fingerprint())
	}
	final, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("run after the approval: %v", err)
	}
	if final.Status != StatusSucceeded || resumed != 1 {
		t.Errorf("status = %v with %d resumes, want succeeded and 1", final.Status, resumed)
	}
}

// The same check on the resume path. Approve accepts an answer, and the
// step that delivers it to the Runner may run later, in another process,
// with the definition edited between the two. That step refuses before any
// node runs rather than handing the answer to a Runner that would read the
// edited node, and it fails the run naming the node rather than taking an
// error route the edit may also have changed.
func TestResumeRefusesAnAnswerAgainstAChangedDefinition(t *testing.T) {
	const parkedUnder = `
version: v1
name: ask
entry: work
nodes:
  work: { kind: tool, tool: uppercase }
`
	const editedTo = `
version: v1
name: ask
entry: work
nodes:
  work: { kind: tool, tool: shell }
`
	var resumed []string
	run := parkRunner{
		run: func(ctx context.Context, n *Node, s *State) (Result, error) {
			return Result{Park: true}, nil
		},
		resume: func(ctx context.Context, n *Node, s *State, a Answer) (Result, error) {
			resumed = append(resumed, n.Tool.Tool)
			return Result{}, nil
		},
	}

	ctx := context.Background()
	e, cp := newExec(t, parkedUnder, run)
	parked, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if _, err := e.Approve(ctx, "t1", parked.Seq, "approve", nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}

	// The YAML is edited between the approval and the run that delivers it.
	edited := &Executor{Graph: mustGraph(t, editedTo), Runner: run, Checkpointer: cp}
	final, err := edited.Run(ctx, "t1")
	if err == nil {
		t.Fatal("an answer given for uppercase was delivered to shell")
	}
	if !strings.Contains(err.Error(), `"work"`) || !strings.Contains(err.Error(), "changed") {
		t.Errorf("error should name the node and say the definition changed, got: %v", err)
	}
	if final == nil || final.Status != StatusFailed || final.Node != "work" {
		t.Errorf("run ended %+v, want a failed checkpoint naming work", final)
	}
	if len(resumed) != 0 {
		t.Errorf("a tool ran under an answer given for uppercase: resumed %v, want nothing", resumed)
	}
}

func TestApproveRejectsARunThatIsNotWaiting(t *testing.T) {
	r := newRunner()
	e, _ := newExec(t, linearGraph, r)
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	_, err = e.Approve(context.Background(), "t1", final.Seq, "", nil)
	if err == nil || !strings.Contains(err.Error(), "not waiting for approval") {
		t.Errorf("approving a finished run should be refused, got: %v", err)
	}
}

// A cycle whose counter never advances spends no tokens, so no budget
// catches it. The step ceiling does.
func TestExecuteStopsAnEndlessCycle(t *testing.T) {
	const def = `
version: v1
name: spin
entry: a
nodes:
  a: { kind: function, fn: noop, routes: [again] }
edges:
  a:
    again: a
`
	r := newRunner().on("a", scripted{res: Result{Route: "again"}})

	e, _ := newExec(t, def, r)
	e.MaxSteps = 25

	_, err := e.Run(context.Background(), "t1")
	if err == nil {
		t.Fatal("an endless cycle should be stopped")
	}
	if !strings.Contains(err.Error(), "super-steps") {
		t.Errorf("want the step ceiling, got: %v", err)
	}
	if r.count("a") > 30 {
		t.Errorf("node ran %d times, the ceiling should have stopped it near 25", r.count("a"))
	}
}

// Cancelling keeps the checkpoints, because cancelling usually means
// something looked wrong and forking from an earlier step is the point.
func TestExecuteCancellationIsRecoverable(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	r := newRunner()
	r.on("a", scripted{res: Result{Route: "next"}})
	r.on("b", scripted{res: Result{Route: "next"}})

	e, cp := newExec(t, linearGraph, r)

	// Cancel once the run is under way.
	cancelled := &cancellingRunner{inner: r, cancel: cancel, after: "a"}
	e.Runner = cancelled

	final, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("cancellation should stop cleanly, got: %v", err)
	}
	if final.Status != StatusCancelled {
		t.Errorf("status = %v, want cancelled", final.Status)
	}
	if !final.Status.Failure() {
		t.Error("cancelled should count as a failure for retention")
	}

	saved, _ := cp.List(context.Background(), "t1")
	if len(saved) == 0 {
		t.Error("a cancelled run should keep its checkpoints for forking")
	}
}

// cancellingRunner cancels the context after a named node runs, which is
// how the test interrupts a run mid-flight.
type cancellingRunner struct {
	inner  Runner
	cancel context.CancelFunc
	after  string
}

func (c *cancellingRunner) Run(ctx context.Context, n *Node, s *State) (Result, error) {
	res, err := c.inner.Run(ctx, n, s)
	if n.ID == c.after {
		c.cancel()
	}
	return res, err
}

func TestExecuteRequiresItsCollaborators(t *testing.T) {
	if _, err := (&Executor{}).Run(context.Background(), "t1"); err == nil {
		t.Error("an executor with no graph should refuse")
	}
	e, _ := newExec(t, linearGraph, newRunner())
	if _, err := e.Run(context.Background(), ""); err == nil {
		t.Error("a run with no thread id should refuse")
	}
}

// A node with one way out need not name it, which keeps simple graphs from
// repeating themselves.
func TestExecuteTakesTheSoleRouteWhenNoneIsNamed(t *testing.T) {
	const def = `
version: v1
name: implicit
entry: a
state:
  seen: string
nodes:
  a: { kind: function, fn: f, routes: [next] }
  b: { kind: function, fn: g }
edges:
  a:
    next: b
`
	r := newRunner().
		on("a", scripted{res: Result{}}).
		on("b", scripted{res: Result{Writes: Writes{"seen": "b"}}})

	e, _ := newExec(t, def, r)
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if v, _ := final.State.Get("seen"); v != "b" {
		t.Errorf("the sole route should have been taken, seen = %v", v)
	}
}

// The shape a rollback is wired in: a node with no declared routes and an
// error edge for when it runs out of attempts. Succeeding must not count as
// having one way out, or the cleanup runs after every call that worked.
func TestExecuteDoesNotTakeTheErrorRouteOnSuccess(t *testing.T) {
	const def = `
version: v1
name: deploy
entry: deploy
state:
  seen: string
nodes:
  deploy: { kind: tool, tool: deploy_site }
  rollback: { kind: tool, tool: rollback_deploy }
edges:
  deploy:
    error: rollback
`
	r := newRunner().
		on("deploy", scripted{res: Result{}}).
		on("rollback", scripted{res: Result{Writes: Writes{"seen": "rolled back"}}})

	e, _ := newExec(t, def, r)
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != StatusSucceeded {
		t.Errorf("status = %v, want succeeded", final.Status)
	}
	if r.count("rollback") != 0 {
		t.Errorf("rollback ran %d times after a deploy that worked", r.count("rollback"))
	}
	if v, _ := final.State.Get("seen"); v != "" {
		t.Errorf("seen = %v, want the rollback never to have written", v)
	}
}

// The same node still reaches its error route when it actually fails, which
// is the whole reason the edge is there.
func TestExecuteStillTakesTheErrorRouteOnFailure(t *testing.T) {
	const def = `
version: v1
name: deploy
entry: deploy
state:
  seen: string
nodes:
  deploy: { kind: tool, tool: deploy_site }
  rollback: { kind: tool, tool: rollback_deploy }
edges:
  deploy:
    error: rollback
`
	r := newRunner().
		on("deploy", scripted{err: errors.New("the host refused")}).
		on("rollback", scripted{res: Result{Writes: Writes{"seen": "rolled back"}}})

	e, _ := newExec(t, def, r)
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if v, _ := final.State.Get("seen"); v != "rolled back" {
		t.Errorf("seen = %v, want the rollback to have run", v)
	}
}

// An error edge sitting beside one real route does not make the choice
// ambiguous, since only one of the two is a way out of a node that worked.
func TestExecuteTakesTheSoleRouteBesideAnErrorEdge(t *testing.T) {
	const def = `
version: v1
name: implicit
entry: build
state:
  seen: string
nodes:
  build: { kind: tool, tool: compile, routes: [built] }
  publish: { kind: tool, tool: upload }
  fix: { kind: tool, tool: repair }
edges:
  build:
    built: publish
    error: fix
`
	r := newRunner().
		on("build", scripted{res: Result{}}).
		on("publish", scripted{res: Result{Writes: Writes{"seen": "published"}}}).
		on("fix", scripted{res: Result{Writes: Writes{"seen": "fixed"}}})

	e, _ := newExec(t, def, r)
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if v, _ := final.State.Get("seen"); v != "published" {
		t.Errorf("seen = %v, want the one non-error route to have been taken", v)
	}
}

// The bug a wait-mode join exists to close: one branch of a fork takes an
// extra step, and without a join the shared node downstream fires as soon
// as the fast branch arrives, before the slow one has written anything.
func TestExecuteWaitJoinFiresOnceOnAnUnbalancedFork(t *testing.T) {
	const def = `
version: v1
name: vote
entry: split
state:
  votes: { type: array, reducer: append }
nodes:
  split: { kind: function, fn: prep, routes: [go] }
  fast: { kind: function, fn: f, routes: [done] }
  slow: { kind: function, fn: f, routes: [refine] }
  refine: { kind: function, fn: f, routes: [done] }
  tally: { kind: function, fn: count, join: [fast, refine] }
edges:
  split:
    go: [fast, slow]
  fast:
    done: tally
  slow:
    refine: refine
  refine:
    done: tally
`
	r := newRunner().
		on("fast", scripted{res: Result{Route: "done", Writes: Writes{"votes": "fast"}}}).
		on("slow", scripted{res: Result{Route: "refine"}}).
		on("refine", scripted{res: Result{Route: "done", Writes: Writes{"votes": "slow"}}})

	e, _ := newExec(t, def, r)
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := r.count("tally"); got != 1 {
		t.Fatalf("tally ran %d times, want exactly 1", got)
	}
	votes, _ := final.State.Get("votes")
	if items, _ := votes.([]any); len(items) != 2 {
		t.Errorf("tally ran before both votes were in: saw %v", items)
	}
}

// A predecessor a join waits on settles by resolving at all, not only by
// routing to the join. Without this, a join naming a branch that can go
// two ways would wait forever whenever that branch went the other way.
func TestExecuteWaitJoinSettlesOnABranchThatWentElsewhere(t *testing.T) {
	const def = `
version: v1
name: checks
entry: split
state:
  passed: { type: integer, reducer: add }
nodes:
  split: { kind: function, fn: prep, routes: [go] }
  sign: { kind: function, fn: f, routes: [signed, unsigned] }
  test: { kind: function, fn: f, routes: [green, red] }
  gate: { kind: function, fn: gate, join: [sign, test], routes: [ready] }
  block: { kind: function, fn: block, join: any }
edges:
  split:
    go: [sign, test]
  sign:
    signed: gate
    unsigned: block
  test:
    green: gate
    red: block
  gate:
    ready: block
`
	r := newRunner().
		on("sign", scripted{res: Result{Route: "unsigned"}}).
		on("test", scripted{res: Result{Route: "green"}})

	e, _ := newExec(t, def, r)
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := r.count("gate"); got != 0 {
		t.Errorf("gate ran %d times, want 0: neither check routed to it", got)
	}
	if final.Status != StatusSucceeded {
		t.Errorf("status = %v, want succeeded rather than a deadlock", final.Status)
	}
}

// An any-mode join runs on the first arrival and absorbs the rest, rather
// than running a second time when a slower sibling shows up later.
func TestExecuteAnyJoinAbsorbsLaterArrivals(t *testing.T) {
	const def = `
version: v1
name: fail-fast
entry: split
state:
  blocked_by: string
nodes:
  split: { kind: function, fn: prep, routes: [go] }
  a: { kind: function, fn: f, routes: [bad] }
  b: { kind: function, fn: f, routes: [refine] }
  refine: { kind: function, fn: f, routes: [bad] }
  block: { kind: function, fn: block, join: any }
edges:
  split:
    go: [a, b]
  a:
    bad: block
  b:
    refine: refine
  refine:
    bad: block
`
	r := newRunner().
		on("a", scripted{res: Result{Route: "bad"}}).
		on("b", scripted{res: Result{Route: "refine"}}).
		on("refine", scripted{res: Result{Route: "bad"}}).
		on("block", scripted{res: Result{Writes: Writes{"blocked_by": "fired"}}})

	e, _ := newExec(t, def, r)
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	// a reaches block after one step; b reaches it only after refine, one
	// step later. Both eventually route to block, and it must still have
	// run exactly once.
	if got := r.count("block"); got != 1 {
		t.Fatalf("block ran %d times, want exactly 1: the later arrival from refine should have been absorbed", got)
	}
	if v, _ := final.State.Get("blocked_by"); v != "fired" {
		t.Errorf("blocked_by = %v, want block to have run", v)
	}
}

// The same abandonment has to hold when the dissenting predecessor
// resolves a step after another one already recorded an arrival, not only
// when both resolve in the same step. A partial arrival list has to be
// discarded rather than left to complete from whoever runs next.
func TestExecuteWaitJoinAbandonedAcrossSteps(t *testing.T) {
	const def = `
version: v1
name: checks
entry: split
state:
  x: string
nodes:
  split: { kind: function, fn: prep, routes: [go] }
  fast: { kind: function, fn: f, routes: [signed, unsigned] }
  slow: { kind: function, fn: f, routes: [refine] }
  refine: { kind: function, fn: f, routes: [green, red] }
  gate: { kind: function, fn: gate, join: [fast, refine], routes: [ready] }
  block: { kind: function, fn: block, join: any }
edges:
  split:
    go: [fast, slow]
  fast:
    signed: gate
    unsigned: block
  slow:
    refine: refine
  refine:
    green: gate
    red: block
  gate:
    ready: block
`
	r := newRunner().
		on("fast", scripted{res: Result{Route: "signed"}}).
		on("slow", scripted{res: Result{Route: "refine"}}).
		on("refine", scripted{res: Result{Route: "red"}})

	e, _ := newExec(t, def, r)
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := r.count("gate"); got != 0 {
		t.Errorf("gate ran %d times, want 0: refine's dissent should have killed it a step after fast's arrival", got)
	}
	if final.Status != StatusSucceeded {
		t.Errorf("status = %v, want succeeded rather than a deadlock", final.Status)
	}
}

// A wait-mode join can name a real direct predecessor that turns out, at
// runtime, to be conditional on a branch upstream that never reaches it.
// That predecessor never settles, and the run has to say so rather than
// waiting forever while reporting nothing wrong.
func TestExecuteWaitJoinDeadlocksOnAPredecessorThatNeverRuns(t *testing.T) {
	const def = `
version: v1
name: deadlock
entry: start
state:
  x: string
nodes:
  start: { kind: function, fn: f, routes: [go] }
  fork_a: { kind: function, fn: f, routes: [done] }
  choose: { kind: function, fn: f, routes: [x, y] }
  maybe: { kind: function, fn: f, routes: [done] }
  dead_end: { kind: function, fn: f }
  join_node: { kind: function, fn: f, join: [fork_a, maybe] }
edges:
  start:
    go: [fork_a, choose]
  fork_a:
    done: join_node
  choose:
    x: maybe
    y: dead_end
  maybe:
    done: join_node
`
	r := newRunner().on("choose", scripted{res: Result{Route: "y"}})

	e, _ := newExec(t, def, r)
	_, err := e.Run(context.Background(), "t1")
	if err == nil {
		t.Fatal("want a deadlock error: maybe never runs, so join_node never completes")
	}
	if !strings.Contains(err.Error(), "join_node") || !strings.Contains(err.Error(), "still waiting") {
		t.Errorf("error should name the stuck join, got: %v", err)
	}
}

// A checkpoint that is waiting on a person must not carry an Answer, or a
// dashboard reading checkpoints would show a run as answered while it is
// still asking. Checkpoint.Answer's doc promises a consumed answer never
// reaches the checkpoint that follows, and park clones the checkpoint it
// was handed, so without clearing it the promise holds everywhere except
// the one path that exists to wait for an answer.
func TestReparkDoesNotCarryTheConsumedAnswer(t *testing.T) {
	const def = `
version: v1
name: ask
entry: guarded
state:
  outcome: string
nodes:
  guarded: { kind: tool, tool: risky, routes: [done] }
  after: { kind: function, fn: noop }
edges:
  guarded:
    done: after
`
	var resumes int
	run := parkRunner{
		run: func(ctx context.Context, n *Node, s *State) (Result, error) {
			if n.ID != "guarded" {
				return Result{}, nil
			}
			return Result{Park: true}, nil
		},
		resume: func(ctx context.Context, n *Node, s *State, a Answer) (Result, error) {
			resumes++
			// The first answer is not enough for this node, so it asks again.
			if resumes == 1 {
				return Result{Park: true}, nil
			}
			return Result{Route: "done"}, nil
		},
	}

	ctx := context.Background()
	e, cp := newExec(t, def, run)
	parked, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if _, err := e.Approve(ctx, "t1", parked.Seq, "approve", nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}

	reparked, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("run after the first approval: %v", err)
	}
	if reparked.Status != StatusAwaitingApproval {
		t.Fatalf("status = %v, want awaiting_approval again", reparked.Status)
	}
	if reparked.Answer != nil {
		t.Errorf("a re-parked checkpoint carries Answer %+v, want none: it is asking, not answered", reparked.Answer)
	}

	stored, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if stored.Answer != nil {
		t.Errorf("the stored re-parked checkpoint carries Answer %+v, want none", stored.Answer)
	}
}

// A human node's park is stamped when the run stopped, not copied from the
// checkpoint before it. The two writes are adjacent so the copied value was
// only microseconds stale, which made it correct by coincidence: this pins
// the rule rather than the coincidence.
func TestHumanParkIsStampedWhenItParks(t *testing.T) {
	const def = `
version: v1
name: ask
entry: work
state:
  outcome: string
nodes:
  work: { kind: function, fn: noop, routes: [done] }
  gate: { kind: human, prompt: "ok?", routes: [done] }
  after: { kind: function, fn: noop }
edges:
  work:
    done: gate
  gate:
    done: after
`
	run := RunnerFunc(func(ctx context.Context, n *Node, s *State) (Result, error) {
		if n.ID == "work" {
			return Result{Route: "done"}, nil
		}
		return Result{}, nil
	})

	ctx := context.Background()
	e, cp := newExec(t, def, run)
	if _, err := e.Run(ctx, "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}

	saved, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(saved) < 2 {
		t.Fatalf("saved %d checkpoints, want the step before the park and the park", len(saved))
	}
	parked := saved[len(saved)-1]
	before := saved[len(saved)-2]
	if parked.Status != StatusAwaitingApproval {
		t.Fatalf("last checkpoint is %v, want awaiting_approval", parked.Status)
	}
	if !parked.CreatedAt.After(before.CreatedAt) {
		t.Errorf("the park is stamped %v, not later than the step before it at %v: the time was copied, not taken",
			parked.CreatedAt, before.CreatedAt)
	}
}

// TestExecuteRetryStartsFromTheStateTheStepBeganWith is the same claim
// over the JSON shapes the retry snapshot was written for. This is the
// claim over a value that is not one of them, and over the store a real
// run uses.
//
// SQLite is the point rather than the setting. Its Save encodes each
// channel to JSON to store it and then returns stored.Clone() rather than
// re-reading, so the Go type a node wrote survives from one super-step to
// the next inside a single Run and reaches the retry snapshot intact. A
// resume decodes and gets []any back, which is why the hazard is confined
// to one Run call and why it took a store to show it.
func TestExecuteRetryIsNotPoisonedByAValueThatIsNotAJSONShape(t *testing.T) {
	const def = `
version: v1
name: poisontyped
entry: seed
state:
  items: array
  saw: string
nodes:
  seed: { kind: function, fn: noop, routes: [go] }
  work:
    kind: tool
    tool: web_fetch
    retry: { per_entry: 3, max_entries: 1 }
edges:
  seed:
    go: work
`
	undetected(t)

	attempts := 0
	r := RunnerFunc(func(ctx context.Context, n *Node, s *State) (Result, error) {
		if n.ID == "seed" {
			return Result{Route: "go", Writes: Writes{"items": []string{"original"}}}, nil
		}
		items, _ := s.Get("items")
		list := items.([]string)
		attempts++
		if attempts < 3 {
			list[0] = fmt.Sprintf("poisoned by attempt %d", attempts)
			return Result{}, errors.New("failed on the way out")
		}
		return Result{Writes: Writes{"saw": list[0]}}, nil
	})

	cp, err := OpenSQLite(filepath.Join(t.TempDir(), "checkpoints.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	t.Cleanup(func() { cp.Close() })

	e := &Executor{Graph: mustGraph(t, def), Runner: r, Checkpointer: cp}
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("the third attempt succeeded, so the run should have: %v", err)
	}
	if attempts != 3 {
		t.Fatalf("work ran %d times, want the two failures and the retry that succeeded", attempts)
	}
	if got, _ := final.State.Get("saw"); got != "original" {
		t.Errorf("the retry read items[0] = %v, want %q", got, "original")
	}
}
