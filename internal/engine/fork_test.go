package engine

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

// logOf reads the append channel the linear graph writes, which is how
// these tests tell one step's state from another's.
func logOf(t *testing.T, c *Checkpoint) []string {
	t.Helper()
	v, _ := c.State.Get("log")
	items, _ := v.([]any)
	out := make([]string, 0, len(items))
	for _, item := range items {
		s, ok := item.(string)
		if !ok {
			t.Fatalf("log holds %T, want strings", item)
		}
		out = append(out, s)
	}
	return out
}

func logRunner() *scriptRunner {
	return newRunner().
		on("a", scripted{res: Result{Route: "next", Writes: Writes{"log": "a"}}}).
		on("b", scripted{res: Result{Route: "next", Writes: Writes{"log": "b"}}}).
		on("c", scripted{res: Result{Writes: Writes{"log": "c"}}})
}

// Rewind puts the thread back at an earlier step and the next Run carries
// on from there, redoing the work that followed. The steps it left behind
// stay in the thread, because a failed or cancelled run keeps every
// checkpoint precisely so someone can rewind and look, and a rewind that
// pruned the tail would destroy the record on its way to reading it.
func TestRewindReturnsAThreadToAnEarlierStep(t *testing.T) {
	ctx := context.Background()
	r := logRunner()
	e, cp := newExec(t, linearGraph, r)

	if _, err := e.Run(ctx, "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	before, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	afterA := before[0]
	if got := logOf(t, afterA); len(got) != 1 || got[0] != "a" {
		t.Fatalf("the first checkpoint holds log %v, want just a", got)
	}

	rewound, err := e.Rewind(ctx, "t1", afterA.Seq)
	if err != nil {
		t.Fatalf("Rewind: %v", err)
	}
	if got := logOf(t, rewound); len(got) != 1 || got[0] != "a" {
		t.Errorf("the rewound head holds log %v, want the state as of a", got)
	}
	if len(rewound.Next) != 1 || rewound.Next[0] != "b" {
		t.Errorf("the rewound head resumes at %v, want b", rewound.Next)
	}
	if rewound.Seq <= before[len(before)-1].Seq {
		t.Errorf("the rewound head is seq %d, want a number past the old head at %d: a rewind appends",
			rewound.Seq, before[len(before)-1].Seq)
	}

	after, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List after the rewind: %v", err)
	}
	if len(after) != len(before)+1 {
		t.Errorf("the thread holds %d checkpoints after rewinding, want the %d it had plus the new head: the steps after the target are kept, not pruned",
			len(after), len(before))
	}
	for i, c := range before {
		kept, err := cp.Get(ctx, "t1", c.Seq)
		if err != nil {
			t.Fatalf("checkpoint %d was deleted by the rewind: %v", c.Seq, err)
		}
		if kept.Status != c.Status || kept.Node != c.Node {
			t.Errorf("checkpoint %d reads back as %v on %q, want %v on %q", i, kept.Status, kept.Node, c.Status, c.Node)
		}
	}

	final, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("run after the rewind: %v", err)
	}
	if final.Status != StatusSucceeded {
		t.Errorf("status = %v, want succeeded", final.Status)
	}
	if got := logOf(t, final); len(got) != 3 || got[0] != "a" || got[1] != "b" || got[2] != "c" {
		t.Errorf("log = %v, want the run redone from a", got)
	}
	if r.count("b") != 2 || r.count("c") != 2 {
		t.Errorf("b ran %d times and c %d, want both twice: the steps after the target are redone", r.count("b"), r.count("c"))
	}
	if r.count("a") != 1 {
		t.Errorf("a ran %d times, want once: the rewind landed after it", r.count("a"))
	}
}

// Fork copies a step into a thread of its own, which then runs on without
// the source thread noticing. The caller names the new thread, since
// nothing in this package invents an id and every other door in takes one.
func TestForkContinuesARunInAThreadOfItsOwn(t *testing.T) {
	ctx := context.Background()
	r := logRunner()
	e, cp := newExec(t, linearGraph, r)

	if _, err := e.Run(ctx, "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	source, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	afterA := source[0]
	sourceHead, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}

	forked, err := e.Fork(ctx, "t1", afterA.Seq, "t2")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if forked.ThreadID != "t2" {
		t.Errorf("the fork landed on thread %q, want t2", forked.ThreadID)
	}
	if got := logOf(t, forked); len(got) != 1 || got[0] != "a" {
		t.Errorf("the fork holds log %v, want the state as of a", got)
	}
	if len(forked.Next) != 1 || forked.Next[0] != "b" {
		t.Errorf("the fork resumes at %v, want b", forked.Next)
	}
	if forked.GraphName != e.Graph.Name || forked.Fingerprint != e.Graph.Fingerprint() {
		t.Errorf("the fork is stamped %q/%q, want the live definition's %q/%q",
			forked.GraphName, forked.Fingerprint, e.Graph.Name, e.Graph.Fingerprint())
	}

	final, err := e.Run(ctx, "t2")
	if err != nil {
		t.Fatalf("run of the fork: %v", err)
	}
	if final.Status != StatusSucceeded {
		t.Errorf("the fork ended %v, want succeeded", final.Status)
	}
	if got := logOf(t, final); len(got) != 3 || got[1] != "b" || got[2] != "c" {
		t.Errorf("the fork's log = %v, want it carried on from a", got)
	}

	// The source is read and never written, which is what lets retention
	// keep one checkpoint of a finished run so it can still be forked, more
	// than once.
	stillThere, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List of the source: %v", err)
	}
	if len(stillThere) != len(source) {
		t.Errorf("the source holds %d checkpoints after the fork, want the %d it had", len(stillThere), len(source))
	}
	head, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest of the source: %v", err)
	}
	if head.Seq != sourceHead.Seq || head.Status != sourceHead.Status {
		t.Errorf("the source head is now seq %d %v, want the seq %d %v it was", head.Seq, head.Status, sourceHead.Seq, sourceHead.Status)
	}

	if _, err := e.Fork(ctx, "t1", afterA.Seq, "t3"); err != nil {
		t.Fatalf("forking the same step a second time: %v", err)
	}
}

// parkQuestion is a Runner's own bookkeeping for a call it could not
// finish, the thing ParkFor carries across the park.
type parkQuestion struct {
	Call string
}

// A fork of a parked thread is parked too, carrying the payload the Runner
// left on the checkpoint. It has to: a Runner keeps nothing about a call in
// flight in memory, so that payload is the only thing that can finish the
// call, and a fork without it would be an ask nobody can answer. The two
// threads are then separate questions, each answered on its own.
func TestForkOfAParkedThreadCarriesThePark(t *testing.T) {
	const def = `
version: v1
name: ask
entry: guarded
state:
  outcome: string
nodes:
  guarded: { kind: tool, tool: risky, routes: [done] }
  after:   { kind: function, fn: noop }
edges:
  guarded:
    done: after
`
	var resumedWith []string
	run := parkRunner{
		run: func(ctx context.Context, n *Node, s *State) (Result, error) {
			if n.ID == "guarded" {
				return ParkFor(parkQuestion{Call: "rm -rf /"}, "run rm -rf /")
			}
			return Result{}, nil
		},
		resume: func(ctx context.Context, n *Node, s *State, a Answer) (Result, error) {
			q, err := AnswerPayload[parkQuestion](a)
			if err != nil {
				return Result{}, err
			}
			resumedWith = append(resumedWith, q.Call)
			return Result{Route: "done", Writes: Writes{"outcome": q.Call}}, nil
		},
	}

	ctx := context.Background()
	e, cp := newExec(t, def, run)
	parked, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != StatusAwaitingApproval || parked.Node != "guarded" {
		t.Fatalf("parked = %v on %q, want awaiting_approval on guarded", parked.Status, parked.Node)
	}
	if len(parked.ParkPayload) == 0 {
		t.Fatal("the park carries no payload, so this test proves nothing")
	}

	forked, err := e.Fork(ctx, "t1", parked.Seq, "t2")
	if err != nil {
		t.Fatalf("Fork of a parked thread: %v", err)
	}
	if forked.Status != StatusAwaitingApproval || forked.Node != "guarded" {
		t.Errorf("the fork is %v on %q, want awaiting_approval on guarded", forked.Status, forked.Node)
	}
	if !bytes.Equal(forked.ParkPayload, parked.ParkPayload) {
		t.Errorf("the fork carries payload %s, want the source's %s", forked.ParkPayload, parked.ParkPayload)
	}
	if forked.ParkSurface != parked.ParkSurface {
		t.Errorf("the fork carries surface %q, want the source's %q", forked.ParkSurface, parked.ParkSurface)
	}

	// The fork is answerable on its own, and answering it delivers the
	// payload the source parked with.
	if _, err := e.Approve(ctx, "t2", forked.Seq, "approve", nil); err != nil {
		t.Fatalf("Approve of the fork: %v", err)
	}
	final, err := e.Run(ctx, "t2")
	if err != nil {
		t.Fatalf("run of the answered fork: %v", err)
	}
	if final.Status != StatusSucceeded {
		t.Errorf("the fork ended %v, want succeeded", final.Status)
	}
	if v, _ := final.State.Get("outcome"); v != "rm -rf /" {
		t.Errorf("outcome = %v, want what the Runner parked with", v)
	}
	if len(resumedWith) != 1 || resumedWith[0] != "rm -rf /" {
		t.Errorf("Resume saw %v, want the forked payload once", resumedWith)
	}

	// Answering the fork left the source waiting, since the two are
	// separate questions from the fork on.
	source, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest of the source: %v", err)
	}
	if source.Status != StatusAwaitingApproval {
		t.Fatalf("the source is %v after the fork was answered, want it still awaiting_approval", source.Status)
	}
	if _, err := e.Approve(ctx, "t1", source.Seq, "approve", nil); err != nil {
		t.Fatalf("Approve of the source: %v", err)
	}
	if _, err := e.Run(ctx, "t1"); err != nil {
		t.Fatalf("run of the answered source: %v", err)
	}
	if len(resumedWith) != 2 {
		t.Errorf("Resume ran %d times, want once per thread", len(resumedWith))
	}
}

// A fork and a rewind of a running step are dated when they were taken,
// not when the step they copy ran. A store only stamps the field when it
// is unset, so a copy carrying the source's time would date a new thread's
// first step, or a rewound thread's new head, to whenever the copied step
// ran. A park is the exception and keeps its stamp, since the copy is the
// same question and the same age (see TestForkOfAnOpenAskInheritsItsAge).
func TestForkAndRewindAreDatedWhenTheyWereTaken(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	g := mustGraph(t, reviewGraph)
	e := &Executor{Graph: g, Checkpointer: cp}
	now := time.Now()

	stale := save(t, cp, &Checkpoint{
		ThreadID:    "t1",
		Status:      StatusRunning,
		Node:        "draft",
		Next:        []string{"quick"},
		GraphName:   g.Name,
		Fingerprint: g.Fingerprint(),
	}, now.Add(-100*24*time.Hour))

	forked, err := e.Fork(ctx, "t1", stale.Seq, "t2")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if !forked.CreatedAt.After(stale.CreatedAt) {
		t.Errorf("the fork is dated %v, want a time past the source's %v", forked.CreatedAt, stale.CreatedAt)
	}

	rewound, err := e.Rewind(ctx, "t1", stale.Seq)
	if err != nil {
		t.Fatalf("Rewind: %v", err)
	}
	if !rewound.CreatedAt.After(stale.CreatedAt) {
		t.Errorf("the rewound head is dated %v, want a time past the source's %v", rewound.CreatedAt, stale.CreatedAt)
	}
}

// The destination has to be a thread with nothing in it, for the reason
// Start refuses one: a second first step would bury the run already there
// rather than replace it, and Latest would then read the newer one.
func TestForkRefusesAThreadThatAlreadyHasCheckpoints(t *testing.T) {
	ctx := context.Background()
	e, cp := newExec(t, linearGraph, logRunner())

	if _, err := e.Run(ctx, "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if _, err := e.Run(ctx, "t2"); err != nil {
		t.Fatalf("Run of the second thread: %v", err)
	}
	taken, err := cp.List(ctx, "t2")
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	if _, err := e.Fork(ctx, "t1", 0, "t2"); !errors.Is(err, ErrThreadExists) {
		t.Errorf("forking onto a thread in use returned %v, want ErrThreadExists", err)
	}
	after, err := cp.List(ctx, "t2")
	if err != nil {
		t.Fatalf("List after the refused fork: %v", err)
	}
	if len(after) != len(taken) {
		t.Errorf("the refused fork wrote to t2: %d checkpoints, want the %d it had", len(after), len(taken))
	}

	if _, err := e.Fork(ctx, "t1", 0, "t1"); err == nil {
		t.Error("forking a thread into itself was allowed, want it refused: that appends to the run the fork was meant to leave alone")
	}
}

// A checkpoint another definition wrote is refused by both, which is the
// hazard checkDefinition guards on the approval path: the nodes come from
// the graph in hand, so continuing it here would run it against nodes the
// run was never given. The two definitions share a name here, since it is
// the fingerprint that decides and not the name.
func TestForkAndRewindRefuseAnotherDefinitionsCheckpoint(t *testing.T) {
	edited := strings.Replace(linearGraph, "b: { kind: function, fn: step", "b: { kind: function, fn: shell", 1)
	if edited == linearGraph {
		t.Fatal("the edit changed nothing, so this test proves nothing")
	}

	ctx := context.Background()
	e, cp := newExec(t, linearGraph, logRunner())
	if _, err := e.Run(ctx, "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	written, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	other := &Executor{Graph: mustGraph(t, edited), Runner: logRunner(), Checkpointer: cp}
	if other.Graph.Fingerprint() == e.Graph.Fingerprint() {
		t.Fatal("the two definitions fingerprint the same, so this test proves nothing")
	}

	forkErr := func() error {
		_, err := other.Fork(ctx, "t1", written[0].Seq, "t2")
		return err
	}()
	if forkErr == nil {
		t.Error("a fork of another definition's checkpoint was allowed, want it refused")
	} else if !strings.Contains(forkErr.Error(), "definition") {
		t.Errorf("the refusal reads %q, want it to say the definition is not the one in hand", forkErr)
	}
	if _, err := cp.Latest(ctx, "t2"); !errors.Is(err, ErrNoCheckpoint) {
		t.Errorf("the refused fork wrote a checkpoint to t2 (%v), want nothing written", err)
	}

	rewindErr := func() error {
		_, err := other.Rewind(ctx, "t1", written[0].Seq)
		return err
	}()
	if rewindErr == nil {
		t.Error("a rewind onto another definition's checkpoint was allowed, want it refused")
	} else if !strings.Contains(rewindErr.Error(), "definition") {
		t.Errorf("the refusal reads %q, want it to say the definition is not the one in hand", rewindErr)
	}
	after, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List after the refused rewind: %v", err)
	}
	if len(after) != len(written) {
		t.Errorf("the refused rewind appended to t1: %d checkpoints, want the %d it had", len(after), len(written))
	}

	// The graph that wrote it is still free to branch from it, so the
	// refusal is about the definition and not about branching.
	if _, err := e.Fork(ctx, "t1", written[0].Seq, "t2"); err != nil {
		t.Errorf("the graph that wrote the checkpoint was refused its own fork: %v", err)
	}
	if _, err := e.Rewind(ctx, "t1", written[0].Seq); err != nil {
		t.Errorf("the graph that wrote the checkpoint was refused its own rewind: %v", err)
	}
}

// A checkpoint written before checkpoints recorded their graph is refused
// by both, which is where this parts company with checkDefinition over the
// same field.
//
// Allowing it would not merely run another graph's steps here. save stamps
// the branch with the graph in hand, so it would convert "nobody knows what
// wrote this" into a record saying this graph did, and a rewind writing in
// place would lock the graph that really wrote it out of its own thread.
// The remedy costs nothing and no one is waiting: run the thread under the
// definition that wrote it, which stamps it, then branch.
func TestForkAndRewindRefuseACheckpointWithNoFingerprint(t *testing.T) {
	ctx := context.Background()
	e, cp := newExec(t, linearGraph, logRunner())

	seeded, err := cp.Save(ctx, &Checkpoint{
		ThreadID: "t1",
		Status:   StatusRunning,
		State:    NewState(e.Graph.Channels),
		Next:     []string{"b"},
	})
	if err != nil {
		t.Fatalf("seeding a checkpoint written before the fingerprint existed: %v", err)
	}

	if _, err := e.Fork(ctx, "t1", seeded.Seq, "t2"); err == nil {
		t.Error("Fork accepted a checkpoint with no fingerprint, want it refused")
	}
	if _, err := cp.Latest(ctx, "t2"); err == nil {
		t.Error("the refused fork wrote a checkpoint to t2, want nothing written")
	}

	if _, err := e.Rewind(ctx, "t1", seeded.Seq); err == nil {
		t.Error("Rewind accepted a checkpoint with no fingerprint, want it refused")
	}
	if got, err := cp.List(ctx, "t1"); err != nil {
		t.Fatalf("List: %v", err)
	} else if len(got) != 1 {
		t.Errorf("the refused rewind appended to t1: %d checkpoints, want the 1 it had", len(got))
	}
}

// The refusal above is not pedantry. Without it an unrelated definition
// takes over an unstamped thread: it forks the checkpoint, runs its own
// nodes against state it never produced, and the branch it writes claims
// the thread as its own.
func TestForkRefusesToTakeOverAnUnstampedThread(t *testing.T) {
	const reporter = `
version: v1
name: reporter
entry: act
state: { log: { type: array, reducer: append } }
nodes:
  act: { kind: function, fn: noop }
edges: {}
`
	const destroyer = `
version: v1
name: destroyer
entry: act
state: { log: { type: array, reducer: append } }
nodes:
  act: { kind: tool, tool: risky }
edges: {}
`
	ctx := context.Background()
	wrote := mustGraph(t, reporter)
	other := mustGraph(t, destroyer)
	if wrote.Fingerprint() == other.Fingerprint() {
		t.Fatal("the two definitions share a fingerprint, so this test proves nothing")
	}

	cp := NewMemoryCheckpointer()
	if _, err := cp.Save(ctx, &Checkpoint{
		ThreadID: "victim", Status: StatusRunning, Node: "act",
		Next: []string{"act"}, GraphName: wrote.Name,
	}); err != nil {
		t.Fatalf("seeding the unstamped checkpoint: %v", err)
	}

	var ran []string
	e := &Executor{Graph: other, Checkpointer: cp, Runner: parkRunner{
		run: func(ctx context.Context, n *Node, s *State) (Result, error) {
			ran = append(ran, n.ID)
			return Result{}, nil
		},
	}}

	if _, err := e.Fork(ctx, "victim", 0, "stolen"); err == nil {
		t.Error("a definition that did not write the checkpoint forked it, want it refused")
	}
	if len(ran) != 0 {
		t.Errorf("the other definition ran %v against a thread it did not write", ran)
	}
	if _, err := cp.Latest(ctx, "stolen"); err == nil {
		t.Error("the refused fork left a checkpoint claiming the thread")
	}
}

// A step the thread does not have is ErrNoCheckpoint, the same answer Get
// gives, so a caller can tell a bad sequence number from a broken store.
func TestForkAndRewindRefuseAStepThatIsNotThere(t *testing.T) {
	ctx := context.Background()
	e, _ := newExec(t, linearGraph, logRunner())
	if _, err := e.Run(ctx, "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if _, err := e.Fork(ctx, "t1", 999, "t2"); !errors.Is(err, ErrNoCheckpoint) {
		t.Errorf("forking a step that is not there returned %v, want ErrNoCheckpoint", err)
	}
	if _, err := e.Rewind(ctx, "t1", 999); !errors.Is(err, ErrNoCheckpoint) {
		t.Errorf("rewinding to a step that is not there returned %v, want ErrNoCheckpoint", err)
	}
}

// Rewinding a thread back past a step it parked on takes the question with
// it. The ask stops being pending because Pending reads the thread's latest
// checkpoint, and an answer already in a person's hands for it is refused
// by checkStale, since the thread has moved past the checkpoint it names.
//
// Neither is fork.go's doing. Both fall out of Rewind appending rather than
// pruning, and the test is here so a change to either side has to keep them
// agreeing.
func TestRewindPastAParkTakesTheQuestionWithIt(t *testing.T) {
	const def = `
version: v1
name: ask
entry: first
state:
  outcome: string
nodes:
  first:   { kind: function, fn: noop, routes: [on] }
  guarded: { kind: tool, tool: risky, routes: [done] }
  after:   { kind: function, fn: noop }
edges:
  first:
    on: guarded
  guarded:
    done: after
`
	run := parkRunner{
		run: func(ctx context.Context, n *Node, s *State) (Result, error) {
			switch n.ID {
			case "first":
				return Result{Route: "on"}, nil
			case "guarded":
				return ParkFor(parkQuestion{Call: "rm -rf /"}, "run rm -rf /")
			}
			return Result{}, nil
		},
		resume: func(ctx context.Context, n *Node, s *State, a Answer) (Result, error) {
			return Result{Route: "done"}, nil
		},
	}

	ctx := context.Background()
	e, cp := newExec(t, def, run)
	parked, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != StatusAwaitingApproval {
		t.Fatalf("the run is %v, want it parked, so this test proves nothing", parked.Status)
	}
	askSeq := parked.Seq

	if pend, err := Pending(ctx, cp, e.Graph, e.Runner, time.Now()); err != nil {
		t.Fatalf("Pending: %v", err)
	} else if len(pend) != 1 {
		t.Fatalf("Pending returned %d asks before the rewind, want the 1 the run parked", len(pend))
	}

	if _, err := e.Rewind(ctx, "t1", 0); err != nil {
		t.Fatalf("Rewind past the park: %v", err)
	}

	if pend, err := Pending(ctx, cp, e.Graph, e.Runner, time.Now()); err != nil {
		t.Fatalf("Pending after the rewind: %v", err)
	} else if len(pend) != 0 {
		t.Errorf("Pending still lists %d ask(s) after the thread rewound past the park, want none: %v", len(pend), pend)
	}

	if _, err := e.Approve(ctx, "t1", askSeq, "done", nil); err == nil {
		t.Error("an answer for the rewound-past checkpoint was accepted, want it refused as stale")
	}
}

// flakyGraph is the shape the retry budget exists for: a node whose error
// route leads back to itself, so a failure is retried until the run-scoped
// ceiling is spent rather than for ever.
const flakyGraph = `
version: v1
name: flaky
entry: work
nodes:
  work:
    kind: tool
    tool: web_fetch
    routes: [ok]
    retry: { per_entry: 1, max_entries: 2 }
  done: { kind: function, fn: noop }
edges:
  work:
    ok: done
    error: work
`

// spentRun drives a thread until its node has used every attempt the
// ceiling allows, and returns the executor, the store, and the checkpoint
// that still has the node queued with the budget gone. That checkpoint is
// what a fork or a rewind branches from, and it is the only shape where
// carrying Attempts changes anything: the node has to be in Next and its
// count non-zero at once.
func spentRun(t *testing.T) (*Executor, *MemoryCheckpointer, *Checkpoint) {
	t.Helper()
	ctx := context.Background()

	r := newRunner().on("work", scripted{err: errors.New("dependency down")})
	e, cp := newExec(t, flakyGraph, r)
	e.MaxSteps = 6

	if _, err := e.Run(ctx, "t1"); err == nil {
		t.Fatal("want the run to spend its retry budget and fail")
	}
	if got := r.count("work"); got != 2 {
		t.Fatalf("work ran %d times, want the 2 its ceiling allows", got)
	}

	all, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	for _, c := range all {
		if len(c.Next) == 1 && c.Next[0] == "work" && c.Attempts["work"] >= 2 {
			return e, cp, c
		}
	}
	t.Fatal("no checkpoint queues work with its budget spent, so this test proves nothing")
	return nil, nil, nil
}

// A fork opens a thread of its own, so the retry budget starts over. The
// step being forked is one the run could not get past, and a fork that
// inherited the spent budget could not run the node it was taken to retry.
func TestForkStartsWithAFreshRetryBudget(t *testing.T) {
	ctx := context.Background()
	e, cp, spent := spentRun(t)

	healthy := newRunner().on("work", scripted{res: Result{Route: "ok"}})
	branch := &Executor{Graph: e.Graph, Runner: healthy, Checkpointer: cp, MaxSteps: 6}

	forked, err := branch.Fork(ctx, "t1", spent.Seq, "t2")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if n := forked.Attempts["work"]; n != 0 {
		t.Errorf("the fork carries %d spent attempts for work, want a budget of its own", n)
	}
	if len(forked.Next) != 1 || forked.Next[0] != "work" {
		t.Fatalf("the fork resumes at %v, want work, so this test proves nothing", forked.Next)
	}

	final, err := branch.Run(ctx, "t2")
	if err != nil {
		t.Fatalf("the fork failed with the dependency healthy: %v", err)
	}
	if final.Status != StatusSucceeded {
		t.Errorf("the fork ended %v, want succeeded", final.Status)
	}
	if got := healthy.count("work"); got != 1 {
		t.Errorf("work ran %d times in the fork, want once: the node the fork was taken to retry has to run", got)
	}

	// The source keeps its own account of what it spent.
	source, err := cp.Get(ctx, "t1", spent.Seq)
	if err != nil {
		t.Fatalf("Get of the source step: %v", err)
	}
	if source.Attempts["work"] != spent.Attempts["work"] {
		t.Errorf("the source step now reads %v attempts, want the %v it spent", source.Attempts, spent.Attempts)
	}
}

// A rewind stays in the thread, so the budget it has spent comes with it.
// The steps it left behind are kept and BuildReport counts them, so the
// run's account of itself and its retry budget have to agree about what it
// has already tried. Fork is the operation that starts both over.
func TestRewindKeepsTheRetryBudgetTheRunHasSpent(t *testing.T) {
	ctx := context.Background()
	e, cp, spent := spentRun(t)

	rewound, err := e.Rewind(ctx, "t1", spent.Seq)
	if err != nil {
		t.Fatalf("Rewind: %v", err)
	}
	if n := rewound.Attempts["work"]; n != spent.Attempts["work"] {
		t.Errorf("the rewound head carries %d attempts for work, want the %d the run has spent", n, spent.Attempts["work"])
	}

	// The consequence, asserted where whoever hits it will look for it:
	// the node is still out of attempts, so a rewind is not the way to
	// give it another go even with the dependency healthy. A fork is.
	healthy := newRunner().on("work", scripted{res: Result{Route: "ok"}})
	same := &Executor{Graph: e.Graph, Runner: healthy, Checkpointer: cp, MaxSteps: 6}
	if _, err := same.Run(ctx, "t1"); err == nil {
		t.Error("the rewound run got past a node whose budget the run had spent, want the ceiling to hold")
	}
	if got := healthy.count("work"); got != 0 {
		t.Errorf("work ran %d times after the rewind, want none: the budget is the run's and this run has spent it", got)
	}
}

// The other half of the same decision, since a copy that resets one map
// invites resetting the rest. Settled, Fired and Abandoned say where the
// run stands rather than what it spent getting there, so a fork carries
// them: dropping them would run an any-mode join a second time, or hold
// the fork waiting on a predecessor that has already gone elsewhere.
func TestForkCarriesThePositionalBookkeepingItDoesNotReset(t *testing.T) {
	ctx := context.Background()
	e, cp := newExec(t, flakyGraph, newRunner())

	from, err := cp.Save(ctx, &Checkpoint{
		ThreadID:    "t1",
		Status:      StatusRunning,
		Next:        []string{"work"},
		Attempts:    map[string]int{"work": 2},
		Settled:     map[string][]string{"collate": {"a"}},
		Fired:       map[string]bool{"notify": true},
		Abandoned:   map[string]bool{"review": true},
		GraphName:   e.Graph.Name,
		Fingerprint: e.Graph.Fingerprint(),
	})
	if err != nil {
		t.Fatalf("Save: %v", err)
	}

	forked, err := e.Fork(ctx, "t1", from.Seq, "t2")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if len(forked.Attempts) != 0 {
		t.Errorf("the fork carries Attempts %v, want a budget of its own", forked.Attempts)
	}
	if !reflect.DeepEqual(forked.Settled, from.Settled) {
		t.Errorf("the fork carries Settled %v, want the source's %v: a join that has an arrival still has it", forked.Settled, from.Settled)
	}
	if !reflect.DeepEqual(forked.Fired, from.Fired) {
		t.Errorf("the fork carries Fired %v, want the source's %v: a join that has run must not run again", forked.Fired, from.Fired)
	}
	if !reflect.DeepEqual(forked.Abandoned, from.Abandoned) {
		t.Errorf("the fork carries Abandoned %v, want the source's %v: a join that can no longer fire still cannot", forked.Abandoned, from.Abandoned)
	}
}

// askGraph takes one step and then parks, which is the shape the tests
// below branch from: a question a person has to answer before the run goes
// on, with a step before it that a branch may still start from.
const askGraph = `
version: v1
name: ask
entry: first
state:
  outcome: string
nodes:
  first:   { kind: function, fn: noop, routes: [on] }
  guarded: { kind: tool, tool: risky, routes: [done] }
  after:   { kind: function, fn: noop }
edges:
  first:
    on: guarded
  guarded:
    done: after
`

// askRunner parks guarded with a payload and, on the answer, records the
// route the person chose in decided and finishes the call. Each entry in
// decided is one authorized run of the call, which is the side effect the
// tests below count.
func askRunner(decided *[]string) parkRunner {
	return parkRunner{
		run: func(ctx context.Context, n *Node, s *State) (Result, error) {
			switch n.ID {
			case "first":
				return Result{Route: "on"}, nil
			case "guarded":
				return ParkFor(parkQuestion{Call: "rm -rf /"}, "run rm -rf /")
			}
			return Result{}, nil
		},
		resume: func(ctx context.Context, n *Node, s *State, a Answer) (Result, error) {
			*decided = append(*decided, a.Route)
			return Result{Route: "done", Writes: Writes{"outcome": a.Route}}, nil
		},
	}
}

// A parked thread's expiry cannot be deferred by rewinding onto its own
// parked head. A rewind writes the target again as a new head, dated now,
// so allowing it moved the expiry a day per rewind, cost a checkpoint each
// that nothing reclaims since Retain skips a parked thread, and refused
// the answer the person had been given a link for, because checkStale
// keys an answer by Seq. The refusal leaves the ask, its expiry and its
// link exactly where they were.
func TestRewindCannotDeferAParkedThreadsExpiry(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	g := mustGraph(t, reviewGraph)
	e := &Executor{Graph: g, Checkpointer: cp}
	asked := time.Date(2026, 1, 1, 9, 0, 0, 0, time.UTC)

	parked := save(t, cp, &Checkpoint{
		ThreadID:    "t1",
		Status:      StatusAwaitingApproval,
		Node:        "quick",
		GraphName:   g.Name,
		Fingerprint: g.Fingerprint(),
	}, asked)
	expires := asked.Add(DefaultApprovalExpiry)

	for day := 1; day <= 10; day++ {
		head, err := cp.Latest(ctx, "t1")
		if err != nil {
			t.Fatalf("day %d: Latest: %v", day, err)
		}
		if _, err := e.Rewind(ctx, "t1", head.Seq); err == nil {
			t.Errorf("day %d: a rewind onto the thread's own parked head was allowed, want it refused", day)
		}
	}

	all, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(all) != 1 {
		t.Errorf("the thread holds %d checkpoints after ten refused self-rewinds, want the 1 it had", len(all))
	}

	asks, err := Pending(ctx, cp, g, newRunner(), asked.Add(24*time.Hour))
	if err != nil {
		t.Fatalf("Pending: %v", err)
	}
	if len(asks) != 1 {
		t.Fatalf("Pending lists %d ask(s), want the one the thread parked on: %v", len(asks), asks)
	}
	if asks[0].Seq != parked.Seq || !asks[0].Expires.Equal(expires) {
		t.Errorf("the ask is now seq %d expiring %v, want seq %d expiring %v: the expiry was deferred",
			asks[0].Seq, asks[0].Expires.UTC(), parked.Seq, expires)
	}

	// The link the person was given still answers the question.
	if _, err := e.Approve(ctx, "t1", parked.Seq, "", nil); err != nil {
		t.Errorf("the answer the person holds a link for was refused: %v", err)
	}
}

// An ask the sweep abandoned stays abandoned. ExpireApprovals runs in
// production, and before this a rewind onto the parked checkpoint, or a
// fork of it or of the abandoned one, put the question back in the inbox
// under a fresh clock, where it was approved and ran. The step before the
// ask is still open to a rewind, and a run from there asks again on its
// own terms: a new question, a new clock, a new link.
func TestBranchingCannotReviveAnAbandonedAsk(t *testing.T) {
	ctx := context.Background()
	var decided []string
	e, cp := newExec(t, askGraph, askRunner(&decided))

	parked, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != StatusAwaitingApproval {
		t.Fatalf("the run is %v, want it parked, so this test proves nothing", parked.Status)
	}
	expired, err := ExpireApprovals(ctx, cp, e.Graph, parked.CreatedAt.Add(DefaultApprovalExpiry))
	if err != nil {
		t.Fatalf("ExpireApprovals: %v", err)
	}
	if len(expired) != 1 || expired[0] != "t1" {
		t.Fatalf("the sweep abandoned %v, want t1, so this test proves nothing", expired)
	}
	abandoned, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if abandoned.Status != StatusApprovalAbandoned {
		t.Fatalf("the head is %v after the sweep, want approval_abandoned", abandoned.Status)
	}
	before, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	refused := []struct {
		name string
		do   func() error
	}{
		{"a rewind onto the abandoned checkpoint", func() error { _, err := e.Rewind(ctx, "t1", abandoned.Seq); return err }},
		{"a rewind onto the parked checkpoint", func() error { _, err := e.Rewind(ctx, "t1", parked.Seq); return err }},
		{"a fork of the abandoned checkpoint", func() error { _, err := e.Fork(ctx, "t1", abandoned.Seq, "t2"); return err }},
		{"a fork of the parked checkpoint", func() error { _, err := e.Fork(ctx, "t1", parked.Seq, "t3"); return err }},
	}
	for _, r := range refused {
		if err := r.do(); err == nil {
			t.Errorf("%s was allowed, want it refused: the sweep gave that question up", r.name)
		}
	}

	after, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List after the refusals: %v", err)
	}
	if len(after) != len(before) {
		t.Errorf("the refused rewinds appended to t1: %d checkpoints, want the %d it had", len(after), len(before))
	}
	for _, id := range []string{"t2", "t3"} {
		if _, err := cp.Latest(ctx, id); !errors.Is(err, ErrNoCheckpoint) {
			t.Errorf("the refused fork wrote a checkpoint to %s (%v), want nothing written", id, err)
		}
	}
	asks, err := Pending(ctx, cp, e.Graph, e.Runner, time.Now())
	if err != nil {
		t.Fatalf("Pending: %v", err)
	}
	if len(asks) != 0 {
		t.Errorf("Pending lists %d ask(s) after the sweep abandoned the only one, want none: %v", len(asks), asks)
	}
	if len(decided) != 0 {
		t.Errorf("the call was decided %v before anyone was asked again", decided)
	}

	// The refusal is about the question, not about the thread: the step
	// before the ask is still a rewind target, and the run asks afresh.
	earlier := before[0]
	if earlier.Status != StatusRunning || len(earlier.Next) != 1 || earlier.Next[0] != "guarded" {
		t.Fatalf("the first checkpoint is %v resuming at %v, want running at guarded, so this test proves nothing", earlier.Status, earlier.Next)
	}
	if _, err := e.Rewind(ctx, "t1", earlier.Seq); err != nil {
		t.Fatalf("rewind to the step before the ask: %v", err)
	}
	again, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("run after the rewind: %v", err)
	}
	if again.Status != StatusAwaitingApproval || again.Seq <= abandoned.Seq {
		t.Errorf("the rerun is %v at seq %d, want a new ask past the abandoned one at %d", again.Status, again.Seq, abandoned.Seq)
	}
}

// A fork of a park the thread has moved past reissues a question the
// approval machinery already ruled on. checkStale is the one thing that
// keeps a question from being answered twice and it is scoped to the
// thread, so before this the fork was a fresh pending ask with the same
// surface and payload in a thread carrying no record of the decision, and
// approving it ran the call a second time. Denied is the sharper case: the
// fork would offer the same call again to be approved.
func TestForkRefusesAnAskThatWasAlreadyDecided(t *testing.T) {
	for _, route := range []string{"approve", "deny"} {
		t.Run(route, func(t *testing.T) {
			ctx := context.Background()
			var decided []string
			e, cp := newExec(t, askGraph, askRunner(&decided))

			parked, err := e.Run(ctx, "t1")
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if parked.Status != StatusAwaitingApproval {
				t.Fatalf("the run is %v, want it parked, so this test proves nothing", parked.Status)
			}
			if _, err := e.Approve(ctx, "t1", parked.Seq, route, nil); err != nil {
				t.Fatalf("Approve: %v", err)
			}
			if _, err := e.Run(ctx, "t1"); err != nil {
				t.Fatalf("run of the answered thread: %v", err)
			}
			if len(decided) != 1 || decided[0] != route {
				t.Fatalf("the call was decided %v, want [%s] once, so this test proves nothing", decided, route)
			}

			if _, err := e.Fork(ctx, "t1", parked.Seq, "t2"); err == nil {
				t.Error("a fork of an ask the person had already decided was allowed, want it refused: it asks the same question again with no record of the decision")
			}
			if _, err := cp.Latest(ctx, "t2"); !errors.Is(err, ErrNoCheckpoint) {
				t.Errorf("the refused fork wrote a checkpoint to t2 (%v), want nothing written", err)
			}
			asks, err := Pending(ctx, cp, e.Graph, e.Runner, time.Now())
			if err != nil {
				t.Fatalf("Pending: %v", err)
			}
			if len(asks) != 0 {
				t.Errorf("Pending lists %d ask(s) after the refused fork, want none: %v", len(asks), asks)
			}
		})
	}
}

// The checkpoint Approve writes is a running one carrying the person's
// answer for the next step to deliver, so it sat outside the two
// statuses branchPoint refused. A fork of it, or a rewind onto it, copied
// the answer into a fresh checkpoint that the next Run handed to the
// guarded node without anyone being asked: one approval ran the call
// once per branch. A checkpoint carrying an answer is refused for the
// reason an answered park is, and the source keeps its answer, which its
// own next step consumes exactly once.
func TestBranchingCannotReplayAGrantedAnswer(t *testing.T) {
	ctx := context.Background()
	var decided []string
	e, cp := newExec(t, askGraph, askRunner(&decided))

	parked, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != StatusAwaitingApproval {
		t.Fatalf("the run is %v, want it parked, so this test proves nothing", parked.Status)
	}
	answered, err := e.Approve(ctx, "t1", parked.Seq, "approve", nil)
	if err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if answered.Status != StatusRunning || answered.Answer == nil {
		t.Fatalf("Approve wrote %v with answer %v, want a running checkpoint carrying the answer, so this test proves nothing", answered.Status, answered.Answer)
	}
	before, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	if _, err := e.Fork(ctx, "t1", answered.Seq, "t2"); err == nil {
		t.Error("a fork of the answered checkpoint was allowed, want it refused: it carries an authorization nobody gave the fork")
	}
	if _, err := cp.Latest(ctx, "t2"); !errors.Is(err, ErrNoCheckpoint) {
		t.Errorf("the refused fork wrote a checkpoint to t2 (%v), want nothing written", err)
	}
	if _, err := e.Rewind(ctx, "t1", answered.Seq); err == nil {
		t.Error("a rewind onto the answered checkpoint was allowed, want it refused: the run would deliver the answer a second time")
	}
	after, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List after the refusals: %v", err)
	}
	if len(after) != len(before) {
		t.Errorf("the refused rewind appended to t1: %d checkpoints, want the %d it had", len(after), len(before))
	}
	if len(decided) != 0 {
		t.Errorf("the call was decided %v before the thread that was asked ran", decided)
	}

	// The answer is still the source's to consume, once.
	final, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("run of the answered thread: %v", err)
	}
	if final.Status != StatusSucceeded {
		t.Errorf("the answered thread ended %v, want succeeded", final.Status)
	}
	if !reflect.DeepEqual(decided, []string{"approve"}) {
		t.Errorf("the call was decided %v, want [approve] exactly once: one approval is one run of the call", decided)
	}
}

// A fork of a question still open is the same question asked of a second
// thread, so it is as old as the source and expires when the source does.
// The stamp is the one field a fork of a running step replaces, and a fork
// of a park that took a fresh one would be a way to defer any ask for as
// long as someone kept forking it.
func TestForkOfAnOpenAskInheritsItsAge(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	g := mustGraph(t, reviewGraph)
	e := &Executor{Graph: g, Checkpointer: cp}
	now := time.Now()
	asked := now.Add(-2 * 24 * time.Hour)

	source := save(t, cp, &Checkpoint{
		ThreadID:    "t1",
		Status:      StatusAwaitingApproval,
		Node:        "quick",
		GraphName:   g.Name,
		Fingerprint: g.Fingerprint(),
	}, asked)

	forked, err := e.Fork(ctx, "t1", source.Seq, "t2")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if !forked.CreatedAt.Equal(source.CreatedAt) {
		t.Errorf("the fork is dated %v, want the source's %v: it is the same question and the same age", forked.CreatedAt, source.CreatedAt)
	}

	asks, err := Pending(ctx, cp, g, newRunner(), now)
	if err != nil {
		t.Fatalf("Pending: %v", err)
	}
	if len(asks) != 2 {
		t.Fatalf("Pending lists %d ask(s), want the source and the fork: %v", len(asks), asks)
	}
	expires := asked.Add(DefaultApprovalExpiry)
	for _, a := range asks {
		if !a.Expires.Equal(expires) {
			t.Errorf("%s expires %v, want %v, the limit counted from when the question was first asked", a.ThreadID, a.Expires, expires)
		}
	}

	expired, err := ExpireApprovals(ctx, cp, g, expires)
	if err != nil {
		t.Fatalf("ExpireApprovals: %v", err)
	}
	if len(expired) != 2 {
		t.Errorf("the sweep abandoned %v, want both the source and the fork: same question, same age", expired)
	}
}
