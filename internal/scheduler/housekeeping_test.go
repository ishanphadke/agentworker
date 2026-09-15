package scheduler

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// graphA parks on a review step and keeps everything on failure, the
// default. graphB is a different definition whose review node shares
// graphA's node name, which is the collision a sweep reading the wrong
// graph would be fooled by. graphC is graphA under the one retention
// choice that prunes a failure.
const graphA = `
version: v1
name: alpha
entry: draft
nodes:
  draft: { kind: function, fn: write, routes: [review] }
  review: { kind: human, prompt: Approve? }
edges:
  draft:
    review: review
`

const graphB = `
version: v1
name: beta
entry: draft
nodes:
  draft: { kind: function, fn: write, routes: [review] }
  review: { kind: human, prompt: Still fine?, expires: never }
edges:
  draft:
    review: review
`

const graphC = graphA + `
retention:
  on_failure: report_only
`

// loader serves definitions by path from memory, and counts loads so a
// test can show they happen on every run.
type loader struct {
	defs  map[string]string
	loads int
}

func (l *loader) load(path string) (*engine.Graph, error) {
	l.loads++
	def, ok := l.defs[path]
	if !ok {
		return nil, errors.New("no such definition")
	}
	return engine.Load([]byte(def), nil)
}

// spanStore records the cutoff it was asked to expire before.
type spanStore struct {
	calls  int
	before time.Time
	n      int
	err    error
}

func (s *spanStore) Expire(_ context.Context, before time.Time) (int, error) {
	s.calls++
	s.before = before
	return s.n, s.err
}

func save(t *testing.T, cp engine.Checkpointer, c *engine.Checkpoint, at time.Time) {
	t.Helper()
	c.CreatedAt = at
	if _, err := cp.Save(context.Background(), c); err != nil {
		t.Fatalf("Save: %v", err)
	}
}

func count(t *testing.T, cp engine.Checkpointer, thread string) int {
	t.Helper()
	saved, err := cp.List(context.Background(), thread)
	if err != nil {
		t.Fatalf("List(%s): %v", thread, err)
	}
	return len(saved)
}

func status(t *testing.T, cp engine.Checkpointer, thread string) engine.RunStatus {
	t.Helper()
	latest, err := cp.Latest(context.Background(), thread)
	if err != nil {
		t.Fatalf("Latest(%s): %v", thread, err)
	}
	return latest.Status
}

func mustLoad(t *testing.T, def string) *engine.Graph {
	t.Helper()
	g, err := engine.Load([]byte(def), nil)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

// The acceptance for retention: the fingerprint filter stops a sweep under
// graph B from touching graph A. Graph A ran a thread to success and the
// scheduler holds only B, so the pass under B leaves A's four checkpoints
// where they are. Holding A, the same pass prunes them to the last, which
// is how leaving another graph's threads alone has not switched retention
// off.
func TestHousekeepingRetainsOnlyUnderTheGraphThatRanTheThread(t *testing.T) {
	cp := engine.NewMemoryCheckpointer()
	a := mustLoad(t, graphA)
	now := time.Now()
	for i := 0; i < 3; i++ {
		save(t, cp, &engine.Checkpoint{ThreadID: "t1", Status: engine.StatusRunning, GraphName: a.Name, Fingerprint: a.Fingerprint()}, now.Add(time.Duration(i-4)*time.Second))
	}
	save(t, cp, &engine.Checkpoint{ThreadID: "t1", Status: engine.StatusSucceeded, GraphName: a.Name, Fingerprint: a.Fingerprint()}, now.Add(-time.Second))

	l := &loader{defs: map[string]string{"a.yaml": graphA, "b.yaml": graphB}}
	var log bytes.Buffer
	h := &Housekeeping{Checkpoints: cp, Definitions: []string{"b.yaml"}, Load: l.load, Now: func() time.Time { return now }, Log: &log}
	if err := h.Run(context.Background()); err != nil {
		t.Fatalf("Run under beta: %v", err)
	}
	if got := count(t, cp, "t1"); got != 4 {
		t.Errorf("a sweep under %q left alpha's thread with %d checkpoints, want all 4", "beta", got)
	}
	if log.Len() != 0 {
		t.Errorf("a sweep that changed nothing wrote:\n%s", log.String())
	}

	h.Definitions = []string{"a.yaml"}
	if err := h.Run(context.Background()); err != nil {
		t.Fatalf("Run under alpha: %v", err)
	}
	if got := count(t, cp, "t1"); got != 1 {
		t.Errorf("a sweep under alpha left its own thread with %d checkpoints, want the last one", got)
	}
	if !strings.Contains(log.String(), `pruned 3 checkpoints from 1 finished threads of "alpha"`) {
		t.Errorf("the log does not report the prune:\n%s", log.String())
	}
}

// The approval sweep is graph-aware the same way: a thread alpha parked
// four days ago is abandoned by a pass holding alpha and left waiting by
// one holding only beta, whose review node of the same name says never.
func TestHousekeepingExpiresApprovalsOnlyUnderTheirGraph(t *testing.T) {
	cp := engine.NewMemoryCheckpointer()
	a := mustLoad(t, graphA)
	now := time.Now()
	save(t, cp, &engine.Checkpoint{ThreadID: "parked", Status: engine.StatusAwaitingApproval, Node: "review", GraphName: a.Name, Fingerprint: a.Fingerprint()}, now.Add(-4*24*time.Hour))

	l := &loader{defs: map[string]string{"a.yaml": graphA, "b.yaml": graphB}}
	h := &Housekeeping{Checkpoints: cp, Definitions: []string{"b.yaml"}, Load: l.load, Now: func() time.Time { return now }}
	if err := h.Run(context.Background()); err != nil {
		t.Fatalf("Run under beta: %v", err)
	}
	if got := status(t, cp, "parked"); got != engine.StatusAwaitingApproval {
		t.Errorf("a sweep under beta left alpha's parked thread %v, want still awaiting_approval", got)
	}

	var log bytes.Buffer
	h.Definitions = []string{"a.yaml"}
	h.Log = &log
	if err := h.Run(context.Background()); err != nil {
		t.Fatalf("Run under alpha: %v", err)
	}
	if got := status(t, cp, "parked"); got != engine.StatusApprovalAbandoned {
		t.Errorf("a sweep under alpha left its own stale thread %v, want approval_abandoned", got)
	}
	if !strings.Contains(log.String(), `abandoned parked threads of "alpha" past their approval expiry: parked`) {
		t.Errorf("the log does not report the abandonment:\n%s", log.String())
	}
}

// The order within a graph is load-bearing: the approval sweep runs before
// retention, so a thread abandoned this pass is retained under its
// graph's failure policy in the same pass. Under report_only for failures
// the abandoned thread ends the pass with one checkpoint, still there,
// since its lifetime is counted from the abandonment. A week on it is
// gone.
func TestHousekeepingAbandonsThenRetainsThenExpires(t *testing.T) {
	cp := engine.NewMemoryCheckpointer()
	c := mustLoad(t, graphC)
	now := time.Now()
	parked := now.Add(-10 * 24 * time.Hour)
	for i := 0; i < 3; i++ {
		save(t, cp, &engine.Checkpoint{ThreadID: "t1", Status: engine.StatusRunning, GraphName: c.Name, Fingerprint: c.Fingerprint()}, parked.Add(time.Duration(i-3)*time.Second))
	}
	save(t, cp, &engine.Checkpoint{ThreadID: "t1", Status: engine.StatusAwaitingApproval, Node: "review", GraphName: c.Name, Fingerprint: c.Fingerprint()}, parked)

	l := &loader{defs: map[string]string{"c.yaml": graphC}}
	h := &Housekeeping{Checkpoints: cp, Definitions: []string{"c.yaml"}, Load: l.load, CheckpointTTL: engine.DefaultFailureExpiry, Now: func() time.Time { return now }}
	if err := h.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := status(t, cp, "t1"); got != engine.StatusApprovalAbandoned {
		t.Fatalf("thread is %v, want approval_abandoned", got)
	}
	if got := count(t, cp, "t1"); got != 1 {
		t.Errorf("the abandoned thread holds %d checkpoints, want 1: abandoned first, then retained under report_only, not yet expired", got)
	}

	// A week on, the abandoned failure is past its lifetime and goes.
	h.Now = func() time.Time { return now.Add(engine.DefaultFailureExpiry) }
	if err := h.Run(context.Background()); err != nil {
		t.Fatalf("second Run: %v", err)
	}
	if got := count(t, cp, "t1"); got != 0 {
		t.Errorf("a week after abandonment the thread holds %d checkpoints, want none", got)
	}
}

// The acceptance for the lifetime sweep: it removes what the doc comment
// claims, a failed run past its lifetime, and nothing else. A fresh
// failure, an old success and an old running thread all stay, and a
// lifetime of zero removes nothing however old the failure.
func TestHousekeepingExpiresOnlyAgedFailures(t *testing.T) {
	cp := engine.NewMemoryCheckpointer()
	now := time.Now()
	longAgo := now.Add(-30 * 24 * time.Hour)
	save(t, cp, &engine.Checkpoint{ThreadID: "old-failure", Status: engine.StatusFailed}, longAgo)
	save(t, cp, &engine.Checkpoint{ThreadID: "new-failure", Status: engine.StatusFailed}, now.Add(-time.Hour))
	save(t, cp, &engine.Checkpoint{ThreadID: "old-success", Status: engine.StatusSucceeded}, longAgo)
	save(t, cp, &engine.Checkpoint{ThreadID: "old-running", Status: engine.StatusRunning}, longAgo)

	var log bytes.Buffer
	h := &Housekeeping{Checkpoints: cp, Load: func(string) (*engine.Graph, error) { return nil, nil }, Now: func() time.Time { return now }, Log: &log}

	if err := h.Run(context.Background()); err != nil {
		t.Fatalf("Run with no lifetime: %v", err)
	}
	if threads, _ := cp.Threads(context.Background()); len(threads) != 4 {
		t.Fatalf("a lifetime of never left %d threads, want all 4", len(threads))
	}

	h.CheckpointTTL = engine.DefaultFailureExpiry
	if err := h.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	threads, _ := cp.Threads(context.Background())
	if strings.Join(threads, ",") != "new-failure,old-running,old-success" {
		t.Errorf("threads after the sweep = %v, want only old-failure gone", threads)
	}
	if !strings.Contains(log.String(), "deleted the checkpoints of 1 failed threads older than 168h0m0s: old-failure") {
		t.Errorf("the log does not report the deletion:\n%s", log.String())
	}
}

// Spans expire before now minus their lifetime, and only when a store and
// a lifetime are both given.
func TestHousekeepingExpiresSpansByLifetime(t *testing.T) {
	cp := engine.NewMemoryCheckpointer()
	now := time.Now()
	spans := &spanStore{n: 12}
	var log bytes.Buffer
	h := &Housekeeping{Checkpoints: cp, Spans: spans, Now: func() time.Time { return now }, Log: &log}

	if err := h.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if spans.calls != 0 {
		t.Errorf("a lifetime of never expired spans %d times, want 0", spans.calls)
	}

	h.SpanTTL = 30 * 24 * time.Hour
	if err := h.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if spans.calls != 1 || !spans.before.Equal(now.Add(-30*24*time.Hour)) {
		t.Errorf("Expire called %d times before %v, want once before now minus 30d", spans.calls, spans.before)
	}
	if !strings.Contains(log.String(), "deleted 12 spans older than 720h0m0s") {
		t.Errorf("the log does not report the deletion:\n%s", log.String())
	}

	h.Spans = nil
	if err := h.Run(context.Background()); err != nil {
		t.Fatalf("Run with no span store: %v", err)
	}
}

// A definition that does not load is skipped and reported, and the rest
// of the pass still runs: the other graph is swept and the lifetime sweep
// happens. Definitions are read on every run, not once.
func TestHousekeepingSkipsADefinitionThatDoesNotLoadAndSweepsTheRest(t *testing.T) {
	cp := engine.NewMemoryCheckpointer()
	a := mustLoad(t, graphA)
	now := time.Now()
	save(t, cp, &engine.Checkpoint{ThreadID: "parked", Status: engine.StatusAwaitingApproval, Node: "review", GraphName: a.Name, Fingerprint: a.Fingerprint()}, now.Add(-4*24*time.Hour))
	save(t, cp, &engine.Checkpoint{ThreadID: "failed", Status: engine.StatusFailed}, now.Add(-30*24*time.Hour))

	l := &loader{defs: map[string]string{"a.yaml": graphA}}
	spans := &spanStore{err: errors.New("disk gone")}
	h := &Housekeeping{
		Checkpoints:   cp,
		Spans:         spans,
		Definitions:   []string{"missing.yaml", "a.yaml"},
		Load:          l.load,
		CheckpointTTL: engine.DefaultFailureExpiry,
		SpanTTL:       time.Hour,
		Now:           func() time.Time { return now },
	}
	err := h.Run(context.Background())
	if err == nil {
		t.Fatal("Run reported no error for a definition that did not load and a span store that failed")
	}
	for _, want := range []string{"missing.yaml did not load", "expiring spans: disk gone"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error = %q, want it to mention %q", err, want)
		}
	}
	if got := status(t, cp, "parked"); got != engine.StatusApprovalAbandoned {
		t.Errorf("alpha's stale thread is %v, want it abandoned despite the other definition failing", got)
	}
	if threads, _ := cp.Threads(context.Background()); strings.Join(threads, ",") != "parked" {
		t.Errorf("threads = %v, want the aged failure expired despite the errors", threads)
	}
	if l.loads != 2 {
		t.Errorf("Load was called %d times, want once per definition", l.loads)
	}

	if err := h.Run(context.Background()); err == nil {
		t.Fatal("second Run: want the same errors")
	}
	if l.loads != 4 {
		t.Errorf("Load was called %d times over two runs, want definitions read afresh each run", l.loads)
	}
}

// Job is the housekeeping as the scheduler sees it: the reserved name and
// the hourly interval.
func TestHousekeepingJob(t *testing.T) {
	j := (&Housekeeping{}).Job()
	if j.Name != HousekeepingJob || j.Trigger != (Interval{Every: HousekeepingEvery}) || j.Run == nil {
		t.Errorf("Job = %+v", j)
	}
}

// The lifetime's boundary: a failure exactly CheckpointTTL old has
// reached the age at which looking is over and goes, and one a second
// younger stays. ExpireFailures and this package both say "or older",
// and this holds them to it.
func TestHousekeepingExpiresAFailureExactlyAtItsLifetime(t *testing.T) {
	cp := engine.NewMemoryCheckpointer()
	now := time.Now()
	save(t, cp, &engine.Checkpoint{ThreadID: "at-the-lifetime", Status: engine.StatusFailed}, now.Add(-engine.DefaultFailureExpiry))
	save(t, cp, &engine.Checkpoint{ThreadID: "a-second-inside", Status: engine.StatusFailed}, now.Add(-engine.DefaultFailureExpiry+time.Second))

	h := &Housekeeping{Checkpoints: cp, CheckpointTTL: engine.DefaultFailureExpiry, Now: func() time.Time { return now }}
	if err := h.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	threads, _ := cp.Threads(context.Background())
	if strings.Join(threads, ",") != "a-second-inside" {
		t.Errorf("threads after the sweep = %v, want only the failure exactly at its lifetime gone", threads)
	}
}

// A memory run branch is deleted by the completion that merges or
// discards it, and nothing deletes one whose completion never ran. The
// sweep is the only thing that ever will, so it runs here, with the
// thread list this pass read: a branch belonging to a thread the store
// still knows is kept, whatever state that thread is in.
func TestHousekeepingSweepsMemoryRunBranchesNoThreadClaims(t *testing.T) {
	cp := engine.NewMemoryCheckpointer()
	now := time.Now()
	a := mustLoad(t, graphA)
	save(t, cp, &engine.Checkpoint{ThreadID: "alive", Status: engine.StatusRunning, GraphName: a.Name, Fingerprint: a.Fingerprint()}, now.Add(-time.Hour))

	var got []string
	var log bytes.Buffer
	h := &Housekeeping{
		Checkpoints: cp,
		Now:         func() time.Time { return now },
		Log:         &log,
		Memory: func(_ context.Context, threads []string) ([]string, error) {
			got = append([]string(nil), threads...)
			return []string{"runs/notes/abc-dreaming-dead"}, nil
		},
	}
	if err := h.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(got) != 1 || got[0] != "alive" {
		t.Errorf("the sweep was given threads %v, want the ones the store holds", got)
	}
	if !strings.Contains(log.String(), "runs/notes/abc-dreaming-dead") {
		t.Errorf("the log does not name the branch it discarded:\n%s", log.String())
	}
}

// A sweep that failed is reported and the rest of the pass still runs,
// the way every other sweep here is treated, and a pass that could not
// read its threads does not sweep at all: without the list there is
// nothing to tell an orphan from a live run's branch, and guessing
// would delete the only copy of what a running thread wrote.
func TestHousekeepingSkipsTheMemorySweepWithoutAThreadList(t *testing.T) {
	var log bytes.Buffer
	called := false
	h := &Housekeeping{
		Checkpoints: brokenThreads{engine.NewMemoryCheckpointer()},
		Spans:       &spanStore{},
		SpanTTL:     time.Hour,
		Log:         &log,
		Memory: func(context.Context, []string) ([]string, error) {
			called = true
			return nil, nil
		},
	}
	err := h.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "listing threads") {
		t.Fatalf("Run err = %v, want the thread listing reported", err)
	}
	if called {
		t.Error("the memory sweep ran with no thread list, and would have had to guess")
	}

	// A sweep that fails is reported and the other sweeps still run.
	spans := &spanStore{n: 2}
	log.Reset()
	h = &Housekeeping{
		Checkpoints: engine.NewMemoryCheckpointer(),
		Spans:       spans,
		SpanTTL:     time.Hour,
		Log:         &log,
		Memory: func(context.Context, []string) ([]string, error) {
			return nil, errors.New("the memory store will not open")
		},
	}
	err = h.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "the memory store will not open") {
		t.Fatalf("Run err = %v, want the sweep's failure reported", err)
	}
	if spans.calls != 1 {
		t.Errorf("the span sweep ran %d times, want it to run despite the memory sweep failing", spans.calls)
	}
}

// brokenThreads is a checkpoint store whose thread listing fails.
type brokenThreads struct{ engine.Checkpointer }

func (brokenThreads) Threads(context.Context) ([]string, error) {
	return nil, errors.New("the checkpoint store is closed")
}
