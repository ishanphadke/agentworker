package engine

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/textlimit"
)

// reviewLoop is a node whose error route goes to a person, who can send
// the run back to it. It is where a run stops between a failure and the
// retry of it, which is what forks, rewinds and restarts need.
const reviewLoop = `
version: v1
name: review-loop
entry: work
nodes:
  work:
    kind: tool
    tool: web_fetch
    routes: [next]
    retry: { max_entries: 3 }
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

// runToPark runs the thread until it parks, failing the test otherwise.
func runToPark(t *testing.T, e *Executor, thread string) *Checkpoint {
	t.Helper()
	parked, err := e.Run(context.Background(), thread)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != StatusAwaitingApproval {
		t.Fatalf("run stopped at %v, want it parked", parked.Status)
	}
	return parked
}

func approve(t *testing.T, e *Executor, thread string, at int) {
	t.Helper()
	if _, err := e.Approve(context.Background(), thread, at, "again", nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}
}

// A thread run without Start writes its first step at seq 0, and a failure
// there is recorded like any other. The checkpoint walk this record
// replaced could not tell that step from a fork's first checkpoint.
func TestPreviousAttemptAfterAFirstStepFailureWithoutStart(t *testing.T) {
	r := newPriorRunner(map[string]int{"work": 1}, map[string][]string{"work": {"next"}})
	e, _ := newExec(t, reviewLoop, r)
	parked := runToPark(t, e, "t1")
	approve(t, e, "t1", parked.Seq)
	if _, err := e.Run(context.Background(), "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	want := prior{node: "work", attempt: 2, ok: true, prev: 1, entry: 0, err: "work failure 1"}
	if got := r.seen[1]; got != want {
		t.Errorf("the retry saw %v, want %v", got, want)
	}
}

// A fork starts with a budget and a span session of its own, so it starts
// with no failure to remember: its next attempt is its first.
func TestForkClearsTheFailureRecord(t *testing.T) {
	ctx := context.Background()
	r := newPriorRunner(map[string]int{"work": 1}, map[string][]string{"work": {"next"}})
	e, _ := newExec(t, reviewLoop, r)
	if _, err := e.Start(ctx, "t1", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	parked := runToPark(t, e, "t1")
	if _, ok := parked.Failures["work"]; !ok {
		t.Fatalf("the park after work failed records no failure: %+v", parked.Failures)
	}
	forked, err := e.Fork(ctx, "t1", parked.Seq, "t2")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if len(forked.Failures) != 0 {
		t.Errorf("the fork carries failures %+v, want none", forked.Failures)
	}
	approve(t, e, "t2", forked.Seq)
	if _, err := e.Run(ctx, "t2"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := r.seen[1]; got.ok || got.attempt != 1 {
		t.Errorf("the fork's first attempt saw %v, want attempt 1 with no previous attempt", got)
	}
}

// A rewind restores the target's record along with its count, so the
// attempt that runs next is told about the failure that attempt number
// follows in the history it shares with the target, and never about one
// on the branch it left. That holds rewinding back past a later failure
// and rewinding forward onto a branch that had counted more.
func TestRewindRestoresTheTargetsFailureRecord(t *testing.T) {
	ctx := context.Background()
	r := newPriorRunner(map[string]int{"work": 10}, nil)
	e, _ := newExec(t, reviewLoop, r)
	if _, err := e.Start(ctx, "t1", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	first := runToPark(t, e, "t1")
	approve(t, e, "t1", first.Seq)
	second := runToPark(t, e, "t1")
	if got := second.Failures["work"]; got.Attempt != 2 {
		t.Fatalf("after the second failure the record is %+v, want attempt 2", got)
	}

	// Back to the step that recorded the first failure: the park's
	// predecessor, since a rewind onto an open park is refused.
	back, err := e.Rewind(ctx, "t1", first.Seq-1)
	if err != nil {
		t.Fatalf("Rewind: %v", err)
	}
	if got, want := back.Failures["work"], (Failure{Attempt: 1, Entry: 1, Error: "work failure 1"}); got != want {
		t.Errorf("rewinding past the second failure left record %+v, want the target's %+v", got, want)
	}
	again := runToPark(t, e, "t1")
	approve(t, e, "t1", again.Seq)
	runToPark(t, e, "t1")
	if got, want := r.seen[len(r.seen)-1], (prior{node: "work", attempt: 2, ok: true, prev: 1, entry: 1, err: "work failure 1"}); got != want {
		t.Errorf("after rewinding past the second failure, the retry saw %v, want %v", got, want)
	}

	// Forward onto the abandoned branch, which had counted two failures.
	ahead, err := e.Rewind(ctx, "t1", second.Seq-1)
	if err != nil {
		t.Fatalf("Rewind: %v", err)
	}
	if got := ahead.Failures["work"]; got.Attempt != 2 || got.Error != "work failure 2" {
		t.Errorf("rewinding onto the branch with two failures left record %+v, want attempt 2's", got)
	}
}

// parkingRunner fails work's first fail calls, parks zask on its first
// call, and records what PreviousAttempt reported to every Run.
type parkingRunner struct {
	priorRunner
	parked bool
}

func (r *parkingRunner) Run(ctx context.Context, n *Node, s *State) (Result, error) {
	if n.ID == "zask" && !r.parked {
		r.parked = true
		return Result{Park: true, ParkPayload: []byte(`{}`)}, nil
	}
	return r.priorRunner.Run(ctx, n, s)
}

func (r *parkingRunner) Resume(context.Context, *Node, *State, Answer) (Result, error) {
	return Result{}, nil
}

// A park keeps the step's records. A failure the step recorded is still
// there for the rerun, and a failure a later try in the step recovered
// from stays cleared, so the rerun of that success is not told it follows
// a failure.
func TestParkKeepsTheStepsFailureRecords(t *testing.T) {
	graph := func(retry string) string {
		return `
version: v1
name: park-records
entry: split
nodes:
  split: { kind: function, fn: notify, routes: [go] }
  work:
    kind: tool
    tool: web_fetch
    retry: ` + retry + `
  fix: { kind: function, fn: notify }
  zask: { kind: tool, tool: web_fetch }
edges:
  split:
    go: [work, zask]
  work:
    error: fix
`
	}
	tests := []struct {
		name  string
		retry string
		want  prior
	}{
		{"recorded failure survives", "{ max_entries: 2 }", prior{node: "work", attempt: 2, ok: true, prev: 1, entry: 2, err: "work failure 1"}},
		{"recovered failure stays cleared", "{ per_entry: 2 }", prior{node: "work", attempt: 2}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			r := &parkingRunner{priorRunner: *newPriorRunner(map[string]int{"work": 1}, nil)}
			e, _ := newExec(t, graph(tt.retry), r)
			if _, err := e.Start(ctx, "t1", nil); err != nil {
				t.Fatalf("Start: %v", err)
			}
			parked := runToPark(t, e, "t1")
			if _, err := e.Approve(ctx, "t1", parked.Seq, "approve", nil); err != nil {
				t.Fatalf("Approve: %v", err)
			}
			if _, err := e.Run(ctx, "t1"); err != nil {
				t.Fatalf("Run: %v", err)
			}
			var reruns []prior
			for _, p := range r.seen {
				if p.node == "work" {
					reruns = append(reruns, p)
				}
			}
			if got := reruns[len(reruns)-1]; got != tt.want {
				t.Errorf("work's run after the park saw %v (all: %v), want %v", got, reruns, tt.want)
			}
		})
	}
}

// The recorded error is cut to textlimit.MaxBytes, however much a server
// sent, and a success removes the record.
func TestFailureRecordIsBoundedAndClearedOnSuccess(t *testing.T) {
	const def = `
version: v1
name: bounded
entry: work
nodes:
  work:
    kind: tool
    tool: web_fetch
    routes: [next]
    retry: { max_entries: 2 }
  after: { kind: function, fn: notify }
edges:
  work:
    next: after
    error: work
`
	ctx := context.Background()
	huge := strings.Repeat("e", 5*textlimit.MaxBytes)
	calls := 0
	runner := RunnerFunc(func(ctx context.Context, n *Node, _ *State) (Result, error) {
		if n.ID == "work" {
			calls++
			if calls == 1 {
				return Result{}, errors.New(huge)
			}
			return Result{Route: "next"}, nil
		}
		return Result{}, nil
	})
	e, cp := newExec(t, def, runner)
	if _, err := e.Start(ctx, "t1", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if _, err := e.Run(ctx, "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	all, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	failed := all[1].Failures["work"]
	if len(failed.Error) > textlimit.MaxBytes || !strings.HasSuffix(failed.Error, textlimit.Marker) {
		t.Errorf("the recorded error is %d bytes, want it cut to %d with the marker", len(failed.Error), textlimit.MaxBytes)
	}
	if got := all[len(all)-1].Failures; len(got) != 0 {
		t.Errorf("after work succeeded the record is %+v, want none", got)
	}
}

// A store written before the failures column existed opens, reads its old
// rows with no record, and stores and reads back a record afterwards.
func TestSQLiteMigratesAStoreWrittenBeforeFailures(t *testing.T) {
	path := filepath.Join(t.TempDir(), "checkpoints.db")
	old, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	if _, err := old.Exec(`CREATE TABLE checkpoints (
		thread_id TEXT NOT NULL, seq INTEGER NOT NULL, node TEXT NOT NULL DEFAULT '',
		depth INTEGER NOT NULL DEFAULT 0, status INTEGER NOT NULL, next TEXT NOT NULL DEFAULT '[]',
		attempts TEXT NOT NULL DEFAULT '{}', settled TEXT NOT NULL DEFAULT '{}', fired TEXT NOT NULL DEFAULT '{}',
		abandoned TEXT NOT NULL DEFAULT '{}', answer TEXT NOT NULL DEFAULT 'null', park_payload TEXT NOT NULL DEFAULT '',
		park_surface TEXT NOT NULL DEFAULT '', graph_name TEXT NOT NULL DEFAULT '', fingerprint TEXT NOT NULL DEFAULT '',
		error TEXT NOT NULL DEFAULT '', entries TEXT NOT NULL DEFAULT '{}',
		created_at INTEGER NOT NULL, PRIMARY KEY (thread_id, seq))`); err != nil {
		t.Fatalf("creating the old schema: %v", err)
	}
	if _, err := old.Exec(`INSERT INTO checkpoints (thread_id, seq, node, status, attempts, created_at) VALUES ('old', 0, 'work', 0, '{"work":1}', 1)`); err != nil {
		t.Fatalf("writing a row under the old schema: %v", err)
	}
	if err := old.Close(); err != nil {
		t.Fatalf("closing the old store: %v", err)
	}

	cp, err := OpenSQLite(path)
	if err != nil {
		t.Fatalf("OpenSQLite over the old schema: %v", err)
	}
	t.Cleanup(func() { cp.Close() })
	ctx := context.Background()
	before, err := cp.Latest(ctx, "old")
	if err != nil {
		t.Fatalf("Latest on a row written before the column existed: %v", err)
	}
	if len(before.Failures) != 0 {
		t.Errorf("a pre-migration row reads back failures %+v, want none", before.Failures)
	}

	want := map[string]Failure{"work": {Attempt: 1, Entry: 3, Error: "boom"}}
	if _, err := cp.Save(ctx, &Checkpoint{ThreadID: "t1", Status: StatusRunning, State: NewState(nil), Failures: want}); err != nil {
		t.Fatalf("Save after migration: %v", err)
	}
	got, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if !reflect.DeepEqual(got.Failures, want) {
		t.Errorf("after migrating, Latest carries failures %+v, want %+v", got.Failures, want)
	}
	listed, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if !reflect.DeepEqual(listed[0].Failures, want) {
		t.Errorf("after migrating, List carries failures %+v, want %+v", listed[0].Failures, want)
	}
}

// A run that fails outright keeps the step's records on its failed
// checkpoint, the way it keeps the step's count, so the checkpoint says
// which attempt failed last and with what.
func TestAFailedCheckpointCarriesTheFailureRecord(t *testing.T) {
	const def = `
version: v1
name: fails
entry: work
nodes:
  work: { kind: tool, tool: web_fetch, retry: { per_entry: 2 } }
`
	r := newPriorRunner(map[string]int{"work": 5}, nil)
	e, _ := newExec(t, def, r)
	final, err := e.Run(context.Background(), "t1")
	if err == nil || final.Status != StatusFailed {
		t.Fatalf("Run ended %v, %v, want a failed run", final, err)
	}
	if got, want := final.Failures["work"], (Failure{Attempt: 2, Entry: 0, Error: "work failure 2"}); got != want {
		t.Errorf("the failed checkpoint records %+v, want %+v", got, want)
	}
}

// call is one call a resumingRunner took: which method, and what
// PreviousAttempt told it.
type call struct {
	method string
	prior
}

// resumingRunner scripts one node's calls by number, through Run and
// Resume alike, and records each.
type resumingRunner struct {
	script []func() (Result, error)
	calls  []call
}

func (r *resumingRunner) take(ctx context.Context, n *Node, method string) (Result, error) {
	attempt, _ := Attempt(ctx)
	c := call{method: method, prior: prior{node: n.ID, attempt: attempt}}
	if prev, ok := PreviousAttempt(ctx); ok {
		c.ok, c.prev, c.entry, c.err = true, prev.Attempt, prev.Entry, prev.Error
	}
	r.calls = append(r.calls, c)
	next := r.script[0]
	r.script = r.script[1:]
	return next()
}

func (r *resumingRunner) Run(ctx context.Context, n *Node, _ *State) (Result, error) {
	return r.take(ctx, n, "run")
}

func (r *resumingRunner) Resume(ctx context.Context, n *Node, _ *State, _ Answer) (Result, error) {
	return r.take(ctx, n, "resume")
}

const resumeRetryGraph = `
version: v1
name: resume-retry
entry: work
nodes:
  work: { kind: tool, tool: web_fetch, retry: { per_entry: 3 } }
`

// A retry that parks has no outcome yet, so the record of the failure it
// follows stays on the park, and on whatever the park is rewound or
// forked from.
func TestAParkedRetryKeepsItsPredecessorsRecord(t *testing.T) {
	r := &resumingRunner{script: []func() (Result, error){
		func() (Result, error) { return Result{}, errors.New("first failure") },
		func() (Result, error) { return Result{Park: true, ParkPayload: []byte(`{}`)}, nil },
	}}
	e, _ := newExec(t, resumeRetryGraph, r)
	parked := runToPark(t, e, "t1")
	if got, want := parked.Failures["work"], (Failure{Attempt: 1, Entry: 0, Error: "first failure"}); got != want {
		t.Errorf("the park after a failed attempt records %+v, want %+v", got, want)
	}
}

// The answer goes to the try that resumes the parked attempt and to no
// other. That try is not told about the failure before it, since it is
// continuing an attempt rather than starting one, and when it fails the
// next try is a new attempt: dispatched to Run, told the failure it
// follows, and holding no answer.
func TestATryAfterAFailedResumeIsARunToldWhatFailed(t *testing.T) {
	ctx := context.Background()
	r := &resumingRunner{script: []func() (Result, error){
		func() (Result, error) { return Result{}, errors.New("first failure") },
		func() (Result, error) { return Result{Park: true, ParkPayload: []byte(`{}`)}, nil },
		func() (Result, error) { return Result{}, errors.New("resume failed") },
		func() (Result, error) { return Result{}, nil },
	}}
	e, _ := newExec(t, resumeRetryGraph, r)
	parked := runToPark(t, e, "t1")
	if _, err := e.Approve(ctx, "t1", parked.Seq, "approve", nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if _, err := e.Run(ctx, "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	want := []call{
		{"run", prior{node: "work", attempt: 1}},
		{"run", prior{node: "work", attempt: 2, ok: true, prev: 1, entry: 0, err: "first failure"}},
		{"resume", prior{node: "work", attempt: 2}},
		{"run", prior{node: "work", attempt: 3, ok: true, prev: 2, entry: 0, err: "resume failed"}},
	}
	if !reflect.DeepEqual(r.calls, want) {
		t.Errorf("calls were\n  %v\nwant\n  %v", r.calls, want)
	}
}
