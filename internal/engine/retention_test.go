package engine

import (
	"context"
	"errors"
	"testing"
	"time"
)

// save writes a checkpoint with a fixed timestamp, so duration and expiry
// can be asserted without waiting.
func save(t *testing.T, cp Checkpointer, c *Checkpoint, at time.Time) *Checkpoint {
	t.Helper()
	c.CreatedAt = at
	out, err := cp.Save(context.Background(), c)
	if err != nil {
		t.Fatalf("Save: %v", err)
	}
	return out
}

func TestRetainPrunesASuccessfulRun(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	base := time.Now()

	for i := 0; i < 5; i++ {
		save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusRunning}, base.Add(time.Duration(i)*time.Second))
	}
	last := save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusSucceeded}, base.Add(5*time.Second))

	deleted, err := Retain(ctx, cp, "t1", DefaultRetention(), StatusSucceeded)
	if err != nil {
		t.Fatalf("Retain: %v", err)
	}
	if deleted != 5 {
		t.Errorf("deleted %d, want the 5 intermediate steps", deleted)
	}

	// The final checkpoint stays, so the thread can still be continued or
	// forked.
	remaining, _ := cp.List(ctx, "t1")
	if len(remaining) != 1 {
		t.Fatalf("kept %d checkpoints, want 1", len(remaining))
	}
	if remaining[0].Seq != last.Seq {
		t.Errorf("kept seq %d, want the last one %d", remaining[0].Seq, last.Seq)
	}
}

// Failure is when someone wants to rewind and look, so nothing is dropped.
func TestRetainKeepsEverythingOnFailure(t *testing.T) {
	ctx := context.Background()

	for _, status := range []RunStatus{
		StatusFailed,
		StatusCancelled,
		StatusBudgetExhausted,
		StatusApprovalAbandoned,
	} {
		t.Run(status.String(), func(t *testing.T) {
			cp := NewMemoryCheckpointer()
			base := time.Now()
			for i := 0; i < 4; i++ {
				save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusRunning}, base.Add(time.Duration(i)*time.Second))
			}
			save(t, cp, &Checkpoint{ThreadID: "t1", Status: status}, base.Add(4*time.Second))

			deleted, err := Retain(ctx, cp, "t1", DefaultRetention(), status)
			if err != nil {
				t.Fatalf("Retain: %v", err)
			}
			if deleted != 0 {
				t.Errorf("deleted %d, want everything kept", deleted)
			}
		})
	}
}

// A run still going, or parked for a person, is not touched. The parked
// checkpoint is the pending work.
func TestRetainLeavesUnfinishedRunsAlone(t *testing.T) {
	ctx := context.Background()

	for _, status := range []RunStatus{StatusRunning, StatusAwaitingApproval} {
		t.Run(status.String(), func(t *testing.T) {
			cp := NewMemoryCheckpointer()
			base := time.Now()
			for i := 0; i < 3; i++ {
				save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusRunning}, base.Add(time.Duration(i)*time.Second))
			}

			deleted, err := Retain(ctx, cp, "t1", DefaultRetention(), status)
			if err != nil {
				t.Fatalf("Retain: %v", err)
			}
			if deleted != 0 {
				t.Errorf("deleted %d from an unfinished run, want 0", deleted)
			}
		})
	}
}

// An agent can opt into keeping everything for deeper analysis.
func TestRetainHonoursKeepAllOnSuccess(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	base := time.Now()
	for i := 0; i < 3; i++ {
		save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusRunning}, base.Add(time.Duration(i)*time.Second))
	}

	policy := Retention{OnSuccess: RetainKeepAll, OnFailure: RetainKeepAll}
	deleted, err := Retain(ctx, cp, "t1", policy, StatusSucceeded)
	if err != nil {
		t.Fatalf("Retain: %v", err)
	}
	if deleted != 0 {
		t.Errorf("deleted %d, want keep_all to keep everything", deleted)
	}
}

func TestBuildReport(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	base := time.Now().Truncate(time.Second)

	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusRunning, Node: "start"}, base)
	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusRunning, Node: "work", Depth: 1}, base.Add(1*time.Second))
	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusRunning, Node: "work", Depth: 1}, base.Add(2*time.Second))
	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusRunning, Node: "work", Depth: 1}, base.Add(3*time.Second))
	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusSucceeded, Node: "done"}, base.Add(10*time.Second))

	r, err := BuildReport(ctx, cp, "t1", "briefing")
	if err != nil {
		t.Fatalf("BuildReport: %v", err)
	}

	if r.Graph != "briefing" || r.ThreadID != "t1" {
		t.Errorf("header wrong: %+v", r)
	}
	if r.Status != StatusSucceeded {
		t.Errorf("status = %v, want succeeded", r.Status)
	}
	if r.Steps != 5 {
		t.Errorf("steps = %d, want 5", r.Steps)
	}
	if r.Duration != 10*time.Second {
		t.Errorf("duration = %v, want 10s", r.Duration)
	}
	if got := r.AgentIterations["work"]; got != 3 {
		t.Errorf("agent iterations = %d, want the 3 inner checkpoints", got)
	}
	if r.FailedNode != "" {
		t.Errorf("a successful run has no failing node, got %q", r.FailedNode)
	}
}

// Time parked is broken out, because a run that waited overnight in the
// approvals inbox is not a slow run.
func TestBuildReportSeparatesHumanWaitTime(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	base := time.Now().Truncate(time.Second)

	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusRunning, Node: "draft"}, base)
	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusAwaitingApproval, Node: "review"}, base.Add(1*time.Second))
	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusRunning, Node: "review"}, base.Add(1*time.Hour))
	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusSucceeded, Node: "publish"}, base.Add(1*time.Hour).Add(time.Second))

	r, err := BuildReport(ctx, cp, "t1", "review-flow")
	if err != nil {
		t.Fatalf("BuildReport: %v", err)
	}
	wantWait := 1*time.Hour - 1*time.Second
	if r.WaitingForHuman != wantWait {
		t.Errorf("waiting = %v, want %v", r.WaitingForHuman, wantWait)
	}
	if r.Duration <= r.WaitingForHuman {
		t.Error("duration should cover the whole run, including the wait")
	}
}

func TestBuildReportNamesTheFailingNode(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	base := time.Now()

	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusRunning, Node: "start"}, base)
	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusBudgetExhausted, Node: "research"}, base.Add(time.Second))

	r, err := BuildReport(ctx, cp, "t1", "x")
	if err != nil {
		t.Fatalf("BuildReport: %v", err)
	}
	if r.FailedNode != "research" {
		t.Errorf("failed node = %q, want research", r.FailedNode)
	}
	if r.Status != StatusBudgetExhausted {
		t.Errorf("status = %v, want budget_exhausted preserved distinctly from a plain failure", r.Status)
	}
}

// The test above hand-writes its checkpoints, so it only shows BuildReport
// reads the field. This drives a real run into a real failure, which is
// what the field is read after.
func TestBuildReportNamesTheFailingNodeOfARealRun(t *testing.T) {
	ctx := context.Background()
	r := newRunner().
		on("a", scripted{res: Result{Route: "next"}}).
		on("b", scripted{err: errors.New("boom")})

	e, cp := newExec(t, linearGraph, r)
	if _, err := e.Run(ctx, "t1"); err == nil {
		t.Fatal("want the run to fail")
	}

	report, err := BuildReport(ctx, cp, "t1", "x")
	if err != nil {
		t.Fatalf("BuildReport: %v", err)
	}
	if report.FailedNode != "b" {
		t.Errorf("failed node = %q, want b, which is the node that failed", report.FailedNode)
	}
}

// Tool calls and tokens live in spans, not checkpoints, so the engine
// leaves them for the observability layer rather than inventing them.
func TestBuildReportLeavesSpanSourcedFieldsEmpty(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusSucceeded}, time.Now())

	r, err := BuildReport(ctx, cp, "t1", "x")
	if err != nil {
		t.Fatalf("BuildReport: %v", err)
	}
	if len(r.Tools) != 0 {
		t.Error("tool usage comes from spans, which the engine does not read")
	}
	if r.Tokens == nil {
		t.Error("Tokens should be an empty map ready to fill, not nil")
	}
}

func TestBuildReportOnAnUnknownThread(t *testing.T) {
	_, err := BuildReport(context.Background(), NewMemoryCheckpointer(), "ghost", "x")
	if !errors.Is(err, ErrNoCheckpoint) {
		t.Errorf("want ErrNoCheckpoint, got %v", err)
	}
}

// Three review steps with deliberately different expiries, each on its own
// branch so every one of them is reachable.
const reviewGraph = `
version: v1
name: review
entry: draft
nodes:
  draft: { kind: function, fn: write, routes: [routine, standing, patient] }
  quick: { kind: human, prompt: Approve? }
  weekly: { kind: human, prompt: Weekly review?, expires: never }
  slow: { kind: human, prompt: Take your time, expires: 30d }
edges:
  draft:
    routine: quick
    standing: weekly
    patient: slow
`

// A parked run that nobody answers becomes abandoned, which is what gets it
// a terminal status and therefore a report and a retention sweep.
func TestExpireApprovalsAbandonsAStaleAsk(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	g := mustGraph(t, reviewGraph)
	parked := time.Now().Add(-4 * 24 * time.Hour)

	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusAwaitingApproval, Node: "quick"}, parked)

	expired, err := ExpireApprovals(ctx, cp, g, time.Now())
	if err != nil {
		t.Fatalf("ExpireApprovals: %v", err)
	}
	if len(expired) != 1 || expired[0] != "t1" {
		t.Fatalf("expired = %v, want [t1]", expired)
	}

	latest, _ := cp.Latest(ctx, "t1")
	if latest.Status != StatusApprovalAbandoned {
		t.Errorf("status = %v, want approval_abandoned", latest.Status)
	}
	if !latest.Status.Failure() {
		t.Error("an abandoned approval should count as a failure for retention")
	}
}

// The wait is the only interesting thing about an abandoned approval, so
// the checkpoint that records it has to be stamped when the sweep ran
// rather than when the run parked.
func TestAbandonedApprovalReportsTheWholeWait(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	g := mustGraph(t, reviewGraph)

	started := time.Now().Add(-100 * 24 * time.Hour)
	parked := started.Add(30 * time.Second)
	swept := time.Now()

	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusRunning, Node: "draft"}, started)
	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusAwaitingApproval, Node: "quick"}, parked)

	if _, err := ExpireApprovals(ctx, cp, g, swept); err != nil {
		t.Fatalf("ExpireApprovals: %v", err)
	}

	latest, _ := cp.Latest(ctx, "t1")
	if !latest.CreatedAt.Equal(swept) {
		t.Errorf("abandoned at %v, want the sweep time %v", latest.CreatedAt, swept)
	}

	r, err := BuildReport(ctx, cp, "t1", "x")
	if err != nil {
		t.Fatalf("BuildReport: %v", err)
	}
	if r.WaitingForHuman < 99*24*time.Hour {
		t.Errorf("waiting = %v, want roughly the 100 days it sat unanswered", r.WaitingForHuman)
	}
	if r.Duration < 99*24*time.Hour {
		t.Errorf("duration = %v, want it to cover the wait", r.Duration)
	}
	if !r.Ended.Equal(swept) {
		t.Errorf("ended = %v, want the sweep time %v", r.Ended, swept)
	}
}

func TestExpireApprovalsLeavesFreshAsksAlone(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	g := mustGraph(t, reviewGraph)

	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusAwaitingApproval, Node: "quick"}, time.Now().Add(-time.Hour))

	expired, err := ExpireApprovals(ctx, cp, g, time.Now())
	if err != nil {
		t.Fatalf("ExpireApprovals: %v", err)
	}
	if len(expired) != 0 {
		t.Errorf("expired %v, want an ask from an hour ago left alone", expired)
	}
}

// A standing review step must survive a sweep meant for unattended
// permission asks.
func TestExpireApprovalsRespectsNodeOverrides(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	g := mustGraph(t, reviewGraph)
	longAgo := time.Now().Add(-100 * 24 * time.Hour)

	save(t, cp, &Checkpoint{ThreadID: "never", Status: StatusAwaitingApproval, Node: "weekly"}, longAgo)
	save(t, cp, &Checkpoint{ThreadID: "long", Status: StatusAwaitingApproval, Node: "slow"}, time.Now().Add(-10*24*time.Hour))
	save(t, cp, &Checkpoint{ThreadID: "default", Status: StatusAwaitingApproval, Node: "quick"}, longAgo)

	expired, err := ExpireApprovals(ctx, cp, g, time.Now())
	if err != nil {
		t.Fatalf("ExpireApprovals: %v", err)
	}

	got := map[string]bool{}
	for _, id := range expired {
		got[id] = true
	}
	if got["never"] {
		t.Error("a node set to never should never expire")
	}
	if got["long"] {
		t.Error("a 30d node should survive a 10-day wait")
	}
	if !got["default"] {
		t.Error("a node with no override should take the 3-day default")
	}
}

func TestExpireApprovalsIgnoresRunsThatAreNotWaiting(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	g := mustGraph(t, reviewGraph)
	longAgo := time.Now().Add(-100 * 24 * time.Hour)

	save(t, cp, &Checkpoint{ThreadID: "running", Status: StatusRunning, Node: "draft"}, longAgo)
	save(t, cp, &Checkpoint{ThreadID: "done", Status: StatusSucceeded, Node: "draft"}, longAgo)

	expired, err := ExpireApprovals(ctx, cp, g, time.Now())
	if err != nil {
		t.Fatalf("ExpireApprovals: %v", err)
	}
	if len(expired) != 0 {
		t.Errorf("expired %v, want only parked runs touched", expired)
	}
}

// The whole cycle: a run parks, nobody answers, the sweep abandons it, and
// retention then keeps its checkpoints because abandonment is a failure.
func TestParkedRunEventuallyReachesRetention(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	g := mustGraph(t, reviewGraph)
	base := time.Now().Add(-10 * 24 * time.Hour)

	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusRunning, Node: "draft"}, base)
	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusAwaitingApproval, Node: "quick"}, base.Add(time.Second))

	// Before the sweep the run is not terminal, so retention will not
	// touch it however long it has been sitting there.
	deleted, err := Retain(ctx, cp, "t1", DefaultRetention(), StatusAwaitingApproval)
	if err != nil {
		t.Fatalf("Retain: %v", err)
	}
	if deleted != 0 {
		t.Fatal("a parked run must never be pruned")
	}

	if _, err := ExpireApprovals(ctx, cp, g, time.Now()); err != nil {
		t.Fatalf("ExpireApprovals: %v", err)
	}

	latest, _ := cp.Latest(ctx, "t1")
	deleted, err = Retain(ctx, cp, "t1", DefaultRetention(), latest.Status)
	if err != nil {
		t.Fatalf("Retain after abandonment: %v", err)
	}
	if deleted != 0 {
		t.Error("an abandoned run is a failure, so its checkpoints stay")
	}

	r, err := BuildReport(ctx, cp, "t1", "review")
	if err != nil {
		t.Fatalf("BuildReport: %v", err)
	}
	if r.Status != StatusApprovalAbandoned {
		t.Errorf("report status = %v, want approval_abandoned", r.Status)
	}
}
