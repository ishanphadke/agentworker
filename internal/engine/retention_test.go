package engine

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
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

	deleted, err := Retain(ctx, cp, &Graph{Retention: DefaultRetention()}, "t1", StatusSucceeded)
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

			deleted, err := Retain(ctx, cp, &Graph{Retention: DefaultRetention()}, "t1", status)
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

			deleted, err := Retain(ctx, cp, &Graph{Retention: DefaultRetention()}, "t1", status)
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
	deleted, err := Retain(ctx, cp, &Graph{Retention: policy}, "t1", StatusSucceeded)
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

// otherGraph is a different definition run against the same store. Its
// human nodes are named like reviewGraph's standing step and inboxGraph's
// review step, with no expiry override and other prompts and routes, which
// is the collision a sweep or an inbox reading the wrong graph would be
// fooled by.
const otherGraph = `
version: v1
name: other
entry: draft
nodes:
  draft: { kind: function, fn: write, routes: [standing, ship] }
  weekly: { kind: human, prompt: Still fine? }
  review: { kind: human, prompt: Merge it?, routes: [merge, hold] }
  done: { kind: function, fn: noop }
edges:
  draft:
    standing: weekly
    ship: review
  review:
    merge: done
    hold: done
`

// The bead's reproduction: graph A parks on a review step set to never,
// and a later run of graph B against the same store sweeps. B's graph
// has a node by that name with no override, so a sweep that read the
// override through B would take the default and abandon A's standing
// review. A thread another graph wrote is not B's to judge at all, by
// fingerprint, so B's sweep leaves it alone: A's own sweep knows its
// limits, and a thread past the default under A is left for A too rather
// than given a limit its own graph may not have set.
func TestExpireApprovalsLeavesAnotherGraphsThreadsAlone(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	a := mustGraph(t, reviewGraph)
	b := mustGraph(t, otherGraph)
	longAgo := time.Now().Add(-100 * 24 * time.Hour)

	save(t, cp, &Checkpoint{ThreadID: "standing", Status: StatusAwaitingApproval, Node: "weekly", GraphName: a.Name, Fingerprint: a.Fingerprint()}, longAgo)
	save(t, cp, &Checkpoint{ThreadID: "routine", Status: StatusAwaitingApproval, Node: "quick", GraphName: a.Name, Fingerprint: a.Fingerprint()}, longAgo)

	expired, err := ExpireApprovals(ctx, cp, b, time.Now())
	if err != nil {
		t.Fatalf("ExpireApprovals: %v", err)
	}
	if len(expired) != 0 {
		t.Errorf("a sweep under graph %q expired %v, want another graph's threads left alone", b.Name, expired)
	}
	for _, id := range []string{"standing", "routine"} {
		latest, _ := cp.Latest(ctx, id)
		if latest.Status != StatusAwaitingApproval {
			t.Errorf("thread %s parked under %q is %v after a sweep under %q, want it still awaiting_approval", id, a.Name, latest.Status, b.Name)
		}
	}
}

// The mirror: the same threads swept by the graph that wrote them. The
// standing review survives on its own override and the routine ask past
// the default is abandoned, so leaving another graph's threads alone has
// not switched the sweep off.
func TestExpireApprovalsStillJudgesItsOwnGraphsThreads(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	a := mustGraph(t, reviewGraph)
	longAgo := time.Now().Add(-100 * 24 * time.Hour)

	save(t, cp, &Checkpoint{ThreadID: "standing", Status: StatusAwaitingApproval, Node: "weekly", GraphName: a.Name, Fingerprint: a.Fingerprint()}, longAgo)
	save(t, cp, &Checkpoint{ThreadID: "routine", Status: StatusAwaitingApproval, Node: "quick", GraphName: a.Name, Fingerprint: a.Fingerprint()}, longAgo)

	expired, err := ExpireApprovals(ctx, cp, a, time.Now())
	if err != nil {
		t.Fatalf("ExpireApprovals: %v", err)
	}
	if len(expired) != 1 || expired[0] != "routine" {
		t.Fatalf("expired = %v, want [routine]", expired)
	}
	if latest, _ := cp.Latest(ctx, "standing"); latest.Status != StatusAwaitingApproval {
		t.Errorf("standing review is %v after its own graph's sweep, want it kept on its never override", latest.Status)
	}
	if latest, _ := cp.Latest(ctx, "routine"); latest.Status != StatusApprovalAbandoned {
		t.Errorf("routine ask is %v after its own graph's sweep, want approval_abandoned", latest.Status)
	}
}

// inboxGraph has both ways a run stops for a person: a human node the
// author placed, with its own prompt, routes and expiry, and a tool node
// that parks from inside its Runner on a permission ask.
const inboxGraph = `
version: v1
name: inbox
entry: draft
nodes:
  draft:  { kind: function, fn: write, routes: [review, ship] }
  review: { kind: human, prompt: Ship the release?, routes: [approve, rework], expires: 30d }
  ship:   { kind: tool, tool: deploy }
  done:   { kind: function, fn: noop }
edges:
  draft:
    review: review
    ship: ship
  review:
    approve: done
    rework: done
`

// Pending is the inbox: every thread waiting on a person, described the way
// a renderer needs it. A human node's prompt and routes come off the graph,
// a parked tool node's choices come from the Runner that parked it through
// Asker (reached here through a Registry, as a real run would), and the
// surface and payload come off the checkpoint. Threads that are running or
// finished are not in it, and a thread parked on a node this graph does
// not have is still listed, with what the checkpoint alone knows.
func TestPendingListsEveryThreadWaitingOnAPerson(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	g := mustGraph(t, inboxGraph)
	now := time.Now()
	r := NewRegistry().Register(KindTool, askingRunner{routes: []string{"approve", "deny"}})

	human := save(t, cp, &Checkpoint{ThreadID: "h", Status: StatusAwaitingApproval, Node: "review"}, now.Add(-time.Hour))
	tool := save(t, cp, &Checkpoint{
		ThreadID:    "p",
		Status:      StatusAwaitingApproval,
		Node:        "ship",
		ParkSurface: "deploy prod",
		ParkPayload: json.RawMessage(`{"tool":"deploy","surface":"deploy prod"}`),
	}, now.Add(-2*time.Hour))
	save(t, cp, &Checkpoint{ThreadID: "r", Status: StatusRunning, Node: "draft"}, now.Add(-time.Hour))
	save(t, cp, &Checkpoint{ThreadID: "d", Status: StatusSucceeded, Node: "done"}, now.Add(-time.Hour))
	gone := save(t, cp, &Checkpoint{ThreadID: "u", Status: StatusAwaitingApproval, Node: "gone"}, now.Add(-time.Hour))

	asks, err := Pending(ctx, cp, g, r, now)
	if err != nil {
		t.Fatalf("Pending: %v", err)
	}
	if len(asks) != 3 {
		t.Fatalf("Pending returned %d asks, want 3 (the two parks and the orphan):\n%+v", len(asks), asks)
	}

	h := asks[0]
	if h.ThreadID != "h" || h.Seq != human.Seq || h.Node != "review" || h.Kind != KindHuman {
		t.Errorf("human ask = %+v, want thread h at seq %d on review (human)", h, human.Seq)
	}
	if h.Prompt != "Ship the release?" {
		t.Errorf("human Prompt = %q, want the node's prompt", h.Prompt)
	}
	if !reflect.DeepEqual(h.Routes, []string{"approve", "rework"}) {
		t.Errorf("human Routes = %v, want the node's own routes", h.Routes)
	}
	if h.Surface != "" || h.Payload != nil {
		t.Errorf("human ask carries surface %q and payload %s, want neither", h.Surface, h.Payload)
	}
	if !h.Since.Equal(human.CreatedAt) || !h.Expires.Equal(human.CreatedAt.Add(30*24*time.Hour)) {
		t.Errorf("human Since/Expires = %v/%v, want parked at %v and the node's 30d expiry", h.Since, h.Expires, human.CreatedAt)
	}

	p := asks[1]
	if p.ThreadID != "p" || p.Seq != tool.Seq || p.Node != "ship" || p.Kind != KindTool {
		t.Errorf("tool ask = %+v, want thread p at seq %d on ship (tool)", p, tool.Seq)
	}
	if p.Prompt != "" {
		t.Errorf("tool Prompt = %q, want none", p.Prompt)
	}
	if !reflect.DeepEqual(p.Routes, []string{"approve", "deny"}) {
		t.Errorf("tool Routes = %v, want AskRoutes from the runner that parked it", p.Routes)
	}
	if p.Surface != "deploy prod" {
		t.Errorf("tool Surface = %q, want the surface carried on the park", p.Surface)
	}
	if string(p.Payload) != `{"tool":"deploy","surface":"deploy prod"}` {
		t.Errorf("tool Payload = %s, want the runner's payload verbatim", p.Payload)
	}
	if !p.Expires.Equal(tool.CreatedAt.Add(DefaultApprovalExpiry)) {
		t.Errorf("tool Expires = %v, want the default expiry from %v", p.Expires, tool.CreatedAt)
	}

	u := asks[2]
	if u.ThreadID != "u" || u.Seq != gone.Seq || u.Node != "gone" || u.Kind != KindInvalid {
		t.Errorf("orphan ask = %+v, want thread u at seq %d on gone with no kind", u, gone.Seq)
	}
	if u.Prompt != "" || u.Routes != nil {
		t.Errorf("orphan ask = %+v, want no prompt and no routes: the graph cannot say", u)
	}
	if !u.Expires.Equal(gone.CreatedAt.Add(DefaultApprovalExpiry)) {
		t.Errorf("orphan Expires = %v, want the default expiry", u.Expires)
	}
}

// Expires follows the same computation the sweep uses: a node set to never
// has no expiry, a node with its own limit takes it, and an ask already
// past its limit at now is not pending, since the sweep is about to abandon
// it and an inbox showing it would invite an answer to a question the run
// has been given up on.
func TestPendingExpiryAgreesWithTheSweep(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	g := mustGraph(t, reviewGraph)
	now := time.Now()

	save(t, cp, &Checkpoint{ThreadID: "never", Status: StatusAwaitingApproval, Node: "weekly"}, now.Add(-100*24*time.Hour))
	slow := save(t, cp, &Checkpoint{ThreadID: "slow", Status: StatusAwaitingApproval, Node: "slow"}, now.Add(-10*24*time.Hour))
	save(t, cp, &Checkpoint{ThreadID: "stale", Status: StatusAwaitingApproval, Node: "quick"}, now.Add(-4*24*time.Hour))

	asks, err := Pending(ctx, cp, g, nil, now)
	if err != nil {
		t.Fatalf("Pending: %v", err)
	}
	got := map[string]PendingAsk{}
	for _, a := range asks {
		got[a.ThreadID] = a
	}
	if len(got) != 2 {
		t.Fatalf("Pending returned %v, want never and slow only", asks)
	}
	if !got["never"].Expires.IsZero() {
		t.Errorf("never Expires = %v, want zero for a node set to never", got["never"].Expires)
	}
	if !got["slow"].Expires.Equal(slow.CreatedAt.Add(30 * 24 * time.Hour)) {
		t.Errorf("slow Expires = %v, want the node's 30d limit from %v", got["slow"].Expires, slow.CreatedAt)
	}
	if _, listed := got["stale"]; listed {
		t.Error("an ask past its expiry is still listed, and the sweep is about to abandon it")
	}
}

// A thread another graph parked is still waiting on a person, so the
// inbox lists it, but its kind, prompt, routes and expiry live on that
// graph's definition, not the one in hand: a node here by the same name is
// a different node, and describing the thread by it would offer choices
// the run was never given. It carries what the checkpoint alone knows, the
// graph's name among it, and a note saying why that is all. It is listed
// however long it has waited, since the sweep under this graph leaves it
// alone and only its own graph can say when it expires.
func TestPendingListsAnotherGraphsThreadByWhatTheCheckpointKnows(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	a := mustGraph(t, inboxGraph)
	b := mustGraph(t, otherGraph)
	now := time.Now()

	parked := save(t, cp, &Checkpoint{ThreadID: "h", Status: StatusAwaitingApproval, Node: "review", GraphName: a.Name, Fingerprint: a.Fingerprint()}, now.Add(-100*24*time.Hour))

	asks, err := Pending(ctx, cp, b, nil, now)
	if err != nil {
		t.Fatalf("Pending: %v", err)
	}
	if len(asks) != 1 {
		t.Fatalf("Pending under %q returned %d asks, want the one thread %q parked:\n%+v", b.Name, len(asks), a.Name, asks)
	}
	got := asks[0]
	if got.ThreadID != "h" || got.Seq != parked.Seq || got.Node != "review" || got.Graph != a.Name {
		t.Errorf("ask = %+v, want thread h at seq %d on review, parked by graph %q", got, parked.Seq, a.Name)
	}
	if got.Kind != KindInvalid || got.Prompt != "" || got.Routes != nil {
		t.Errorf("ask = %+v, want no kind, prompt or routes: the graph in hand cannot say, and its own review node is a different one", got)
	}
	if !got.Expires.IsZero() {
		t.Errorf("Expires = %v, want zero: only the graph that parked it knows its limit", got.Expires)
	}
	if got.Note == "" || !strings.Contains(got.Note, a.Name) {
		t.Errorf("Note = %q, want a note naming graph %q as the one that parked the thread", got.Note, a.Name)
	}
}

// A Runner that declares no choices leaves Routes nil, which is the same
// silence checkRoute reads as "the Runner's own Resume judges the route".
func TestPendingLeavesRoutesNilWhenTheRunnerDeclaresNone(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	g := mustGraph(t, inboxGraph)
	now := time.Now()
	silent := RunnerFunc(func(ctx context.Context, n *Node, s *State) (Result, error) { return Result{}, nil })

	save(t, cp, &Checkpoint{ThreadID: "p", Status: StatusAwaitingApproval, Node: "ship", ParkSurface: "deploy prod"}, now.Add(-time.Hour))

	asks, err := Pending(ctx, cp, g, silent, now)
	if err != nil {
		t.Fatalf("Pending: %v", err)
	}
	if len(asks) != 1 || asks[0].Routes != nil {
		t.Errorf("Pending = %+v, want the one park with no routes", asks)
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
	deleted, err := Retain(ctx, cp, g, "t1", StatusAwaitingApproval)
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
	deleted, err = Retain(ctx, cp, g, "t1", latest.Status)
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

// A rewind appends the step it went back to as the thread's new head, so
// the newest checkpoint is no longer the one the run finished on. Pruning
// to the newest here deletes the checkpoint that recorded the success, and
// nothing left in the thread could then say the run ever finished.
func TestRetainLeavesAThreadRewoundPastItsEnd(t *testing.T) {
	ctx := context.Background()
	e, cp := newExec(t, linearGraph, logRunner())

	final, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != StatusSucceeded {
		t.Fatalf("the run ended %v, want succeeded, so this test proves nothing", final.Status)
	}

	rewound, err := e.Rewind(ctx, "t1", 0)
	if err != nil {
		t.Fatalf("Rewind: %v", err)
	}
	if rewound.Status.Terminal() {
		t.Fatalf("the rewound head is %v, want a running one, so this test proves nothing", rewound.Status)
	}

	history, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	deleted, err := Retain(ctx, cp, e.Graph, "t1", StatusSucceeded)
	if err != nil {
		t.Fatalf("Retain: %v", err)
	}
	if deleted != 0 {
		t.Errorf("Retain deleted %d checkpoints from a thread that is running again, want none", deleted)
	}

	switch kept, err := cp.Get(ctx, "t1", final.Seq); {
	case err != nil:
		t.Errorf("the checkpoint the run succeeded on (seq %d) was deleted: %v", final.Seq, err)
	case kept.Status != StatusSucceeded:
		t.Errorf("seq %d reads back as %v, want succeeded", final.Seq, kept.Status)
	}

	all, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List after Retain: %v", err)
	}
	if len(all) != len(history) {
		t.Errorf("the thread holds %d checkpoints, want the %d it had", len(all), len(history))
	}
	var records bool
	for _, c := range all {
		if c.Status == StatusSucceeded {
			records = true
		}
	}
	if !records {
		t.Error("no checkpoint in the thread records that the run succeeded, so no report built from it can say it did")
	}

	r, err := BuildReport(ctx, cp, "t1", "linear")
	if err != nil {
		t.Fatalf("BuildReport: %v", err)
	}
	if r.Steps != len(history) {
		t.Errorf("the report describes a %d-step run, want the %d steps the thread took", r.Steps, len(history))
	}
	if r.Duration <= 0 {
		t.Errorf("the report covers %v, want the span of a thread that took several steps", r.Duration)
	}
}

// The same assumption from the other side. The status Retain is given is
// the caller's account of a run that ended, and the thread may have moved
// on since it looked: here a run succeeded, was rewound, and failed the
// second time round. Pruning under the success policy would delete the
// failure that the failure policy exists to keep.
func TestRetainRefusesAStatusTheThreadHasMovedPast(t *testing.T) {
	ctx := context.Background()
	r := newRunner().
		on("a", scripted{res: Result{Route: "next"}}).
		on("b", scripted{res: Result{Route: "next"}}).
		on("c", scripted{res: Result{}}, scripted{err: errors.New("boom")})
	e, cp := newExec(t, linearGraph, r)

	succeeded, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if succeeded.Status != StatusSucceeded {
		t.Fatalf("the first run ended %v, want succeeded, so this test proves nothing", succeeded.Status)
	}

	if _, err := e.Rewind(ctx, "t1", 0); err != nil {
		t.Fatalf("Rewind: %v", err)
	}
	if _, err := e.Run(ctx, "t1"); err == nil {
		t.Fatal("want the second time round to fail, so this test proves nothing")
	}

	head, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if head.Status != StatusFailed {
		t.Fatalf("the thread is now %v, want failed", head.Status)
	}
	before, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	// The caller still holds the outcome of the run it started, which is
	// no longer the thread's.
	deleted, err := Retain(ctx, cp, e.Graph, "t1", succeeded.Status)
	if err != nil {
		t.Fatalf("Retain: %v", err)
	}
	if deleted != 0 {
		t.Errorf("Retain deleted %d checkpoints under a status the thread has moved past, want none: the thread failed, and a failure keeps everything", deleted)
	}
	after, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List after Retain: %v", err)
	}
	if len(after) != len(before) {
		t.Errorf("the thread holds %d checkpoints, want the %d it had: rewinding and looking is what keeping a failure is for", len(after), len(before))
	}
}

// The bead's reproduction, for retention this time: graph A ran a thread
// to success, and a retention pass under graph B reaches it. What to keep
// of a run is the business of the graph that ran it, and B's policy says
// nothing about A's threads, so the thread is left alone by fingerprint,
// as ExpireApprovals leaves A's parked threads alone. The mirror is that
// A's own pass prunes it, so leaving another graph's threads alone has
// not switched retention off.
func TestRetainLeavesAnotherGraphsThreadAlone(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	a := mustGraph(t, reviewGraph)
	b := mustGraph(t, otherGraph)
	base := time.Now()

	for i := 0; i < 3; i++ {
		save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusRunning, GraphName: a.Name, Fingerprint: a.Fingerprint()}, base.Add(time.Duration(i)*time.Second))
	}
	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusSucceeded, GraphName: a.Name, Fingerprint: a.Fingerprint()}, base.Add(3*time.Second))

	deleted, err := Retain(ctx, cp, b, "t1", StatusSucceeded)
	if err != nil {
		t.Fatalf("Retain under %q: %v", b.Name, err)
	}
	if deleted != 0 {
		t.Errorf("a retention pass under graph %q deleted %d checkpoints of a thread graph %q ran, want it left alone", b.Name, deleted, a.Name)
	}
	if remaining, _ := cp.List(ctx, "t1"); len(remaining) != 4 {
		t.Errorf("the thread holds %d checkpoints after another graph's pass, want all 4", len(remaining))
	}

	deleted, err = Retain(ctx, cp, a, "t1", StatusSucceeded)
	if err != nil {
		t.Fatalf("Retain under %q: %v", a.Name, err)
	}
	if deleted != 3 {
		t.Errorf("the graph that ran the thread deleted %d checkpoints, want the 3 intermediate steps", deleted)
	}
}

// With no graph in hand nothing says what to keep, and the default would
// prune a thread whose own graph said keep_all, so Retain refuses rather
// than guesses. Pruning is the one thing here that cannot be taken back.
func TestRetainRefusesWithoutAGraph(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusRunning}, time.Now())
	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusSucceeded}, time.Now())

	deleted, err := Retain(ctx, cp, nil, "t1", StatusSucceeded)
	if err == nil {
		t.Fatal("Retain with no graph succeeded, want a refusal")
	}
	if deleted != 0 {
		t.Errorf("Retain with no graph deleted %d checkpoints, want none", deleted)
	}
	if remaining, _ := cp.List(ctx, "t1"); len(remaining) != 2 {
		t.Errorf("the thread holds %d checkpoints, want both kept", len(remaining))
	}
}
