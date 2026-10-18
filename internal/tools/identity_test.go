package tools

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/observability"
)

// move is what one run of a node does under scriptedAgent: dispatch each
// label as a call to the note tool, then fail, continue with More the way
// an agent loop does, or take route.
type move struct {
	calls []string
	fail  bool
	more  bool
	route string
}

// scriptedAgent is an agent-shaped Runner over a real ToolRunner: each run
// of a node dispatches calls with the context the executor handed it, the
// way internal/agents does, parks on an Ask, and finishes the parked call
// through Finish on resume. plan says what each run does, counted per
// node from 0, and resumed what a node does after its parked call
// finishes.
type scriptedAgent struct {
	tr      *ToolRunner
	plan    func(node string, run int) move
	resumed map[string]move
	runs    map[string]int
}

func note(label string) Call { return Call{Tool: "note", Args: map[string]any{"label": label}} }

func (a *scriptedAgent) finish(id string, m move) (engine.Result, error) {
	if m.fail {
		return engine.Result{}, fmt.Errorf("%s failed", id)
	}
	if m.more {
		return engine.Result{More: true}, nil
	}
	return engine.Result{Route: m.route}, nil
}

func (a *scriptedAgent) Run(ctx context.Context, n *engine.Node, _ *engine.State) (engine.Result, error) {
	m := a.plan(n.ID, a.runs[n.ID])
	a.runs[n.ID]++
	for _, label := range m.calls {
		_, ask, err := a.tr.Dispatch(ctx, note(label))
		if err != nil {
			return engine.Result{}, err
		}
		if ask != nil {
			return engine.ParkFor(ask, ask.Surface)
		}
	}
	return a.finish(n.ID, m)
}

func (a *scriptedAgent) Resume(ctx context.Context, n *engine.Node, _ *engine.State, ans engine.Answer) (engine.Result, error) {
	ask, err := engine.AnswerPayload[Ask](ans)
	if err != nil {
		return engine.Result{}, err
	}
	if _, err := a.tr.Finish(ctx, note(ask.Surface), ask, observability.AskOutcome{Approved: ans.Route == RouteApprove, Latency: ans.Waited}); err != nil {
		return engine.Result{}, err
	}
	return a.finish(n.ID, a.resumed[n.ID])
}

func (a *scriptedAgent) AskRoutes(n *engine.Node) []string { return a.tr.AskRoutes(n) }

// identityRig is an executor over scriptedAgent with a real SQLite span
// store, so what the lookups read is what a later process would read.
type identityRig struct {
	e     *engine.Executor
	rec   *observability.SQLiteRecorder
	agent *scriptedAgent
}

func newIdentityRig(t *testing.T, def string, plan func(string, int) move) *identityRig {
	t.Helper()
	noteTool := Tool{
		Name:    "note",
		Surface: func(args map[string]any) string { return fmt.Sprint(args["label"]) },
		Handler: func(context.Context, map[string]any) (engine.Writes, error) { return nil, nil },
	}
	rec, err := observability.OpenSQLiteRecorder(filepath.Join(t.TempDir(), "spans.db"))
	if err != nil {
		t.Fatalf("OpenSQLiteRecorder: %v", err)
	}
	t.Cleanup(func() { rec.Close() })
	reg := NewRegistry()
	mustRegister(t, reg, noteTool)
	tr, err := NewToolRunner(reg, mustRuleSet(t, nil, []string{"note(ask*)"}, []string{"note"}), rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}
	g, err := engine.Load([]byte(def), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	agent := &scriptedAgent{tr: tr, plan: plan, resumed: map[string]move{}, runs: map[string]int{}}
	return &identityRig{
		e:     &engine.Executor{Graph: g, Runner: agent, Checkpointer: engine.NewMemoryCheckpointer()},
		rec:   rec,
		agent: agent,
	}
}

// spans reads every span of thread t1 back from the store.
func (r *identityRig) spans(t *testing.T) []observability.Span {
	t.Helper()
	return r.spansOf(t, "t1")
}

// spansOf reads every span of thread back from the store.
func (r *identityRig) spansOf(t *testing.T, thread string) []observability.Span {
	t.Helper()
	got, err := r.rec.Spans(context.Background(), observability.Filter{SessionID: thread})
	if err != nil {
		t.Fatalf("Spans: %v", err)
	}
	return got
}

// labels returns the surfaces of the spans keep selects, sorted.
func labels(spans []observability.Span, keep func(observability.Span) bool) []string {
	var out []string
	for _, s := range spans {
		if keep(s) {
			out = append(out, s.Surface)
		}
	}
	sort.Strings(out)
	return out
}

// entryOf is the entry the span carrying label belongs to.
func entryOf(t *testing.T, spans []observability.Span, label string) observability.Span {
	t.Helper()
	for _, s := range spans {
		if s.Surface == label {
			return s
		}
	}
	t.Fatalf("no span for %q in %+v", label, spans)
	return observability.Span{}
}

func byAttempt(node string, entry, attempt int) func(observability.Span) bool {
	return func(s observability.Span) bool {
		return s.Node == node && s.Entry == entry && s.Attempt == attempt
	}
}

func wantLabels(t *testing.T, what string, got []string, want ...string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s = %v, want %v", what, got, want)
	}
}

// Case 1: re-entry after a success. Entry 1 of x succeeds at attempt 1,
// entry 2 fails at attempt 1, and entry 3, reached through the error
// route, runs at attempt 2. Attempt 1 is two different attempts, and the
// entry tells them apart.
func TestSpanIdentitySurvivesReEntryAfterASuccess(t *testing.T) {
	const def = `
version: v1
name: reentry
entry: x
nodes:
  x:
    kind: tool
    tool: note
    routes: [next, done]
    retry: { per_entry: 1, max_entries: 3 }
  y: { kind: function, fn: notify, routes: [next] }
  z: { kind: function, fn: notify }
edges:
  x:
    next: y
    done: z
    error: x
  y:
    next: x
`
	r := newIdentityRig(t, def, func(node string, run int) move {
		switch {
		case node != "x":
			return move{route: map[string]string{"y": "next"}[node]}
		case run == 0:
			return move{calls: []string{"entry1-ok"}, route: "next"}
		case run == 1:
			return move{calls: []string{"entry2-fail"}, fail: true}
		default:
			return move{calls: []string{"entry3-ok"}, route: "done"}
		}
	})
	if _, err := r.e.Run(context.Background(), "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	spans := r.spans(t)
	e1, e2, e3 := entryOf(t, spans, "entry1-ok"), entryOf(t, spans, "entry2-fail"), entryOf(t, spans, "entry3-ok")
	if e1.Attempt != 1 || e2.Attempt != 1 || e3.Attempt != 2 {
		t.Fatalf("attempts %d, %d, %d, want 1, 1, 2: the case under test", e1.Attempt, e2.Attempt, e3.Attempt)
	}
	if !(e1.Entry < e2.Entry && e2.Entry < e3.Entry) {
		t.Fatalf("entries %d, %d, %d, want three increasing ones", e1.Entry, e2.Entry, e3.Entry)
	}
	wantLabels(t, "node x attempt 1 alone", labels(spans, func(s observability.Span) bool { return s.Node == "x" && s.Attempt == 1 }), "entry1-ok", "entry2-fail")
	wantLabels(t, "entry 1 attempt 1", labels(spans, byAttempt("x", e1.Entry, 1)), "entry1-ok")
	wantLabels(t, "entry 2 attempt 1, the failed attempt entry 3 follows", labels(spans, byAttempt("x", e2.Entry, 1)), "entry2-fail")
	wantLabels(t, "entry 3 attempt 2", labels(spans, byAttempt("x", e3.Entry, 2)), "entry3-ok")
}

// Case 2: a rewind restores the retry budget on the same thread, so the
// rerun's attempts reuse the numbers of the attempts the rewind
// abandoned. The rewind appends, so x is entered again at a newer seq.
func TestSpanIdentitySurvivesARewind(t *testing.T) {
	const def = `
version: v1
name: rewind
entry: a
nodes:
  a: { kind: function, fn: notify, routes: [next] }
  x:
    kind: tool
    tool: note
    routes: [done]
    retry: { per_entry: 2, max_entries: 1 }
  z: { kind: function, fn: notify }
edges:
  a:
    next: x
  x:
    done: z
`
	r := newIdentityRig(t, def, func(node string, run int) move {
		switch {
		case node == "a":
			return move{route: "next"}
		case node != "x":
			return move{}
		case run < 3:
			return move{calls: []string{fmt.Sprintf("run%d", run+1)}, fail: true}
		default:
			return move{calls: []string{"run4"}, route: "done"}
		}
	})
	ctx := context.Background()
	if _, err := r.e.Run(ctx, "t1"); err == nil {
		t.Fatal("x failed both attempts with no error route, so the run should have failed")
	}
	// The checkpoint a's step wrote, with x about to run, is seq 0: the
	// thread was not seeded with Start.
	if _, err := r.e.Rewind(ctx, "t1", 0); err != nil {
		t.Fatalf("Rewind: %v", err)
	}
	if _, err := r.e.Run(ctx, "t1"); err != nil {
		t.Fatalf("Run after rewind: %v", err)
	}

	spans := r.spans(t)
	first, again := entryOf(t, spans, "run1"), entryOf(t, spans, "run3")
	if first.Attempt != 1 || again.Attempt != 1 {
		t.Fatalf("attempts %d and %d, want both 1: the case under test", first.Attempt, again.Attempt)
	}
	if again.Entry <= first.Entry {
		t.Fatalf("entry after the rewind %d, want later than the abandoned one %d", again.Entry, first.Entry)
	}
	wantLabels(t, "node x attempt 1 alone", labels(spans, func(s observability.Span) bool { return s.Node == "x" && s.Attempt == 1 }), "run1", "run3")
	wantLabels(t, "abandoned entry attempt 1", labels(spans, byAttempt("x", first.Entry, 1)), "run1")
	wantLabels(t, "abandoned entry attempt 2", labels(spans, byAttempt("x", first.Entry, 2)), "run2")
	wantLabels(t, "rewound entry attempt 1", labels(spans, byAttempt("x", again.Entry, 1)), "run3")
	wantLabels(t, "rewound entry attempt 2", labels(spans, byAttempt("x", again.Entry, 2)), "run4")
}

// Case 3: a park mid-retry. Attempt 1 dispatches an allowed call and
// fails, attempt 2 dispatches a call that needs approval and parks. The
// park keeps the failure attempt 1 cost, so the resumed call is attempt 2
// of the same entry, and the attempt that failed is still attempt 1.
func TestSpanIdentitySurvivesAParkMidRetry(t *testing.T) {
	const def = `
version: v1
name: park_retry
entry: x
nodes:
  x:
    kind: tool
    tool: note
    routes: [done]
    retry: { per_entry: 2, max_entries: 1 }
  z: { kind: function, fn: notify }
edges:
  x:
    done: z
`
	r := newIdentityRig(t, def, func(node string, run int) move {
		switch {
		case node != "x":
			return move{}
		case run == 0:
			return move{calls: []string{"a1-allowed"}, fail: true}
		default:
			return move{calls: []string{"ask-a2"}}
		}
	})
	r.agent.resumed["x"] = move{route: "done"}
	ctx := context.Background()
	parked, err := r.e.Run(ctx, "t1")
	if err != nil || parked.Status != engine.StatusAwaitingApproval {
		t.Fatalf("Run = %v, %v, want a park", parked, err)
	}
	if want := map[string]int{"x": 1}; !reflect.DeepEqual(parked.Attempts, want) {
		t.Errorf("parked checkpoint attempts %v, want %v: the failure before the park stays counted", parked.Attempts, want)
	}
	if _, ok := parked.Entries["x"]; !ok {
		t.Errorf("parked checkpoint entries %v, want x's entry carried to the rerun", parked.Entries)
	}
	if _, err := r.e.Approve(ctx, "t1", parked.Seq, RouteApprove, nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	final, err := r.e.Run(ctx, "t1")
	if err != nil || final.Status != engine.StatusSucceeded {
		t.Fatalf("Run after approval = %v, %v, want success", final, err)
	}

	spans := r.spans(t)
	failed, resumed := entryOf(t, spans, "a1-allowed"), entryOf(t, spans, "ask-a2")
	if failed.Attempt != 1 || resumed.Attempt != 2 {
		t.Errorf("attempts %d and %d, want 1 and 2: the resume must not refund attempt 1's failure", failed.Attempt, resumed.Attempt)
	}
	if failed.Entry != resumed.Entry {
		t.Errorf("entries %d and %d, want one entry across the park", failed.Entry, resumed.Entry)
	}
	if resumed.Step <= failed.Step {
		t.Errorf("resumed step %d, want later than the parked step %d", resumed.Step, failed.Step)
	}
	if resumed.Outcome != observability.OutcomeRan {
		t.Errorf("approved call's span outcome %q, want ran", resumed.Outcome)
	}
	wantLabels(t, "attempt 1", labels(spans, byAttempt("x", failed.Entry, 1)), "a1-allowed")
	wantLabels(t, "attempt 2", labels(spans, byAttempt("x", failed.Entry, 2)), "ask-a2")
}

// Case 4: a sibling fails once and succeeds before another node in its
// step parks. The park keeps the sibling's failure, so the rerun on resume
// is attempt 2 again rather than a second attempt 1, and the failed
// attempt is still the only attempt 1. The rerun is a second run of the
// attempt that succeeded, under the same entry and number, and Step is
// what tells the two runs apart.
func TestSpanIdentitySurvivesASiblingRerunByAPark(t *testing.T) {
	const def = `
version: v1
name: sibling
entry: a
nodes:
  a: { kind: function, fn: notify, routes: [go] }
  a_sib:
    kind: tool
    tool: note
    routes: [done]
    retry: { per_entry: 2, max_entries: 1 }
  b_park:
    kind: tool
    tool: note
    routes: [done]
  z1: { kind: function, fn: notify }
  z2: { kind: function, fn: notify }
edges:
  a:
    go: [a_sib, b_park]
  a_sib:
    done: z1
  b_park:
    done: z2
`
	r := newIdentityRig(t, def, func(node string, run int) move {
		switch node {
		case "a":
			return move{route: "go"}
		case "a_sib":
			if run == 0 {
				return move{calls: []string{"sib-fail"}, fail: true}
			}
			return move{calls: []string{fmt.Sprintf("sib-ok-run%d", run+1)}, route: "done"}
		case "b_park":
			return move{calls: []string{"ask-park"}}
		}
		return move{}
	})
	r.agent.resumed["b_park"] = move{route: "done"}
	ctx := context.Background()
	parked, err := r.e.Run(ctx, "t1")
	if err != nil || parked.Status != engine.StatusAwaitingApproval {
		t.Fatalf("Run = %v, %v, want a park", parked, err)
	}
	if parked.Attempts["a_sib"] != 1 {
		t.Errorf("parked checkpoint attempts %v, want a_sib's failure kept", parked.Attempts)
	}
	if _, err := r.e.Approve(ctx, "t1", parked.Seq, RouteApprove, nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if final, err := r.e.Run(ctx, "t1"); err != nil || final.Status != engine.StatusSucceeded {
		t.Fatalf("Run after approval = %v, %v, want success", final, err)
	}

	spans := r.spans(t)
	failed := entryOf(t, spans, "sib-fail")
	before, rerun := entryOf(t, spans, "sib-ok-run2"), entryOf(t, spans, "sib-ok-run3")
	if failed.Attempt != 1 || before.Attempt != 2 || rerun.Attempt != 2 {
		t.Fatalf("sibling attempts %d, %d, %d, want 1, 2, 2", failed.Attempt, before.Attempt, rerun.Attempt)
	}
	if failed.Entry != before.Entry || before.Entry != rerun.Entry {
		t.Fatalf("sibling entries %d, %d, %d, want one entry across the park", failed.Entry, before.Entry, rerun.Entry)
	}
	if rerun.Step <= before.Step {
		t.Fatalf("rerun step %d, want later than the parked step %d", rerun.Step, before.Step)
	}
	wantLabels(t, "the failed attempt", labels(spans, byAttempt("a_sib", failed.Entry, 1)), "sib-fail")
	wantLabels(t, "attempt 2 across both runs", labels(spans, byAttempt("a_sib", failed.Entry, 2)), "sib-ok-run2", "sib-ok-run3")
	for _, run := range []observability.Span{before, rerun} {
		got := labels(spans, func(s observability.Span) bool {
			return s.Node == "a_sib" && s.Entry == failed.Entry && s.Attempt == 2 && s.Step == run.Step
		})
		wantLabels(t, fmt.Sprintf("attempt 2 at step %d", run.Step), got, run.Surface)
	}
}
