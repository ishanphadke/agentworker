package tools

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/observability"
)

const retryingAgentGraph = `
version: v1
name: retrying_agent
entry: design
nodes:
  design:
    kind: tool
    tool: flaky
    retry: { per_entry: 2, max_entries: 1 }
`

// A call dispatched from inside a node attempt, the way an agent loop
// dispatches with the context it was handed, leaves a span saying which
// node and which attempt made it, how long it ran, and, when it failed,
// why. The second attempt's span says attempt 2, so the reason the first
// one failed is still there to read after the retry succeeded.
func TestDispatchRecordsWhereAndWhyACallFailed(t *testing.T) {
	const pause = 20 * time.Millisecond
	const serverText = "write_file: file exists. Retry with an explicit mode: 'append' or 'rewrite'"
	calls := 0
	flaky := Tool{
		Name:     "flaky",
		Channels: []string{"result"},
		Timeout:  time.Second,
		Surface:  func(map[string]any) string { return "DESIGN.md" },
		Handler: func(context.Context, map[string]any) (engine.Writes, error) {
			calls++
			time.Sleep(pause)
			if calls == 1 {
				return nil, errors.New(serverText)
			}
			return engine.Writes{"result": "ok"}, nil
		},
	}
	rec := &spyRecorder{}
	tr := timeoutRunner(t, rec, flaky)

	g, err := engine.Load([]byte(retryingAgentGraph), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	e := &engine.Executor{
		Graph: g,
		Runner: engine.RunnerFunc(func(ctx context.Context, n *engine.Node, _ *engine.State) (engine.Result, error) {
			if _, _, err := tr.Dispatch(ctx, Call{Tool: "flaky"}); err != nil {
				return engine.Result{}, err
			}
			return engine.Result{}, nil
		}),
		Checkpointer: engine.NewMemoryCheckpointer(),
	}
	if _, err := e.Run(context.Background(), "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}

	spans := rec.all()
	if len(spans) != 2 {
		t.Fatalf("recorded %d spans, want one per attempt", len(spans))
	}
	first, second := spans[0], spans[1]
	if first.Outcome != observability.OutcomeFailed || !strings.Contains(first.Error, serverText) {
		t.Errorf("first span outcome %q error %q, want failed carrying the server's text", first.Outcome, first.Error)
	}
	if first.Node != "design" || first.Attempt != 1 {
		t.Errorf("first span node %q attempt %d, want design attempt 1", first.Node, first.Attempt)
	}
	if second.Outcome != observability.OutcomeRan || second.Error != "" || second.Node != "design" || second.Attempt != 2 {
		t.Errorf("second span outcome %q error %q node %q attempt %d, want ran, no error, design attempt 2",
			second.Outcome, second.Error, second.Node, second.Attempt)
	}
	for i, s := range spans {
		if s.Duration < pause || s.Duration > 10*time.Second {
			t.Errorf("span %d duration %v, want at least the %v the handler took", i, s.Duration, pause)
		}
	}
}

// A timed-out call carries the timeout's own error, and a denied one the
// node and attempt but no error or duration, since nothing ran.
func TestDispatchRecordsATimeoutsErrorAndADenialsNode(t *testing.T) {
	hang, _ := hangingTool(t, "hang")
	rec := &spyRecorder{}
	tr := timeoutRunner(t, rec, hang)
	ctx := threadContext(t, "t1")

	_, _, err := tr.Dispatch(ctx, Call{Tool: "hang"})
	var timedOut *TimeoutError
	if !errors.As(err, &timedOut) {
		t.Fatalf("Dispatch error = %v, want a timeout", err)
	}
	tr.Rules = mustRuleSet(t, []string{"hang"}, nil, nil)
	if _, _, err := tr.Dispatch(ctx, Call{Tool: "hang"}); err == nil {
		t.Fatal("Dispatch ran a denied call")
	}

	spans := rec.all()
	if len(spans) != 2 {
		t.Fatalf("recorded %d spans, want 2", len(spans))
	}
	if spans[0].Outcome != observability.OutcomeTimedOut || spans[0].Error != timedOut.Error() {
		t.Errorf("timed-out span outcome %q error %q, want timed_out carrying %q", spans[0].Outcome, spans[0].Error, timedOut.Error())
	}
	if spans[0].Duration < testTimeout {
		t.Errorf("timed-out span duration %v, shorter than the %v timeout", spans[0].Duration, testTimeout)
	}
	// threadContext's graph has one node, work, and this is its first
	// attempt.
	for i, s := range spans {
		if s.Node != "work" || s.Attempt != 1 {
			t.Errorf("span %d node %q attempt %d, want work attempt 1", i, s.Node, s.Attempt)
		}
	}
	if spans[1].Error != "" || spans[1].Duration != 0 {
		t.Errorf("denied span error %q duration %v, want neither", spans[1].Error, spans[1].Duration)
	}
}

// With no node attempt on the context, as on a composition root that
// dispatches with no run in front of it, the span names neither.
func TestDispatchOutsideANodeNamesNoNode(t *testing.T) {
	rec := &spyRecorder{}
	tr := freshRunner(t, mustRuleSet(t, nil, nil, []string{"uppercase(hel*)"}), rec)
	if _, _, err := tr.Dispatch(engine.WithThreadID(context.Background(), "mem"), uppercaseCall); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if s := rec.all()[0]; s.Node != "" || s.Attempt != 0 {
		t.Errorf("span node %q attempt %d, want neither outside a node", s.Node, s.Attempt)
	}
}

// A call that went through a person's approval and then ran says what
// followed, the way an allowed call does: an approved call that succeeded
// records ran, one that failed records failed and why, and a denied one
// ran nothing and records no outcome.
func TestFinishRecordsWhatFollowedAnApprovedCall(t *testing.T) {
	flip := Tool{
		Name:     "flip",
		Channels: []string{"result"},
		Timeout:  time.Second,
		Surface:  func(args map[string]any) string { return "flip " + args["mode"].(string) },
		Handler: func(_ context.Context, args map[string]any) (engine.Writes, error) {
			time.Sleep(time.Millisecond)
			if args["mode"] == "fail" {
				return nil, errors.New("the disk is full")
			}
			return engine.Writes{"result": "ok"}, nil
		},
	}
	rec := &spyRecorder{}
	reg := NewRegistry()
	mustRegister(t, reg, flip)
	tr, err := NewToolRunner(reg, mustRuleSet(t, nil, []string{"flip"}, nil), rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}
	ctx := threadContext(t, "t1")

	cases := []struct {
		mode     string
		approved bool
		outcome  observability.Outcome
		err      string
	}{
		{"ok", true, observability.OutcomeRan, ""},
		{"fail", true, observability.OutcomeFailed, "the disk is full"},
		{"ok", false, "", ""},
	}
	for i, c := range cases {
		call := Call{Tool: "flip", Args: map[string]any{"mode": c.mode}}
		_, ask, err := tr.Dispatch(ctx, call)
		if err != nil || ask == nil {
			t.Fatalf("case %d: Dispatch = %v, %v, want an ask", i, ask, err)
		}
		tr.Finish(ctx, call, *ask, observability.AskOutcome{Approved: c.approved, Latency: time.Second})
		got := rec.all()[i]
		if got.Outcome != c.outcome || !strings.Contains(got.Error, c.err) || (c.err == "") != (got.Error == "") {
			t.Errorf("case %d (%s, approved %v): outcome %q error %q, want %q carrying %q", i, c.mode, c.approved, got.Outcome, got.Error, c.outcome, c.err)
		}
		if c.approved && got.Duration <= 0 {
			t.Errorf("case %d: approved call records duration %v, want the time it ran", i, got.Duration)
		}
		if !c.approved && got.Duration != 0 {
			t.Errorf("case %d: denied call records duration %v, want none", i, got.Duration)
		}
		if got.Node != "work" || got.Attempt != 1 {
			t.Errorf("case %d: node %q attempt %d, want work attempt 1", i, got.Node, got.Attempt)
		}
	}
}
