package tools

import (
	"context"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/observability"
)

// cancellingRig is a ToolRunner over a real SQLite span store whose one
// tool, write, cancels the run's context while it runs and then succeeds:
// a run cancelled mid-handler, by Ctrl-C or the daemon, after the side
// effect already happened.
func cancellingRig(t *testing.T, allow, ask []string) (*ToolRunner, *observability.SQLiteRecorder, *bool, *context.CancelFunc) {
	t.Helper()
	ran := false
	var cancel context.CancelFunc
	write := Tool{
		Name:    "write",
		Surface: func(map[string]any) string { return "out.txt" },
		Handler: func(context.Context, map[string]any) (engine.Writes, error) {
			ran = true
			cancel()
			return nil, nil
		},
	}
	rec, err := observability.OpenSQLiteRecorder(":memory:")
	if err != nil {
		t.Fatalf("OpenSQLiteRecorder: %v", err)
	}
	t.Cleanup(func() { rec.Close() })
	reg := NewRegistry()
	mustRegister(t, reg, write)
	tr, err := NewToolRunner(reg, mustRuleSet(t, nil, ask, allow), rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}
	return tr, rec, &ran, &cancel
}

// tracedDespiteCancel reads the store back on a live context and checks
// the call that ran is there, still placed at its node attempt.
func tracedDespiteCancel(t *testing.T, rec *observability.SQLiteRecorder, ran bool, verdictWant string) {
	t.Helper()
	if !ran {
		t.Fatal("the handler did not run: the case under test")
	}
	spans, err := rec.Spans(context.Background(), observability.Filter{SessionID: "t1"})
	if err != nil {
		t.Fatalf("Spans: %v", err)
	}
	if len(spans) != 1 {
		t.Fatalf("recorded %d spans for a call whose handler ran, want 1", len(spans))
	}
	got := spans[0]
	// The cancellation and the handler's return race in execute, so the
	// call is recorded as ran or, per OutcomeFailed, as failed because the
	// run cancelled before it finished. Either way it is on the record.
	if got.Verdict.String() != verdictWant {
		t.Errorf("span verdict %v, want %s", got.Verdict, verdictWant)
	}
	switch got.Outcome {
	case observability.OutcomeRan:
	case observability.OutcomeFailed:
		if !strings.Contains(got.Error, "canceled") {
			t.Errorf("failed span error %q, want the cancellation", got.Error)
		}
	default:
		t.Errorf("span outcome %q, want ran or failed", got.Outcome)
	}
	if got.Node != "work" || got.Attempt != 1 {
		t.Errorf("span node %q attempt %d, want work attempt 1: the context's values must survive", got.Node, got.Attempt)
	}
}

// An allowed call whose run is cancelled while its handler runs is still
// traced.
func TestDispatchTracesACallWhoseRunWasCancelledMidHandler(t *testing.T) {
	tr, rec, ran, cancel := cancellingRig(t, []string{"write"}, nil)
	ctx, c := context.WithCancel(threadContext(t, "t1"))
	*cancel = c
	tr.Dispatch(ctx, Call{Tool: "write"})
	tracedDespiteCancel(t, rec, *ran, "allow")
}

// So is an approved call whose run is cancelled while its handler runs.
func TestFinishTracesAnApprovedCallWhoseRunWasCancelledMidHandler(t *testing.T) {
	tr, rec, ran, cancel := cancellingRig(t, nil, []string{"write"})
	ctx, c := context.WithCancel(threadContext(t, "t1"))
	*cancel = c
	call := Call{Tool: "write"}
	_, ask, err := tr.Dispatch(ctx, call)
	if err != nil || ask == nil {
		t.Fatalf("Dispatch = %v, %v, want an ask", ask, err)
	}
	tr.Finish(ctx, call, *ask, observability.AskOutcome{Approved: true, Latency: 1})
	tracedDespiteCancel(t, rec, *ran, "ask")
}
