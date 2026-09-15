package tools

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
)

// testTimeout is what every tool in this file declares. It is short
// enough that a test waiting the whole of it costs nothing, and long
// enough that a loaded machine cannot mistake a slow scheduler for an
// expired deadline.
const testTimeout = 100 * time.Millisecond

// hangingTool blocks until release is closed, which no test does until
// its cleanup. A sleep would be a race against the scheduler and would
// prove only that a slow tool eventually finishes. This one genuinely
// never returns on its own, which is the case a timeout exists for.
//
// The release channel is what keeps the abandoned goroutine from
// outliving the test: dispatch leaves it running by design, and cleanup
// lets it finish rather than leaving it parked for the rest of the
// package's run.
func hangingTool(t *testing.T, name string) (Tool, chan struct{}) {
	t.Helper()
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	return Tool{
		Name:     name,
		Channels: []string{"result"},
		Timeout:  testTimeout,
		Surface:  func(map[string]any) string { return name },
		Handler: func(_ context.Context, _ map[string]any) (engine.Writes, error) {
			<-release
			return engine.Writes{"result": "the call that never came back"}, nil
		},
	}, release
}

func timeoutRunner(t *testing.T, rec observability.Recorder, tools ...Tool) *ToolRunner {
	t.Helper()
	reg := NewRegistry()
	allow := make([]string, 0, len(tools))
	for _, tool := range tools {
		mustRegister(t, reg, tool)
		allow = append(allow, tool.Name)
	}
	tr, err := NewToolRunner(reg, mustRuleSet(t, nil, nil, allow), rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}
	return tr
}

// The bead's own case, at the chokepoint: before this change Dispatch sat
// inside the Handler until the test binary's alarm killed the process.
func TestDispatchAbandonsAToolThatRunsPastItsTimeout(t *testing.T) {
	hang, _ := hangingTool(t, "hang")
	rec := &spyRecorder{}
	tr := timeoutRunner(t, rec, hang)

	start := time.Now()
	writes, ask, err := tr.Dispatch(threadContext(t, "t1"), Call{Tool: "hang"})
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("Dispatch returned no error for a Handler that never returns")
	}
	var timedOut *TimeoutError
	if !errors.As(err, &timedOut) {
		t.Fatalf("error = %v (%T), want a *TimeoutError", err, err)
	}
	if timedOut.Tool != "hang" || timedOut.Surface != "hang" || timedOut.Timeout != testTimeout {
		t.Errorf("TimeoutError = %+v, want the tool, its surface and its declared timeout", timedOut)
	}
	if writes != nil || ask != nil {
		t.Errorf("writes = %v, ask = %v, want neither from an abandoned call", writes, ask)
	}
	if elapsed < testTimeout {
		t.Errorf("returned after %s, before the %s timeout could have expired", elapsed, testTimeout)
	}
	// Generous, because this asserts only that the call did not sit there.
	if elapsed > 10*testTimeout {
		t.Errorf("returned after %s, far past the %s timeout", elapsed, testTimeout)
	}
}

// internal/observability/README.md calls tracing every dispatched call a
// hard requirement, and is explicit that the instinct to trace only what
// ran is what throws the data away. A call killed on its timeout is the
// sharpest version of that instinct, so it gets its own test.
func TestATimedOutCallIsStillTraced(t *testing.T) {
	hang, _ := hangingTool(t, "hang")
	rec := &spyRecorder{}
	tr := timeoutRunner(t, rec, hang)

	if _, _, err := tr.Dispatch(threadContext(t, "t1"), Call{Tool: "hang"}); err == nil {
		t.Fatal("want a timeout error")
	}

	spans := rec.all()
	if len(spans) != 1 {
		t.Fatalf("recorded %d spans, want exactly 1 for the abandoned call", len(spans))
	}
	got := spans[0]
	if got.SessionID != "t1" {
		t.Errorf("SessionID = %q, want the run's thread id", got.SessionID)
	}
	if got.Tool != "hang" || got.Surface != "hang" {
		t.Errorf("span identifies %s(%s), want hang(hang)", got.Tool, got.Surface)
	}
	// Allow is the verdict permissions actually returned, and the span
	// records verdicts. Recording a Deny here would name the allowing
	// rule as the one that refused the call, which is the opposite of
	// what happened and exactly the sort of fact the retrospective
	// advisor cannot recover from.
	if got.Verdict != permissions.VerdictAllow {
		t.Errorf("Verdict = %v, want allow: permissions allowed this call, the tool is what failed", got.Verdict)
	}
	if got.Rule == nil || got.Rule.Tool != "hang" {
		t.Errorf("Rule = %v, want the rule that allowed the call", got.Rule)
	}
	if got.Ask != nil || got.Abandoned {
		t.Errorf("span carries ask state (%v, abandoned=%v), and this was never an ask", got.Ask, got.Abandoned)
	}
	// What followed the allow goes beside it, not in place of it. This is
	// the field that lets the advisor tell a rule that allows a tool that
	// hangs from one that allows a tool that works.
	if got.Outcome != observability.OutcomeTimedOut {
		t.Errorf("Outcome = %q, want %q", got.Outcome, observability.OutcomeTimedOut)
	}
}

// One tool, three fates, and the verdict and rule the same on all three:
// the outcome is the only thing that tells a call that worked from one
// whose Handler failed or that was abandoned, and none of the three is
// recorded as a denial by the rule that allowed it.
func TestWhatFollowedAnAllowedCallIsOnItsSpan(t *testing.T) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	fates := Tool{
		Name:     "fates",
		Channels: []string{"result"},
		Timeout:  testTimeout,
		Surface:  func(map[string]any) string { return "fates" },
		Handler: func(_ context.Context, args map[string]any) (engine.Writes, error) {
			switch args["fate"] {
			case "fail":
				return nil, errors.New("the handler failed")
			case "hang":
				<-release
			}
			return engine.Writes{"result": "ok"}, nil
		},
	}
	rec := &spyRecorder{}
	tr := timeoutRunner(t, rec, fates)

	want := []observability.Outcome{observability.OutcomeRan, observability.OutcomeFailed, observability.OutcomeTimedOut}
	for _, fate := range []string{"ran", "fail", "hang"} {
		_, _, err := tr.Dispatch(threadContext(t, "t1"), Call{Tool: "fates", Args: map[string]any{"fate": fate}})
		if (err != nil) != (fate != "ran") {
			t.Fatalf("fate %s: Dispatch error = %v", fate, err)
		}
	}

	spans := rec.all()
	if len(spans) != len(want) {
		t.Fatalf("recorded %d spans, want %d", len(spans), len(want))
	}
	for i, got := range spans {
		if got.Verdict != permissions.VerdictAllow || got.Rule == nil || got.Rule.Tool != "fates" {
			t.Errorf("span %d: verdict=%v rule=%v, want the allow and the rule that gave it on every fate", i, got.Verdict, got.Rule)
		}
		if got.Outcome != want[i] {
			t.Errorf("span %d: Outcome = %q, want %q", i, got.Outcome, want[i])
		}
	}
}

const hangGraph = `
version: v1
name: hanging_tool
entry: work
state:
  result:    string
  recovered: string
nodes:
  work:  { kind: tool, tool: hang }
  after: { kind: tool, tool: recover_marker }
edges:
  work:
    error: after
`

// The acceptance criterion end to end: the node fails through its error
// route, the span records the call, and the run reaches a terminal state
// instead of hanging.
func TestATimedOutToolNodeTakesItsErrorRouteAndTheRunContinues(t *testing.T) {
	hang, _ := hangingTool(t, "hang")
	marker := Tool{
		Name:     "recover_marker",
		Channels: []string{"recovered"},
		Surface:  func(map[string]any) string { return "" },
		Handler: func(context.Context, map[string]any) (engine.Writes, error) {
			return engine.Writes{"recovered": "yes"}, nil
		},
	}
	rec := &spyRecorder{}
	tr := timeoutRunner(t, rec, hang, marker)

	g, err := engine.Load([]byte(hangGraph), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	e := &engine.Executor{Graph: g, Runner: tr, Checkpointer: engine.NewMemoryCheckpointer()}

	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded via the error route", final.Status)
	}
	if v, _ := final.State.Get("recovered"); v != "yes" {
		t.Errorf("recovered = %v, want the error route to have run", v)
	}
	if v, _ := final.State.Get("result"); v != "" {
		t.Errorf("result = %v, want unset: an abandoned call's writes are discarded", v)
	}
	if spans := rec.all(); len(spans) != 2 || spans[0].Tool != "hang" {
		t.Errorf("spans = %+v, want the abandoned hang call and the fallback's own", spans)
	}
}

// A timeout is not a denial, and the distinction is load-bearing:
// internal/agents reports a *DeniedError back to the model and lets the
// loop carry on, which for a hang would buy another full timeout per
// attempt.
func TestATimeoutIsNotADenial(t *testing.T) {
	hang, _ := hangingTool(t, "hang")
	tr := timeoutRunner(t, &spyRecorder{}, hang)

	_, _, err := tr.Dispatch(threadContext(t, "t1"), Call{Tool: "hang"})
	var denied *DeniedError
	if errors.As(err, &denied) {
		t.Fatalf("a timeout came back as %T, which agent loops feed back to the model as a refusal to retry", denied)
	}
}

// An approved call runs under the same timeout an allowed one does. The
// resume path calls the Handler through its own line of code, so it needs
// its own proof that the line goes through execute.
func TestFinishAbandonsAnApprovedCallThatRunsPastItsTimeout(t *testing.T) {
	hang, _ := hangingTool(t, "hang")
	rec := &spyRecorder{}
	reg := NewRegistry()
	mustRegister(t, reg, hang)
	// An empty RuleSet defaults every call to Ask.
	tr, err := NewToolRunner(reg, permissions.RuleSet{}, rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}
	ctx := threadContext(t, "t1")

	_, ask, err := tr.Dispatch(ctx, Call{Tool: "hang"})
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if ask == nil {
		t.Fatal("want an ask from an empty rule set")
	}

	start := time.Now()
	_, err = tr.Finish(ctx, Call{Tool: "hang"}, *ask, observability.AskOutcome{Approved: true, Latency: time.Second})
	elapsed := time.Since(start)

	var timedOut *TimeoutError
	if !errors.As(err, &timedOut) {
		t.Fatalf("Finish error = %v (%T), want a *TimeoutError", err, err)
	}
	if elapsed < testTimeout {
		t.Errorf("Finish returned after %s, before the %s timeout could have expired", elapsed, testTimeout)
	}
	// The person's wait is not spent against the tool's timeout. Latency
	// above is ten times it, and the call still got its full run.
	spans := rec.all()
	if len(spans) != 1 {
		t.Fatalf("recorded %d spans, want the one ask span", len(spans))
	}
	if spans[0].Verdict != permissions.VerdictAsk || spans[0].Ask == nil || !spans[0].Ask.Approved {
		t.Errorf("span = %+v, want an approved ask span for the abandoned call", spans[0])
	}
}

// A tool that returns inside its timeout is untouched by any of this.
func TestAToolThatFinishesInTimeIsUnaffected(t *testing.T) {
	rec := &spyRecorder{}
	tr := timeoutRunner(t, rec, Uppercase)

	writes, ask, err := tr.Dispatch(threadContext(t, "t1"), Call{Tool: "uppercase", Args: map[string]any{"text": "hello"}})
	if err != nil || ask != nil {
		t.Fatalf("Dispatch = (%v, %v, %v), want the writes", writes, ask, err)
	}
	if writes["result"] != "HELLO" {
		t.Errorf("result = %v, want HELLO", writes["result"])
	}
}

// The default is what covers a tool whose author never thought about a
// timeout, which is every tool written before this existed.
func TestAToolDeclaringNoTimeoutGetsTheDefault(t *testing.T) {
	declared := Tool{
		Name:    "declared",
		Timeout: 5 * time.Second,
		Surface: func(map[string]any) string { return "" },
		Handler: func(context.Context, map[string]any) (engine.Writes, error) { return nil, nil },
	}
	silent := Tool{
		Name:    "silent",
		Surface: func(map[string]any) string { return "" },
		Handler: func(context.Context, map[string]any) (engine.Writes, error) { return nil, nil },
	}
	if got := declared.timeout(); got != 5*time.Second {
		t.Errorf("declared.timeout() = %s, want the declared 5s", got)
	}
	if got := silent.timeout(); got != DefaultToolTimeout {
		t.Errorf("silent.timeout() = %s, want DefaultToolTimeout %s", got, DefaultToolTimeout)
	}
	if DefaultToolTimeout <= 0 {
		t.Fatalf("DefaultToolTimeout = %s, which would abandon every call that takes the default", DefaultToolTimeout)
	}
}

// The default really is the deadline a call gets, not just what the
// accessor reports. A tool whose default has been shortened for the test
// is the only way to see it land without waiting the real thirty seconds,
// so this asserts the wiring through a Handler that reads its own
// deadline instead.
func TestTheDefaultTimeoutReachesTheHandlersDeadline(t *testing.T) {
	var deadline time.Time
	var ok bool
	probe := Tool{
		Name:    "probe",
		Surface: func(map[string]any) string { return "" },
		Handler: func(ctx context.Context, _ map[string]any) (engine.Writes, error) {
			deadline, ok = ctx.Deadline()
			return nil, nil
		},
	}
	tr := timeoutRunner(t, &spyRecorder{}, probe)

	before := time.Now()
	if _, _, err := tr.Dispatch(threadContext(t, "t1"), Call{Tool: "probe"}); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if !ok {
		t.Fatal("the Handler was handed a context with no deadline")
	}
	// The deadline is set inside Dispatch, a moment after before, so the
	// gap is the default plus however long the lookup and the permission
	// check took.
	got := deadline.Sub(before)
	if got < DefaultToolTimeout || got > DefaultToolTimeout+time.Second {
		t.Errorf("deadline is %s out, want about the %s default", got, DefaultToolTimeout)
	}
}

// A negative timeout expires before the Handler starts, so every call to
// the tool would be abandoned having done nothing. Registration is where
// the author is standing and where the other unusable shapes are already
// refused.
func TestRegistryRejectsANegativeTimeout(t *testing.T) {
	err := NewRegistry().Register(Tool{
		Name:    "backwards",
		Timeout: -time.Second,
		Surface: func(map[string]any) string { return "" },
		Handler: func(context.Context, map[string]any) (engine.Writes, error) { return nil, nil },
	})
	if err == nil {
		t.Fatal("want an error registering a tool with a negative timeout")
	}
}

// A Handler that panics still unwinds through its caller, rather than
// taking the process down from the goroutine execute runs it on.
func TestAPanickingHandlerStillPanicsTheCaller(t *testing.T) {
	boom := Tool{
		Name:    "boom",
		Surface: func(map[string]any) string { return "" },
		Handler: func(context.Context, map[string]any) (engine.Writes, error) {
			panic("handler exploded")
		},
	}
	tr := timeoutRunner(t, &spyRecorder{}, boom)

	defer func() {
		p := recover()
		if p == nil {
			t.Fatal("the panic never reached the caller")
		}
		if s, _ := p.(string); s != "handler exploded" {
			t.Errorf("recovered %v, want the Handler's own panic value", p)
		}
	}()
	_, _, _ = tr.Dispatch(threadContext(t, "t1"), Call{Tool: "boom"})
}
