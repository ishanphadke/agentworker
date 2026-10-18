package tools

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
)

// threadContext returns a context carrying threadID the way the engine
// hands one to a Runner, by running a one-node graph and keeping the
// context its Runner was called with. engine.ThreadID has no exported
// setter, and the node-free path is only ever called from inside a Runner
// anyway, so this is the context it really sees.
func threadContext(t *testing.T, threadID string) context.Context {
	t.Helper()
	g, err := engine.Load([]byte(uppercaseGraph), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	var captured context.Context
	e := &engine.Executor{
		Graph: g,
		Runner: engine.RunnerFunc(func(ctx context.Context, _ *engine.Node, _ *engine.State) (engine.Result, error) {
			captured = ctx
			return engine.Result{}, nil
		}),
		Checkpointer: engine.NewMemoryCheckpointer(),
	}
	if _, err := e.Run(context.Background(), threadID); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if id, _ := engine.ThreadID(captured); id != threadID {
		t.Fatalf("captured thread id %q, want %q", id, threadID)
	}
	return captured
}

// uppercaseCall is the call an agent loop would make once the model named
// uppercase and gave it "hello". uppercaseNode and uppercaseState are the
// same call in node shape: a tool node reading its text argument out of
// the text channel, over a state holding "hello" there.
var uppercaseCall = Call{Tool: "uppercase", Args: map[string]any{"text": "hello"}}

func uppercaseNode() *engine.Node {
	return &engine.Node{ID: "work", Kind: engine.KindTool, Tool: &engine.ToolNode{Tool: "uppercase", Args: map[string]string{"text": "text"}}}
}

func uppercaseState(t *testing.T) *engine.State {
	t.Helper()
	channels := []engine.Channel{{Name: "text", Type: engine.TypeString}, {Name: "result", Type: engine.TypeString}}
	s := engine.NewState(channels)
	if err := s.Merge(channels, map[string]engine.Writes{"seed": {"text": "hello"}}); err != nil {
		t.Fatalf("seeding state: %v", err)
	}
	return s
}

// sameSpan compares two spans as dispatch built them, ignoring what the
// recorder assigned or the clock measured: Seq is position in the
// recorder, Time is its clock, and Duration is how long this run of the
// call happened to take.
func sameSpan(a, b observability.Span) bool {
	a.Seq, b.Seq = 0, 0
	a.Time, b.Time = time.Time{}, time.Time{}
	a.Duration, b.Duration = 0, 0
	return reflect.DeepEqual(a, b)
}

// Run is Dispatch with a node in front of it, and the proof is that the
// same call through each leaves the same writes and the same span. If the
// two paths ever drift, this is the test that notices.
func TestRunIsDispatchWithANodeInFront(t *testing.T) {
	ctx := threadContext(t, "t1")
	rec := &spyRecorder{}
	tr := freshRunner(t, mustRuleSet(t, nil, nil, []string{"uppercase(hel*)"}), rec)

	res, err := tr.Run(ctx, uppercaseNode(), uppercaseState(t))
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	writes, ask, err := tr.Dispatch(ctx, uppercaseCall)
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if ask != nil {
		t.Fatalf("Dispatch asked (%+v), want an allowed call", *ask)
	}

	if v := writes["result"]; v != "HELLO" {
		t.Errorf("Dispatch wrote result = %v, want HELLO", v)
	}
	if !reflect.DeepEqual(res.Writes, writes) {
		t.Errorf("Run wrote %v, Dispatch wrote %v, want the same", res.Writes, writes)
	}
	spans := rec.all()
	if len(spans) != 2 {
		t.Fatalf("recorded %d spans, want 2, one per path", len(spans))
	}
	if spans[0].Verdict != permissions.VerdictAllow || spans[0].Rule == nil {
		t.Errorf("span = %+v, want an allow naming the rule that matched", spans[0])
	}
	if !sameSpan(spans[0], spans[1]) {
		t.Errorf("Run recorded %+v, Dispatch recorded %+v, want the same span", spans[0], spans[1])
	}
}

// Resume is Finish with a node in front of it, proved the same way: one
// approved ask through each, same writes, same span. The node path is
// resumed with exactly what Run parked, so this also checks that what Run
// parks is what Dispatch returns.
func TestResumeIsFinishWithANodeInFront(t *testing.T) {
	ctx := threadContext(t, "t1")
	rec := &spyRecorder{}
	tr := freshRunner(t, mustRuleSet(t, nil, []string{"uppercase(hel*)"}, nil), rec)
	const waited = 1500 * time.Millisecond

	parked, err := tr.Run(ctx, uppercaseNode(), uppercaseState(t))
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !parked.Park {
		t.Fatal("Run did not park, want an ask")
	}
	_, ask, err := tr.Dispatch(ctx, uppercaseCall)
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if ask == nil {
		t.Fatal("Dispatch returned no Ask, want one")
	}
	if len(rec.all()) != 0 {
		t.Fatalf("recorded %d spans, want none before either ask resolves", len(rec.all()))
	}

	res, err := tr.Resume(ctx, uppercaseNode(), uppercaseState(t), engine.Answer{
		Node:    "work",
		Route:   RouteApprove,
		Payload: parked.ParkPayload,
		Waited:  waited,
	})
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	writes, err := tr.Finish(ctx, uppercaseCall, *ask, observability.AskOutcome{Approved: true, Latency: waited})
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}

	if v := writes["result"]; v != "HELLO" {
		t.Errorf("Finish wrote result = %v, want HELLO", v)
	}
	if !reflect.DeepEqual(res.Writes, writes) {
		t.Errorf("Resume wrote %v, Finish wrote %v, want the same", res.Writes, writes)
	}
	spans := rec.all()
	if len(spans) != 2 {
		t.Fatalf("recorded %d spans, want 2, one per path", len(spans))
	}
	if spans[0].Verdict != permissions.VerdictAsk || spans[0].Ask == nil || !spans[0].Ask.Approved {
		t.Errorf("span = %+v, want an approved ask", spans[0])
	}
	if !sameSpan(spans[0], spans[1]) {
		t.Errorf("Resume recorded %+v, Finish recorded %+v, want the same span", spans[0], spans[1])
	}
}

// The third outcome. A call permissions want a person to decide on comes
// back as an Ask rather than running or being traced, and it is the
// caller's to keep: here it goes through JSON the way an agent loop's park
// payload would, and comes back to a fresh ToolRunner the way a restart
// would. Finish with an approval then runs the tool and records the call's
// one span: an Ask carrying the person's answer, the wait the engine
// measured, and the rule they were asked about.
//
// The second ToolRunner's rules deny uppercase outright. They are not
// consulted: the check happened once, at Dispatch, and the span names the
// ask rule the person answered rather than whatever is configured now.
func TestDispatchAsksAsAValueAndFinishRecordsTheOneAskSpan(t *testing.T) {
	ctx := threadContext(t, "t1")
	rec := &spyRecorder{}

	writes, ask, err := freshRunner(t, mustRuleSet(t, nil, []string{"uppercase(hel*)"}, nil), rec).Dispatch(ctx, uppercaseCall)
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if ask == nil {
		t.Fatal("Dispatch returned no Ask, want one: uppercase(hel*) requires approval")
	}
	if writes != nil {
		t.Errorf("Dispatch wrote %v, want nothing: an asked call must not run", writes)
	}
	if ask.Tool != "uppercase" || ask.Surface != "hello" || ask.Rule != "uppercase(hel*)" {
		t.Errorf("Ask = %+v, want uppercase, hello, uppercase(hel*)", *ask)
	}
	if len(rec.all()) != 0 {
		t.Fatalf("recorded %d spans, want none before the ask resolves", len(rec.all()))
	}

	encoded, err := json.Marshal(ask)
	if err != nil {
		t.Fatalf("encoding the ask: %v", err)
	}
	var kept Ask
	if err := json.Unmarshal(encoded, &kept); err != nil {
		t.Fatalf("decoding the ask: %v", err)
	}

	const waited = 2 * time.Second
	writes, err = freshRunner(t, mustRuleSet(t, []string{"uppercase"}, nil, nil), rec).Finish(ctx, uppercaseCall, kept, observability.AskOutcome{Approved: true, Latency: waited})
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if v := writes["result"]; v != "HELLO" {
		t.Errorf("result = %v, want HELLO: approval should let the tool actually run", v)
	}

	spans := rec.all()
	if len(spans) != 1 {
		t.Fatalf("recorded %d spans, want exactly 1, recorded only at Finish", len(spans))
	}
	span := spans[0]
	if span.SessionID != "t1" || span.Tool != "uppercase" || span.Surface != "hello" {
		t.Errorf("span session/tool/surface = %q/%q/%q, want t1/uppercase/hello", span.SessionID, span.Tool, span.Surface)
	}
	if span.Verdict != permissions.VerdictAsk {
		t.Errorf("verdict = %v, want ask", span.Verdict)
	}
	if span.Ask == nil || !span.Ask.Approved || span.Ask.Latency != waited {
		t.Errorf("Ask = %+v, want approved after %v", span.Ask, waited)
	}
	if span.Rule == nil || span.Rule.String() != "uppercase(hel*)" {
		t.Errorf("Rule = %v, want the ask rule Dispatch matched, not the deny rule in force at Finish", span.Rule)
	}
}

// The person can say no. Finish then runs nothing, returns the same
// *DeniedError a Deny verdict would, and still records the one Ask span,
// now carrying the denial.
func TestFinishDeniedRunsNothingAndRecordsTheDenial(t *testing.T) {
	ctx := threadContext(t, "t1")
	rec := &spyRecorder{}
	tr := freshRunner(t, permissions.RuleSet{}, rec)

	_, ask, err := tr.Dispatch(ctx, uppercaseCall)
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if ask == nil {
		t.Fatal("Dispatch returned no Ask, want one: an empty RuleSet defaults to ask")
	}

	writes, err := tr.Finish(ctx, uppercaseCall, *ask, observability.AskOutcome{Approved: false, Latency: time.Second})
	var denied *DeniedError
	if !errors.As(err, &denied) {
		t.Fatalf("Finish err = %v, want a *DeniedError", err)
	}
	if denied.Tool != "uppercase" || denied.Surface != "hello" {
		t.Errorf("DeniedError = %+v, want it to name uppercase/hello", denied)
	}
	if writes != nil {
		t.Errorf("Finish wrote %v, want nothing: a denied call must not run", writes)
	}

	spans := rec.all()
	if len(spans) != 1 {
		t.Fatalf("recorded %d spans, want exactly 1", len(spans))
	}
	if spans[0].Verdict != permissions.VerdictAsk || spans[0].Ask == nil || spans[0].Ask.Approved {
		t.Errorf("span = %+v, want a recorded denial", spans[0])
	}
	if spans[0].Rule != nil {
		t.Errorf("Rule = %v, want nil: no configured rule matched", spans[0].Rule)
	}
}

// Finish runs what the person approved and nothing else. A caller that
// hands back a different call from the one it was asked about is a bug in
// the caller, and the call fails without running and without a span rather
// than letting one approval stand for another.
func TestFinishRejectsACallThatIsNotTheOneAsked(t *testing.T) {
	ctx := threadContext(t, "t1")
	rec := &spyRecorder{}
	tr := freshRunner(t, permissions.RuleSet{}, rec)

	_, ask, err := tr.Dispatch(ctx, uppercaseCall)
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if ask == nil {
		t.Fatal("Dispatch returned no Ask, want one")
	}

	other := Call{Tool: "uppercase", Args: map[string]any{"text": "goodbye"}}
	writes, err := tr.Finish(ctx, other, *ask, observability.AskOutcome{Approved: true, Latency: time.Second})
	if err == nil {
		t.Fatal("want an error finishing a call the ask was not raised for")
	}
	if writes != nil {
		t.Errorf("Finish wrote %v, want nothing: the approval was for a different call", writes)
	}
	if len(rec.all()) != 0 {
		t.Errorf("recorded %d spans, want none: nothing was dispatched", len(rec.all()))
	}
}

// The park payload's shape grew from {rule} to {tool, surface, rule} when
// Finish gained the call-identity check above. A checkpoint parked in the
// old shape still decodes, since the missing keys are simply absent, so
// the mismatch surfaces at the identity check rather than at the decode.
// This pins which of the two it is, because the README says so.
func TestAParkPayloadInTheOldShapeIsRejectedByTheIdentityCheck(t *testing.T) {
	ctx := threadContext(t, "t1")
	rec := &spyRecorder{}
	tr := freshRunner(t, permissions.RuleSet{}, rec)

	var old Ask
	if err := json.Unmarshal([]byte(`{"rule":"uppercase"}`), &old); err != nil {
		t.Fatalf("the old payload shape no longer decodes at all: %v", err)
	}
	if old.Tool != "" || old.Surface != "" {
		t.Fatalf("old payload decoded to %+v, want empty tool and surface", old)
	}

	writes, err := tr.Finish(ctx, uppercaseCall, old, observability.AskOutcome{Approved: true, Latency: time.Second})
	if err == nil {
		t.Fatal("want an error finishing against a payload that never recorded its call")
	}
	if writes != nil {
		t.Errorf("Finish wrote %v, want nothing", writes)
	}
	if len(rec.all()) != 0 {
		t.Errorf("recorded %d spans, want none: nothing was dispatched", len(rec.all()))
	}
}

// A tool that will not build a surface (Tool.SurfaceOrRefuse) is refused
// before any rule is consulted: the Handler never runs, the caller gets a
// *DeniedError with no rule and no surface, and the one span says deny
// with no rule and no surface, since nothing was matched against
// anything. The allow rule here would match any surface at all, so a
// dispatch that evaluated anyway would show up as an allow. Finish,
// handed such a call for an ask raised earlier, cannot check it against
// that ask and fails loudly, running and recording nothing, the way a
// call that rebuilds to a different surface does.
func TestARefusedSurfaceIsADenyWithNoRuleAndCannotFinishAnAsk(t *testing.T) {
	ctx := threadContext(t, "refused-surface")
	ran := false
	refusing := Tool{
		Name: "refusing",
		SurfaceOrRefuse: func(args map[string]any) (string, error) {
			if args["ok"] == true {
				return "fine", nil
			}
			return "", errors.New("the argument cannot be confirmed")
		},
		Handler: func(context.Context, map[string]any) (engine.Writes, error) {
			ran = true
			return engine.Writes{"result": "ran"}, nil
		},
	}
	reg := NewRegistry()
	mustRegister(t, reg, refusing)
	rec := &spyRecorder{}
	tr, err := NewToolRunner(reg, mustRuleSet(t, nil, nil, []string{"refusing(*)"}), rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}
	call := Call{Tool: "refusing", Args: map[string]any{"ok": false}}

	writes, ask, err := tr.Dispatch(ctx, call)
	var denied *DeniedError
	if !errors.As(err, &denied) {
		t.Fatalf("Dispatch = writes %v, ask %v, err %v; want a *DeniedError", writes, ask, err)
	}
	if denied.Tool != "refusing" || denied.Rule != nil || denied.Surface != "" {
		t.Errorf("DeniedError = %+v, want tool refusing with no rule and no surface: nothing was matched", denied)
	}
	if !strings.Contains(denied.Reason, "the argument cannot be confirmed") {
		t.Errorf("DeniedError reason = %q, want the tool's own reason", denied.Reason)
	}
	if ran {
		t.Error("the Handler ran for a call that was refused before any verdict")
	}
	spans := rec.all()
	if len(spans) != 1 {
		t.Fatalf("recorded %d spans, want exactly one: a refused call is traced like any other", len(spans))
	}
	if s := spans[0]; s.Tool != "refusing" || s.Verdict != permissions.VerdictDeny || s.Rule != nil || s.Surface != "" {
		t.Errorf("recorded span %+v, want a refusing deny with no rule and no surface", s)
	}

	_, err = tr.Finish(ctx, call, Ask{Tool: "refusing", Surface: "fine", Rule: "refusing(fine)"}, observability.AskOutcome{Approved: true, Latency: time.Second})
	if err == nil {
		t.Fatal("Finish ran a call whose surface cannot be rebuilt, want a refusal to check it against the ask")
	}
	if errors.As(err, &denied) {
		t.Errorf("Finish err = %v, want a plain error rather than a denial: nothing was decided", err)
	}
	if !strings.Contains(err.Error(), "refused to build a surface") {
		t.Errorf("Finish err = %q, want it to say the surface could not be built", err)
	}
	if ran {
		t.Error("the Handler ran from Finish for a call whose surface cannot be rebuilt")
	}
	if len(rec.all()) != 1 {
		t.Errorf("Finish recorded a span for a call it could not check against its ask: %d spans, want the one from Dispatch", len(rec.all()))
	}
}

// A Handler that refuses the call's arguments comes back as an
// *ArgumentError carrying the tool's name, with the Allow span recorded
// and its outcome failed: permissions allowed the call and the tool is
// what turned it down, so recording a deny here would name the allowing
// rule as the one that refused it. The error stays an ordinary node
// failure, which is what keeps a tool node routing around it as before.
// Only internal/agents, whose caller can pick different arguments,
// treats it as an invitation.
func TestDispatchReportsAHandlersArgumentRefusalAsAnArgumentError(t *testing.T) {
	reg := NewRegistry()
	inner := errors.New("a block write needs a label")
	if err := reg.Register(Tool{
		Name:    "fussy",
		Surface: func(map[string]any) string { return "s" },
		Handler: func(context.Context, map[string]any) (engine.Writes, error) {
			return nil, Invalid(inner)
		},
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	rec := &spyRecorder{}
	tr, err := NewToolRunner(reg, mustRuleSet(t, nil, nil, []string{"fussy"}), rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}

	_, ask, err := tr.Dispatch(threadContext(t, "t1"), Call{Tool: "fussy"})
	if ask != nil {
		t.Fatalf("Dispatch asked, want it to report the refusal")
	}
	var invalid *ArgumentError
	if !errors.As(err, &invalid) {
		t.Fatalf("Dispatch err = %v, want an *ArgumentError", err)
	}
	if invalid.Tool != "fussy" {
		t.Errorf("ArgumentError.Tool = %q, want the dispatcher to have stamped it", invalid.Tool)
	}
	if !errors.Is(err, inner) {
		t.Errorf("err = %v, want the handler's own error still in the chain", err)
	}
	if !strings.Contains(err.Error(), "fussy") || !strings.Contains(err.Error(), inner.Error()) {
		t.Errorf("err = %q, want it to name the tool and say what was wrong", err)
	}
	// A denial is a different thing and must not be mistaken for one:
	// the rules allowed this call.
	var denied *DeniedError
	if errors.As(err, &denied) {
		t.Errorf("err = %v, want it not to read as a denial", err)
	}

	spans := rec.all()
	if len(spans) != 1 {
		t.Fatalf("recorded %d spans, want one: %+v", len(spans), spans)
	}
	if spans[0].Verdict != permissions.VerdictAllow || spans[0].Outcome != observability.OutcomeFailed {
		t.Errorf("span = %v/%v, want allow with a failed outcome", spans[0].Verdict, spans[0].Outcome)
	}
}
