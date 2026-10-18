package observability

import (
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/permissions"
)

func TestSpanValidate(t *testing.T) {
	rule := &permissions.Rule{Tool: "shell", Pattern: "rm *"}
	allowRule := &permissions.Rule{Tool: "shell", Pattern: "ls"}

	tests := []struct {
		name    string
		span    Span
		wantErr bool
	}{
		{
			name: "well formed deny",
			span: Span{SessionID: "s1", Tool: "shell", Surface: "rm -rf /", Verdict: permissions.VerdictDeny, Rule: rule},
		},
		{
			name: "well formed allow with no rule",
			span: Span{SessionID: "s1", Tool: "web_fetch", Verdict: permissions.VerdictAllow},
		},
		{
			name: "well formed ask carries an outcome",
			span: Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictAsk, Ask: &AskOutcome{Approved: true, Latency: time.Second}},
		},
		{
			name:    "missing session id",
			span:    Span{Tool: "shell", Verdict: permissions.VerdictAllow},
			wantErr: true,
		},
		{
			name:    "missing tool name",
			span:    Span{SessionID: "s1", Verdict: permissions.VerdictAllow},
			wantErr: true,
		},
		{
			name:    "unknown verdict",
			span:    Span{SessionID: "s1", Tool: "shell", Verdict: permissions.Verdict(99)},
			wantErr: true,
		},
		{
			name:    "ask verdict with no outcome",
			span:    Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictAsk},
			wantErr: true,
		},
		{
			name:    "deny verdict carrying an ask outcome",
			span:    Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictDeny, Ask: &AskOutcome{}},
			wantErr: true,
		},
		{
			name:    "allow verdict carrying an ask outcome",
			span:    Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictAllow, Ask: &AskOutcome{}},
			wantErr: true,
		},
		{
			name: "well formed abandoned ask on a tool call",
			span: Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictAsk, Abandoned: true, Waited: time.Hour},
		},
		{
			name: "well formed abandoned ask with no tool call, an authored human review node timing out",
			span: Span{SessionID: "s1", Verdict: permissions.VerdictAsk, Abandoned: true, Waited: 72 * time.Hour},
		},
		{
			name:    "abandoned ask also carrying an answered outcome",
			span:    Span{SessionID: "s1", Verdict: permissions.VerdictAsk, Abandoned: true, Ask: &AskOutcome{Approved: true}},
			wantErr: true,
		},
		{
			name:    "abandoned true on a verdict other than ask",
			span:    Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictAllow, Abandoned: true},
			wantErr: true,
		},
		{
			name:    "abandoned true on a deny verdict with no tool name either",
			span:    Span{SessionID: "s1", Verdict: permissions.VerdictDeny, Abandoned: true},
			wantErr: true,
		},
		{
			name: "well formed answered ask with no tool call, an authored human review node a person decided",
			span: Span{SessionID: "s1", Verdict: permissions.VerdictAsk, Ask: &AskOutcome{Approved: true, Latency: time.Hour}},
		},
		{
			name:    "answered ask with a surface but no tool name",
			span:    Span{SessionID: "s1", Surface: "rm -rf /", Verdict: permissions.VerdictAsk, Ask: &AskOutcome{Approved: true, Latency: time.Hour}},
			wantErr: true,
		},
		{
			name:    "ask with no tool name and no answer either way",
			span:    Span{SessionID: "s1", Verdict: permissions.VerdictAsk},
			wantErr: true,
		},
		{
			name:    "abandoned ask recording no wait at all",
			span:    Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictAsk, Abandoned: true},
			wantErr: true,
		},
		{
			name:    "answered ask carrying a wait as well as its latency",
			span:    Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictAsk, Ask: &AskOutcome{Latency: time.Second}, Waited: time.Hour},
			wantErr: true,
		},
		{
			name:    "allow verdict carrying a wait",
			span:    Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictAllow, Waited: time.Hour},
			wantErr: true,
		},
		{
			name:    "abandoned ask with a surface but no tool name",
			span:    Span{SessionID: "s1", Surface: "rm -rf /", Verdict: permissions.VerdictAsk, Abandoned: true, Waited: time.Hour},
			wantErr: true,
		},
		{
			name: "well formed allowed call that ran",
			span: Span{SessionID: "s1", Tool: "shell", Surface: "ls", Verdict: permissions.VerdictAllow, Rule: allowRule, Outcome: OutcomeRan},
		},
		{
			name: "well formed allowed call whose handler failed",
			span: Span{SessionID: "s1", Tool: "shell", Surface: "ls", Verdict: permissions.VerdictAllow, Rule: allowRule, Outcome: OutcomeFailed},
		},
		{
			name: "well formed allowed call abandoned on its timeout",
			span: Span{SessionID: "s1", Tool: "shell", Surface: "ls", Verdict: permissions.VerdictAllow, Rule: allowRule, Outcome: OutcomeTimedOut},
		},
		{
			name:    "allowed, dispatched call saying nothing about what followed",
			span:    Span{SessionID: "s1", Tool: "shell", Surface: "ls", Verdict: permissions.VerdictAllow, Rule: allowRule},
			wantErr: true,
		},
		{
			name:    "allowed call with an outcome nobody defined",
			span:    Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictAllow, Rule: allowRule, Outcome: Outcome("crashed")},
			wantErr: true,
		},
		{
			name:    "deny verdict carrying an outcome",
			span:    Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictDeny, Rule: rule, Outcome: OutcomeRan},
			wantErr: true,
		},
		{
			name: "approved ask carrying what followed the call",
			span: Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictAsk, Ask: &AskOutcome{Approved: true, Latency: time.Second}, Outcome: OutcomeFailed, Error: "boom", Duration: time.Second},
		},
		{
			name:    "denied ask carrying an outcome",
			span:    Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictAsk, Ask: &AskOutcome{Approved: false, Latency: time.Second}, Outcome: OutcomeRan},
			wantErr: true,
		},
		{
			name:    "approved human review node carrying an outcome",
			span:    Span{SessionID: "s1", Verdict: permissions.VerdictAsk, Ask: &AskOutcome{Approved: true, Latency: time.Second}, Outcome: OutcomeRan},
			wantErr: true,
		},
		{
			name:    "abandoned ask carrying an outcome",
			span:    Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictAsk, Abandoned: true, Waited: time.Hour, Outcome: OutcomeTimedOut},
			wantErr: true,
		},
		{
			name:    "runner read, allow with no rule, carrying an outcome nothing dispatched",
			span:    Span{SessionID: "s1", Tool: "system_prompt", Verdict: permissions.VerdictAllow, Outcome: OutcomeRan},
			wantErr: true,
		},
		{
			name: "well formed runner read naming the commit it was served from",
			span: Span{SessionID: "s1", Tool: "system_prompt", Verdict: permissions.VerdictAllow, Ref: "r4r4hb4o5f7h3h9bd6ii9oiku27d4p2m"},
		},
		{
			name:    "allowed, dispatched call carrying a ref",
			span:    Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictAllow, Rule: allowRule, Outcome: OutcomeRan, Ref: "r4r4hb4o5f7h3h9bd6ii9oiku27d4p2m"},
			wantErr: true,
		},
		{
			name:    "deny verdict carrying a ref",
			span:    Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictDeny, Rule: rule, Ref: "r4r4hb4o5f7h3h9bd6ii9oiku27d4p2m"},
			wantErr: true,
		},
		{
			name:    "answered ask carrying a ref",
			span:    Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictAsk, Ask: &AskOutcome{Approved: true, Latency: time.Second}, Ref: "r4r4hb4o5f7h3h9bd6ii9oiku27d4p2m"},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.span.Validate()
			if (err != nil) != tt.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

// TestSpanCarriesDecisionDirectly locks the composition this package
// exists for: a permissions.Decision converts into a valid Span with no
// intermediate translation, so a dispatch caller builds one from the
// other in a single step.
func TestSpanCarriesDecisionDirectly(t *testing.T) {
	rs, err := permissions.ParseRuleSet([]string{"shell(rm *)"}, nil, nil)
	if err != nil {
		t.Fatalf("ParseRuleSet: %v", err)
	}
	call := permissions.ToolCall{Tool: "shell", Surface: "rm -rf /tmp"}
	decision := permissions.Evaluate(rs, call)

	span := Span{
		SessionID: "s1",
		Tool:      call.Tool,
		Surface:   call.Surface,
		Verdict:   decision.Verdict,
		Rule:      decision.Rule,
	}
	if err := span.Validate(); err != nil {
		t.Fatalf("Validate() on a span built straight from a Decision: %v", err)
	}
	if span.Rule == nil || span.Rule.String() != "shell(rm *)" {
		t.Errorf("span.Rule = %v, want the matching rule", span.Rule)
	}
}

// At places a span at an attempt and nothing else, and with the "" and
// zeros engine.Where reports outside an attempt it leaves the span
// unplaced and valid.
func TestSpanAtPlacesTheSpan(t *testing.T) {
	base := Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictDeny}
	got := base.At("work", 2, 3, 5)
	want := base
	want.Node, want.Attempt, want.Entry, want.Step = "work", 2, 3, 5
	if got != want {
		t.Errorf("At = %+v, want %+v", got, want)
	}
	if err := got.Validate(); err != nil {
		t.Errorf("placed span does not validate: %v", err)
	}
	if unplaced := base.At("", 0, 0, 0); unplaced != base || unplaced.Validate() != nil {
		t.Errorf("At with no node = %+v, want the span unchanged and valid", unplaced)
	}
}
