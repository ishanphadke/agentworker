package observability

import (
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/permissions"
)

func TestSpanValidate(t *testing.T) {
	rule := &permissions.Rule{Tool: "shell", Pattern: "rm *"}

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
