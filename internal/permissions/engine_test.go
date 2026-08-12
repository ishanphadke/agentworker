package permissions

import (
	"reflect"
	"strings"
	"testing"
)

// mustRuleSet builds a RuleSet from rule strings, failing the test on error.
func mustRuleSet(t *testing.T, deny, ask, allow []string) RuleSet {
	t.Helper()
	rs, err := ParseRuleSet(deny, ask, allow)
	if err != nil {
		t.Fatalf("ParseRuleSet: %v", err)
	}
	return rs
}

func TestEvaluatePrecedenceMatrix(t *testing.T) {
	// One rule set where every category matches the same call: deny wins.
	// Then peel categories away to show ask beats allow, and allow beats
	// the default.
	call := ToolCall{Tool: "shell", Surface: "rm -rf /tmp/x"}

	tests := []struct {
		name  string
		deny  []string
		ask   []string
		allow []string
		want  Verdict
	}{
		{"deny beats ask and allow", []string{"shell(rm *)"}, []string{"shell(rm *)"}, []string{"shell(rm *)"}, VerdictDeny},
		{"deny beats allow", []string{"shell(rm *)"}, nil, []string{"shell(rm *)"}, VerdictDeny},
		{"ask beats allow", nil, []string{"shell(rm *)"}, []string{"shell(rm *)"}, VerdictAsk},
		{"allow when only allow matches", nil, nil, []string{"shell(rm *)"}, VerdictAllow},
		{"nothing matches: default ask", []string{"shell(git *)"}, []string{"web_fetch"}, []string{"shell(ls *)"}, VerdictAsk},
		{"empty rule set: default ask", nil, nil, nil, VerdictAsk},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rs := mustRuleSet(t, tt.deny, tt.ask, tt.allow)
			got := Evaluate(rs, call)
			if got.Verdict != tt.want {
				t.Errorf("Evaluate = %v, want %v (reason: %s)", got.Verdict, tt.want, got.Reason)
			}
		})
	}
}

func TestEvaluateSpecificityNeverBeatsDeny(t *testing.T) {
	// An exact allow rule loses to a broad deny: precedence is by
	// category, never by how specific the pattern is.
	rs := mustRuleSet(t,
		[]string{"shell(*)"},
		nil,
		[]string{"shell(git status)"},
	)
	d := Evaluate(rs, ToolCall{Tool: "shell", Surface: "git status"})
	if d.Verdict != VerdictDeny {
		t.Fatalf("exact allow beat broad deny: %v (%s)", d.Verdict, d.Reason)
	}
}

func TestEvaluateBareVsScoped(t *testing.T) {
	rs := mustRuleSet(t,
		[]string{"shell(rm *)"},
		nil,
		[]string{"web_fetch"},
	)

	// Scoped deny blocks matching surfaces only.
	if d := Evaluate(rs, ToolCall{Tool: "shell", Surface: "rm -rf /"}); d.Verdict != VerdictDeny {
		t.Errorf("matching surface: got %v, want deny", d.Verdict)
	}
	if d := Evaluate(rs, ToolCall{Tool: "shell", Surface: "ls"}); d.Verdict != VerdictAsk {
		t.Errorf("non-matching surface falls through to default: got %v, want ask", d.Verdict)
	}

	// Bare allow matches any surface.
	if d := Evaluate(rs, ToolCall{Tool: "web_fetch", Surface: "https://anything"}); d.Verdict != VerdictAllow {
		t.Errorf("bare allow: got %v, want allow", d.Verdict)
	}
}

func TestEvaluateToolNameMustMatchExactly(t *testing.T) {
	rs := mustRuleSet(t, []string{"shell"}, nil, nil)
	if d := Evaluate(rs, ToolCall{Tool: "shell2", Surface: "anything"}); d.Verdict != VerdictAsk {
		t.Errorf("rule for 'shell' must not match tool 'shell2': got %v", d.Verdict)
	}
	if d := Evaluate(rs, ToolCall{Tool: "Shell", Surface: "anything"}); d.Verdict != VerdictAsk {
		t.Errorf("tool names are case-sensitive: got %v", d.Verdict)
	}
}

func TestEvaluateDecisionCarriesCause(t *testing.T) {
	rs := mustRuleSet(t, []string{"shell(rm *)"}, nil, nil)
	d := Evaluate(rs, ToolCall{Tool: "shell", Surface: "rm -rf /"})
	if d.Rule == nil {
		t.Fatal("Decision.Rule is nil for a rule-caused verdict")
	}
	if d.Rule.String() != "shell(rm *)" {
		t.Errorf("Decision.Rule = %q, want the matching rule", d.Rule)
	}
	if !strings.Contains(d.Reason, `"shell(rm *)"`) {
		t.Errorf("Reason should quote the rule; got %q", d.Reason)
	}

	// Default decisions carry no rule.
	d = Evaluate(RuleSet{}, ToolCall{Tool: "shell", Surface: "ls"})
	if d.Rule != nil {
		t.Errorf("default decision should have nil Rule, got %v", d.Rule)
	}
	if !strings.Contains(d.Reason, "default") {
		t.Errorf("default Reason should say so; got %q", d.Reason)
	}
}

func TestEvaluateFirstMatchInGroupWins(t *testing.T) {
	rs := mustRuleSet(t, nil, nil, []string{"shell(git *)", "shell(*)"})
	d := Evaluate(rs, ToolCall{Tool: "shell", Surface: "git status"})
	if d.Rule == nil || d.Rule.String() != "shell(git *)" {
		t.Errorf("first matching rule should be reported; got %v", d.Rule)
	}
}

func TestVisibleTools(t *testing.T) {
	tools := []string{"shell", "web_fetch", "read_file"}

	tests := []struct {
		name string
		deny []string
		want []string
	}{
		{"no deny rules: all visible", nil, []string{"shell", "web_fetch", "read_file"}},
		{"bare deny hides its tool", []string{"shell"}, []string{"web_fetch", "read_file"}},
		{"scoped deny hides nothing", []string{"shell(rm *)"}, []string{"shell", "web_fetch", "read_file"}},
		{"mixed: only bare hides", []string{"shell(rm *)", "web_fetch"}, []string{"shell", "read_file"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rs := mustRuleSet(t, tt.deny, nil, nil)
			got := VisibleTools(rs, tools)
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("VisibleTools = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestVisibleToolsPreservesOrderAndInput(t *testing.T) {
	tools := []string{"c", "a", "b"}
	rs := mustRuleSet(t, []string{"a"}, nil, nil)
	got := VisibleTools(rs, tools)
	if !reflect.DeepEqual(got, []string{"c", "b"}) {
		t.Errorf("order not preserved: %v", got)
	}
	if !reflect.DeepEqual(tools, []string{"c", "a", "b"}) {
		t.Errorf("input slice mutated: %v", tools)
	}
}

// TestEvaluateHiddenToolStillDenied locks the belt-and-suspenders property:
// even though a bare-denied tool is hidden from the model via VisibleTools,
// a call to it (however it might arise) still evaluates to deny.
func TestEvaluateHiddenToolStillDenied(t *testing.T) {
	rs := mustRuleSet(t, []string{"shell"}, nil, []string{"shell(ls)"})
	d := Evaluate(rs, ToolCall{Tool: "shell", Surface: "ls"})
	if d.Verdict != VerdictDeny {
		t.Fatalf("hidden tool call must still deny at evaluation: got %v", d.Verdict)
	}
}
