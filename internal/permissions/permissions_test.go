package permissions

import "testing"

func TestVerdictString(t *testing.T) {
	tests := []struct {
		v    Verdict
		want string
	}{
		{VerdictDeny, "deny"},
		{VerdictAsk, "ask"},
		{VerdictAllow, "allow"},
		{Verdict(42), "Verdict(42)"},
	}
	for _, tt := range tests {
		if got := tt.v.String(); got != tt.want {
			t.Errorf("Verdict(%d).String() = %q, want %q", int(tt.v), got, tt.want)
		}
	}
}

func TestVerdictZeroValueFailsClosed(t *testing.T) {
	var v Verdict
	if v != VerdictDeny {
		t.Fatalf("zero Verdict = %v, want VerdictDeny: the zero value must fail closed", v)
	}
}

func TestRuleBare(t *testing.T) {
	if !(Rule{Tool: "shell"}).Bare() {
		t.Error("rule without pattern should be bare")
	}
	if (Rule{Tool: "shell", Pattern: "rm *"}).Bare() {
		t.Error("rule with pattern should not be bare")
	}
}

func TestRuleString(t *testing.T) {
	tests := []struct {
		name string
		r    Rule
		want string
	}{
		{"bare", Rule{Tool: "shell"}, "shell"},
		{"scoped", Rule{Tool: "shell", Pattern: "rm *"}, "shell(rm *)"},
		{"raw preserved", Rule{Tool: "shell", Pattern: "rm *", raw: "shell(rm *)"}, "shell(rm *)"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.r.String(); got != tt.want {
				t.Errorf("String() = %q, want %q", got, tt.want)
			}
		})
	}
}
