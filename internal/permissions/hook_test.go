package permissions

import "testing"

func TestHookOutcomeZeroValueIsContinue(t *testing.T) {
	var o HookOutcome
	if o != HookContinue {
		t.Fatalf("zero HookOutcome = %v, want HookContinue: a hook that says nothing must change nothing", o)
	}
}

func TestHookOutcomeString(t *testing.T) {
	tests := []struct {
		o    HookOutcome
		want string
	}{
		{HookContinue, "continue"},
		{HookApprove, "approve"},
		{HookDeny, "deny"},
		{HookRewrite, "rewrite"},
	}
	for _, tt := range tests {
		if got := tt.o.String(); got != tt.want {
			t.Errorf("HookOutcome(%d).String() = %q, want %q", int(tt.o), got, tt.want)
		}
	}
}
