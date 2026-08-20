package memory

import (
	"testing"

	"github.com/ishanphadke/agentworker/internal/permissions"
)

// The bundled defaults allow exactly a group's own memory. Everything
// else matches no rule and falls to the engine's default ask, which is
// the surrounding rule set's business to tighten or loosen.
func TestDefaultRulesAllowOwnGroupOnly(t *testing.T) {
	rs, err := DefaultRules("research")
	if err != nil {
		t.Fatalf("DefaultRules: %v", err)
	}

	cases := []struct {
		tool    string
		surface string
		want    permissions.Verdict
	}{
		{"update_memory", "research/block/persona", permissions.VerdictAllow},
		{"update_memory", "research/record", permissions.VerdictAllow},
		{"update_memory", "other/block/persona", permissions.VerdictAsk},
		{"update_memory", "other/record", permissions.VerdictAsk},
		{"load_memory", "research", permissions.VerdictAllow},
		{"load_memory", "other", permissions.VerdictAsk},
		{"read_memory", "anything at all", permissions.VerdictAllow},
	}
	for _, tc := range cases {
		d := permissions.Evaluate(rs, permissions.ToolCall{Tool: tc.tool, Surface: tc.surface})
		if d.Verdict != tc.want {
			t.Errorf("%s(%s) = %v, want %v", tc.tool, tc.surface, d.Verdict, tc.want)
		}
	}
}

// A group whose name would not survive as a literal pattern is refused
// rather than silently producing rules that match the wrong calls.
func TestDefaultRulesRejectInvalidGroup(t *testing.T) {
	for _, group := range []string{"", "has space", "star*", "back\\slash", "paren(s)", "main"} {
		if _, err := DefaultRules(group); err == nil {
			t.Errorf("DefaultRules(%q) = nil error, want a rejection", group)
		}
	}
}
