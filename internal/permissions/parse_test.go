package permissions

import (
	"strings"
	"testing"
)

func TestParseRule(t *testing.T) {
	tests := []struct {
		name    string
		in      string
		want    Rule
		wantErr string // substring the error must contain; "" means no error
	}{
		{"bare", "shell", Rule{Tool: "shell"}, ""},
		{"scoped", "shell(rm *)", Rule{Tool: "shell", Pattern: "rm *"}, ""},
		{"pattern kept verbatim", "web_fetch(https://*.example.com/*)", Rule{Tool: "web_fetch", Pattern: "https://*.example.com/*"}, ""},
		{"pattern may contain parens", "shell(echo (hi))", Rule{Tool: "shell", Pattern: "echo (hi)"}, ""},
		{"surrounding whitespace trimmed", "  shell(rm *)  ", Rule{Tool: "shell", Pattern: "rm *"}, ""},
		{"name chars", "mcp.files-v2_read", Rule{Tool: "mcp.files-v2_read"}, ""},

		{"empty", "", Rule{}, "empty rule"},
		{"whitespace only", "   ", Rule{}, "empty rule"},
		{"missing close paren", "shell(rm *", Rule{}, "missing closing parenthesis"},
		{"empty pattern", "shell()", Rule{}, "empty pattern"},
		{"empty pattern suggests bare", "shell()", Rule{}, `use a bare rule "shell"`},
		{"missing name", "(rm *)", Rule{}, "missing tool name"},
		{"space in name", "my tool", Rule{}, "invalid character"},
		{"star in name", "shell*", Rule{}, "invalid character"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseRule(tt.in)
			if tt.wantErr != "" {
				if err == nil {
					t.Fatalf("ParseRule(%q) succeeded, want error containing %q", tt.in, tt.wantErr)
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("ParseRule(%q) error = %q, want it to contain %q", tt.in, err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseRule(%q) unexpected error: %v", tt.in, err)
			}
			if got.Tool != tt.want.Tool || got.Pattern != tt.want.Pattern {
				t.Errorf("ParseRule(%q) = %+v, want %+v", tt.in, got, tt.want)
			}
		})
	}
}

func TestParseRuleRoundTripsThroughString(t *testing.T) {
	for _, in := range []string{"shell", "shell(rm *)", "web_fetch(https://*)"} {
		r, err := ParseRule(in)
		if err != nil {
			t.Fatalf("ParseRule(%q): %v", in, err)
		}
		if r.String() != in {
			t.Errorf("ParseRule(%q).String() = %q, want the original", in, r.String())
		}
	}
}

func TestParseRuleSet(t *testing.T) {
	rs, err := ParseRuleSet(
		[]string{"shell(rm *)"},
		[]string{"shell"},
		[]string{"web_fetch(*)", "read_file"},
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(rs.Deny) != 1 || len(rs.Ask) != 1 || len(rs.Allow) != 2 {
		t.Fatalf("got %d/%d/%d deny/ask/allow rules, want 1/1/2", len(rs.Deny), len(rs.Ask), len(rs.Allow))
	}
	// Group placement is the sole record of what a rule does, so assert the
	// rules landed in the groups they were given in.
	if rs.Deny[0].String() != "shell(rm *)" || rs.Ask[0].String() != "shell" ||
		rs.Allow[0].String() != "web_fetch(*)" || rs.Allow[1].String() != "read_file" {
		t.Errorf("rules were not placed in their given groups: deny=%v ask=%v allow=%v", rs.Deny, rs.Ask, rs.Allow)
	}
}

func TestParseRuleSetReportsAllErrors(t *testing.T) {
	_, err := ParseRuleSet(
		[]string{"shell()", "ok_tool"},
		[]string{"bad name"},
		[]string{"(nameless)"},
	)
	if err == nil {
		t.Fatal("want error for invalid rules")
	}
	msg := err.Error()
	for _, want := range []string{"shell()", "bad name", "(nameless)", "deny:", "ask:", "allow:"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error should mention %q; got:\n%s", want, msg)
		}
	}
}

func TestParseRuleSetEmpty(t *testing.T) {
	rs, err := ParseRuleSet(nil, nil, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(rs.Deny)+len(rs.Ask)+len(rs.Allow) != 0 {
		t.Error("empty input should produce empty rule set")
	}
}
