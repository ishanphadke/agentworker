package permissions

import "testing"

func TestMatch(t *testing.T) {
	tests := []struct {
		name    string
		pattern string
		s       string
		want    bool
	}{
		// Exact matching (no metacharacters).
		{"exact match", "git status", "git status", true},
		{"exact mismatch", "git status", "git stash", false},
		{"empty pattern empty string", "", "", true},
		{"empty pattern nonempty string", "", "x", false},
		{"case sensitive", "Git", "git", false},

		// Single star.
		{"star alone matches empty", "*", "", true},
		{"star alone matches anything", "*", "rm -rf /", true},
		{"trailing star", "rm *", "rm -rf /", true},
		{"trailing star crosses spaces", "git *", "git commit -m 'x y z'", true},
		{"trailing star needs the prefix", "rm *", "rmdir foo", false},
		{"trailing star matches empty run", "rm *", "rm ", true},
		{"trailing star does not match bare prefix", "rm *", "rm", false},
		{"leading star", "*.md", "notes.md", true},
		{"leading star mismatch", "*.md", "notes.go", false},
		{"middle star", "git * --amend", "git commit --amend", true},
		{"middle star mismatch", "git * --amend", "git commit --force", false},

		// Multiple stars.
		{"two stars", "*rm*", "sudo rm -rf", true},
		{"two stars ordered", "a*b*c", "aXbYc", true},
		{"two stars order violated", "a*b*c", "acb", false},
		{"adjacent stars", "a**c", "abc", true},
		{"middle literals in order", "*one*two*", "zero one and two three", true},
		{"middle literals out of order", "*one*two*", "two then one", false},
		{"anchors overlap guard", "ab*ba", "aba", false},

		// Escapes.
		{"escaped star is literal", `2 \* 3`, "2 * 3", true},
		{"escaped star does not wildcard", `2 \* 3`, "2 x 3", false},
		{"escaped backslash", `a\\b`, `a\b`, true},
		{"backslash before ordinary char is literal", `a\b`, `a\b`, true},
		{"trailing backslash is literal", `dir\`, `dir\`, true},
		{"escape then star wildcards", `\**`, "*anything", true},
		{"escape then star needs literal star", `\**`, "anything", false},

		// Spaces are ordinary characters.
		{"pattern of only spaces", "   ", "   ", true},
		{"star matches spaces", "a*z", "a    z", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Match(tt.pattern, tt.s); got != tt.want {
				t.Errorf("Match(%q, %q) = %v, want %v", tt.pattern, tt.s, got, tt.want)
			}
		})
	}
}
