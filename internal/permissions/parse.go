package permissions

import (
	"errors"
	"fmt"
	"strings"
)

// ParseRule parses one rule string into a Rule. Parsing needs no verdict:
// what a match means is decided by the RuleSet group the rule is placed
// in, not by the rule itself.
//
// Accepted forms, after trimming surrounding whitespace:
//
//	tool            bare rule: matches every call to tool
//	tool(pattern)   scoped rule: matches when pattern globs the surface
//
// The tool name may contain letters, digits, '_', '-', and '.'. The
// pattern is everything between the first '(' and the final ')', taken
// verbatim (it may contain parentheses of its own). An empty pattern
// "tool()" is rejected: it would match only an empty surface, which is
// almost certainly a mistake. Use a bare rule to match everything instead.
func ParseRule(s string) (Rule, error) {
	raw := strings.TrimSpace(s)
	if raw == "" {
		return Rule{}, errors.New("empty rule")
	}

	name := raw
	pattern := ""
	if i := strings.IndexByte(raw, '('); i >= 0 {
		if !strings.HasSuffix(raw, ")") {
			return Rule{}, fmt.Errorf("rule %q: missing closing parenthesis", raw)
		}
		name = raw[:i]
		pattern = raw[i+1 : len(raw)-1]
		if pattern == "" {
			return Rule{}, fmt.Errorf("rule %q: empty pattern; use a bare rule %q to match all calls", raw, name)
		}
	}

	if name == "" {
		return Rule{}, fmt.Errorf("rule %q: missing tool name", raw)
	}
	for _, c := range name {
		if !isNameChar(c) {
			return Rule{}, fmt.Errorf("rule %q: invalid character %q in tool name", raw, c)
		}
	}

	return Rule{Tool: name, Pattern: pattern, raw: raw}, nil
}

func isNameChar(c rune) bool {
	switch {
	case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		return true
	case c == '_', c == '-', c == '.':
		return true
	}
	return false
}

// ParseRuleSet parses grouped rule strings into a RuleSet. The three
// slices mirror the deny/ask/allow grouping used in agent YAML files, so
// definitions deserialize directly into this call.
//
// All invalid rules are reported, joined into one error, so a user fixing
// an agent file sees every problem at once rather than one per attempt.
func ParseRuleSet(deny, ask, allow []string) (RuleSet, error) {
	var rs RuleSet
	var errs []error

	parse := func(group string, in []string, out *[]Rule) {
		for _, s := range in {
			r, err := ParseRule(s)
			if err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", group, err))
				continue
			}
			*out = append(*out, r)
		}
	}
	parse("deny", deny, &rs.Deny)
	parse("ask", ask, &rs.Ask)
	parse("allow", allow, &rs.Allow)

	if len(errs) > 0 {
		return RuleSet{}, errors.Join(errs...)
	}
	return rs, nil
}
