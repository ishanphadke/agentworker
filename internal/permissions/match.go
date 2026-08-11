package permissions

import "strings"

// Match reports whether pattern matches s in its entirety.
//
// The pattern grammar is deliberately tiny and locked by tests:
//
//   - '*' matches any run of characters, including the empty run and
//     characters of every kind — spaces included. "rm *" matches
//     "rm -rf /" and also "rm " but not "rm".
//   - `\*` matches a literal asterisk; `\\` matches a literal backslash.
//     A backslash before any other character, or at the end of the
//     pattern, is a literal backslash.
//   - Everything else matches itself, case-sensitively.
//
// There are no other metacharacters: no '?', no character classes, no
// separators. Anything richer is future scope; today's semantics are the
// documented contract that rule authors rely on.
func Match(pattern, s string) bool {
	lits := splitPattern(pattern)

	// No '*' at all: exact match.
	if len(lits) == 1 {
		return s == lits[0]
	}

	// First literal anchors the start, last anchors the end.
	first, last := lits[0], lits[len(lits)-1]
	if len(s) < len(first)+len(last) {
		return false
	}
	if !strings.HasPrefix(s, first) {
		return false
	}
	if !strings.HasSuffix(s, last) {
		return false
	}

	// Middle literals must appear in order, greedily left to right,
	// within the region between the anchors.
	region := s[len(first) : len(s)-len(last)]
	for _, lit := range lits[1 : len(lits)-1] {
		if lit == "" {
			continue // adjacent stars
		}
		i := strings.Index(region, lit)
		if i < 0 {
			return false
		}
		region = region[i+len(lit):]
	}
	return true
}

// splitPattern splits pattern on unescaped '*' into literal segments,
// resolving escapes within each segment. A pattern with no stars yields
// one segment.
func splitPattern(pattern string) []string {
	var (
		segs []string
		cur  strings.Builder
	)
	for i := 0; i < len(pattern); i++ {
		c := pattern[i]
		switch {
		case c == '\\' && i+1 < len(pattern) && (pattern[i+1] == '*' || pattern[i+1] == '\\'):
			cur.WriteByte(pattern[i+1])
			i++
		case c == '*':
			segs = append(segs, cur.String())
			cur.Reset()
		default:
			cur.WriteByte(c)
		}
	}
	segs = append(segs, cur.String())
	return segs
}
