package functions

import (
	"fmt"
	"strings"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// prepareSections splits free text into an ordered list of sections, so a
// model or a downstream function can work section by section instead of on
// one undifferentiated blob. A blank line is the cheapest section boundary
// that survives most document formats.
//
// Line endings are normalized before the split. A document written on
// Windows or lifted out of a PDF separates its paragraphs with \r\n\r\n,
// which a \n\n boundary does not see, and left alone the whole document
// arrives as a single section: the one thing this function exists to
// prevent (agentworker-6us). chunkDocument normalizes for the same reason.
func prepareSections(args map[string]any) (engine.Writes, string, error) {
	text, err := argString(args, "text")
	if err != nil {
		return nil, "", err
	}
	text = strings.ReplaceAll(text, "\r\n", "\n")

	var parts []any
	for _, p := range strings.Split(text, "\n\n") {
		p = strings.TrimSpace(p)
		if p != "" {
			parts = append(parts, p)
		}
	}
	if len(parts) == 0 {
		return nil, "", fmt.Errorf("text has no non-empty sections")
	}
	return engine.Writes{"parts": parts}, "ready", nil
}

// assembleBrief joins ordered parts back into one document. It is the
// inverse of prepareSections and also the general "join what several
// branches produced" step a fan-out-then-collect graph needs once its
// branches settle.
func assembleBrief(args map[string]any) (engine.Writes, string, error) {
	parts, err := argStringSlice(args, "parts")
	if err != nil {
		return nil, "", err
	}
	return engine.Writes{"brief": strings.Join(parts, "\n\n")}, "", nil
}

// splitClauses breaks contract-style text into individual clauses. Clauses
// laid out one per line (numbered or bulleted terms, the common case for a
// real contract) split on newlines; a single unbroken paragraph falls back
// to splitting on sentence boundaries instead of returning it whole.
func splitClauses(args map[string]any) (engine.Writes, string, error) {
	text, err := argString(args, "text")
	if err != nil {
		return nil, "", err
	}

	clauses := trimmedNonEmpty(strings.Split(text, "\n"))
	if len(clauses) <= 1 {
		var sentences []string
		for _, s := range strings.Split(text, ". ") {
			sentences = append(sentences, strings.TrimSuffix(s, "."))
		}
		clauses = trimmedNonEmpty(sentences)
	}
	if len(clauses) == 0 {
		return nil, "", fmt.Errorf("text has no clauses to split")
	}

	out := make([]any, len(clauses))
	for i, c := range clauses {
		out[i] = c
	}
	return engine.Writes{"clauses": out}, "split", nil
}

func trimmedNonEmpty(lines []string) []string {
	var out []string
	for _, l := range lines {
		l = strings.TrimSpace(l)
		if l != "" {
			out = append(out, l)
		}
	}
	return out
}
