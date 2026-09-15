package observability

import (
	"context"
	"time"

	"github.com/ishanphadke/agentworker/internal/permissions"
)

// Filter selects the spans a Reader returns. Every field is optional and
// the zero value of each means "any", so an empty Filter is the whole
// store. Fields combine by intersection.
//
// It is one struct rather than one method per question because the
// permission advisor and the future UI both ask the same thing, "what
// happened to this session, tool or verdict in this window", and a
// filter is the shape that survives a UI without a rewrite. Aggregation,
// joins and paging beyond Limit are the advisor's to add against a real
// query, not guessed at here.
type Filter struct {
	// SessionID keeps spans of one agent run. Empty means every run.
	SessionID string

	// Tool keeps spans of one tool by name. Empty means every tool, which
	// includes the asks a human review node leaves with no tool at all.
	Tool string

	// Verdict keeps spans that reached one verdict. It is a pointer
	// because permissions.Verdict's zero value is VerdictDeny, chosen so
	// a forgotten verdict fails closed, and a value here could not tell
	// "deny only" from "any". Nil means every verdict, for the reason
	// Span.Rule uses nil for "no rule".
	Verdict *permissions.Verdict

	// Since and Until bound Span.Time as a half-open window: a span is
	// kept when Since <= Time < Until. Half-open is what lets two
	// adjoining windows neither overlap nor leave a gap. A zero value
	// leaves that end unbounded.
	Since time.Time
	Until time.Time

	// Limit caps how many spans come back, taken from the front of the
	// order Spans documents. Zero means no cap, and a negative value is
	// refused rather than read as either.
	Limit int
}

// Reader is the query side of the trace: what Recorder writes, read back
// with every field intact, so the retrospective permission advisor this
// package exists for has something to look at.
type Reader interface {
	// Spans returns the stored spans matching f, ordered by session id
	// and then by Seq within it, which is the order "what did the agent
	// try next" is reconstructed in. A span comes back as it was
	// recorded: Rule is nil exactly when the row holds no rule, and
	// otherwise the stored text parsed back into the rule it names.
	// A row the reader cannot decode into a Span is refused with the row
	// named, rather than handed back as a guess, and nothing is returned
	// alongside the error.
	Spans(ctx context.Context, f Filter) ([]Span, error)
}
