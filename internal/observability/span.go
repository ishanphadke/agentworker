// Package observability records what the permission engine decided about
// every tool call, whatever it decided. See README.md for why "whatever
// it decided" is a hard requirement and not a nice-to-have.
package observability

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ishanphadke/agentworker/internal/permissions"
)

// Span is one record of a permission verdict for one tool call. Dispatch
// in internal/tools emits exactly one of these per call, whatever the
// verdict. The permission advisor is entirely retrospective, so a call
// that never produces a Span is invisible to it forever, and no later
// migration recovers what write time discarded.
type Span struct {
	// SessionID identifies the agent run the call belongs to.
	SessionID string

	// Seq orders this span within its session, starting at 0. A Recorder
	// assigns it during Record the same way SQLiteCheckpointer assigns
	// checkpoint sequence numbers, so two concurrent writers on one
	// session cannot collide and the caller never invents one. Any value
	// set here before calling Record is overwritten.
	Seq int

	// Time is when the verdict this span reports became final. For Deny
	// and Allow that is when Evaluate returned. For Ask it is when the
	// human answered, not when the question was raised: Ask.Latency
	// already captures the wait itself. A Recorder assigns Time from its
	// own clock when this is left zero.
	Time time.Time

	// Tool and Surface identify the call. Surface is the exact string
	// permissions.Evaluate matched patterns against, kept here because a
	// rule's Pattern alone does not show what it matched against.
	Tool    string
	Surface string

	// Verdict and Rule mirror permissions.Decision's outcome. Rule is the
	// structured value Decision.Rule carried, not Decision's prose
	// Reason: a rule's identity has to survive being stored and compared
	// later, and Reason is a sentence built for a human to read once.
	// Rule is nil exactly when Decision.Rule was nil, which happens when
	// no configured rule matched and the engine's default Ask applied.
	Verdict permissions.Verdict
	Rule    *permissions.Rule

	// Ask carries the human's resolution of a VerdictAsk call: whether
	// they approved it and how long they took to answer. It is nil for
	// every other verdict. For VerdictAsk it is required, since an ask
	// with no recorded answer is exactly the gap the permission advisor
	// cannot see past.
	Ask *AskOutcome
}

// AskOutcome is the human side of a VerdictAsk decision.
type AskOutcome struct {
	// Approved is what the human decided.
	Approved bool

	// Latency is how long the call sat waiting on that decision, from
	// the moment the engine asked to the moment an answer arrived.
	Latency time.Duration
}

// Validate reports whether s is well-formed enough to record. It holds no
// I/O and no clock, so a caller can check a span's shape before it has a
// database open at all, and a Recorder can reject a malformed span before
// it becomes a silent gap in the trace instead of a loud error.
func (s Span) Validate() error {
	if s.SessionID == "" {
		return errors.New("observability: span has no session id")
	}
	if s.Tool == "" {
		return errors.New("observability: span has no tool name")
	}
	switch s.Verdict {
	case permissions.VerdictDeny, permissions.VerdictAsk, permissions.VerdictAllow:
	default:
		return fmt.Errorf("observability: span has unknown verdict %v", s.Verdict)
	}
	if s.Verdict == permissions.VerdictAsk && s.Ask == nil {
		return errors.New("observability: ask verdict has no recorded outcome")
	}
	if s.Verdict != permissions.VerdictAsk && s.Ask != nil {
		return fmt.Errorf("observability: %v span carries an ask outcome", s.Verdict)
	}
	return nil
}

// Recorder persists Spans. Every dispatched tool call produces exactly
// one, and an implementation must accept every verdict: silently
// dropping a denied or asked span defeats the reason this package exists.
type Recorder interface {
	// Record writes span, assigning its Seq and, if it is zero, its Time,
	// then returns the stored copy. Record rejects a span that fails
	// Validate rather than writing a malformed row.
	Record(ctx context.Context, span Span) (Span, error)
}
