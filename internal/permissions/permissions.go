package permissions

import "fmt"

// Verdict is the outcome of evaluating a tool call, and the identity of
// the RuleSet group a rule sits in. The zero value is VerdictDeny so that
// a forgotten or corrupted verdict fails closed.
type Verdict int

const (
	VerdictDeny Verdict = iota
	VerdictAsk
	VerdictAllow
)

func (v Verdict) String() string {
	switch v {
	case VerdictDeny:
		return "deny"
	case VerdictAsk:
		return "ask"
	case VerdictAllow:
		return "allow"
	default:
		return fmt.Sprintf("Verdict(%d)", int(v))
	}
}

// Rule is one permission rule as an agent's configuration writes it. Its
// two forms match differently:
//
//   - A bare rule (Pattern == "") matches every call to Tool regardless
//     of arguments.
//   - A scoped rule matches when its Pattern globs the call's Surface.
//
// A rule carries no verdict of its own. What a match means is decided by
// the RuleSet group holding it, which keeps configuration separate from
// outcome: one rule produces many Decisions over an agent's life, each
// its own event.
//
// In a RuleSet's Deny group specifically, the two forms diverge further:
//
//   - A bare rule additionally hides the tool from the agent entirely
//     (see VisibleTools).
//   - A scoped rule leaves the tool visible and blocks matching calls.
type Rule struct {
	Tool    string
	Pattern string

	// raw preserves the original string form ("shell(rm *)") for display
	// in errors, decisions, and the approvals UI.
	raw string
}

// Bare reports whether the rule matches the tool regardless of arguments.
func (r Rule) Bare() bool { return r.Pattern == "" }

// String returns the rule in its canonical string form.
func (r Rule) String() string {
	if r.raw != "" {
		return r.raw
	}
	if r.Bare() {
		return r.Tool
	}
	return r.Tool + "(" + r.Pattern + ")"
}

// RuleSet is a snapshot of the rules in force for one evaluation. Callers
// layer durable configuration and session grants into a single RuleSet
// before calling Evaluate; the engine itself holds no state.
type RuleSet struct {
	Deny  []Rule
	Ask   []Rule
	Allow []Rule
}

// ToolCall is the engine's entire view of a pending tool invocation.
//
// Surface is the canonical permission string for the call, provided by the
// tool itself: for a shell tool it is the full command line, for other
// tools their designated primary argument. The engine never inspects
// structured arguments. Patterns match Surface and nothing else. This is
// a cross-package contract: every tool registered in internal/tools must
// supply a Surface.
type ToolCall struct {
	Tool    string
	Surface string
}

// Decision is the result of evaluating one ToolCall: an event, where a
// Rule is configuration. Rule is the rule that determined the verdict, or
// nil when no rule matched and the default (Ask) applied.
//
// Decisions are shown in the approvals UI and emitted as trace span
// attributes by internal/observability, which records every tool call
// whatever its verdict. Reason is human-readable and for display only.
// Consumers needing the cause should read Verdict and Rule rather than
// parse it.
type Decision struct {
	Verdict Verdict
	Rule    *Rule
	Reason  string
}
