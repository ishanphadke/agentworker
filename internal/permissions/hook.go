package permissions

// Hook is the programmatic escape hatch for policies that patterns cannot
// express: user-supplied logic consulted before rule evaluation.
//
// Nothing executes hooks today. The tools layer exists, and its dispatch
// chokepoint (ToolRunner.Run in internal/tools) calls Evaluate directly
// with no hook step in front of it, and Evaluate itself consults no hooks.
// A Hook implemented against this interface fires nowhere, so do not build
// a safety control on it: a policy that has to hold now belongs in rules.
// Wiring hooks into dispatch or removing them waits on a real caller
// (agentworker-8of).
//
// The invariants below are the contract a future dispatch pipeline will
// honour, kept so hook implementations written now and that pipeline agree
// from day one:
//
//   - Hooks run before rule evaluation.
//   - HookDeny is final: the call is blocked no matter what the rules say.
//   - HookApprove can never override the rules: a matching deny rule still
//     denies, and a matching ask rule still asks. Approve only replaces
//     the default verdict for calls the rules are silent about.
//   - HookRewrite substitutes Rewritten for the original call, and rule
//     evaluation proceeds against the rewritten call.
//   - HookContinue defers entirely to rule evaluation.
//   - A hook returning an error fails closed: the call is denied.
type Hook interface {
	Evaluate(call ToolCall) (HookResult, error)
}

// HookOutcome is what a hook wants done with the call. The zero value is
// HookContinue: a hook that says nothing changes nothing.
type HookOutcome int

const (
	HookContinue HookOutcome = iota
	HookApprove
	HookDeny
	HookRewrite
)

func (o HookOutcome) String() string {
	switch o {
	case HookContinue:
		return "continue"
	case HookApprove:
		return "approve"
	case HookDeny:
		return "deny"
	case HookRewrite:
		return "rewrite"
	default:
		return "HookOutcome(unknown)"
	}
}

// HookResult carries a hook's outcome. Rewritten must be non-nil exactly
// when Outcome is HookRewrite. Reason is surfaced to the user alongside
// rule-based reasons.
type HookResult struct {
	Outcome   HookOutcome
	Rewritten *ToolCall
	Reason    string
}
