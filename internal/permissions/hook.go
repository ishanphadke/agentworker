package permissions

// Hook is user-supplied logic consulted before rule evaluation — the
// programmatic escape hatch for policies that patterns cannot express.
//
// This milestone declares the contract only; execution machinery (running
// hooks as subprocesses, wiring them into tool dispatch) arrives with the
// tools layer. The invariants below are part of the contract now, so hook
// implementations and the future dispatch pipeline agree from day one:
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
