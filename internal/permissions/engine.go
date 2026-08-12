package permissions

import "fmt"

// Evaluate decides the fate of one tool call under the given rules.
//
// Precedence is deny, then ask, then allow: the first category containing
// a matching rule determines the verdict, so a deny rule always wins no
// matter how specific a later allow is. Within a category, the first
// matching rule (in the order the rules were given) is reported as the
// cause. A call matching no rule at all defaults to Ask with a nil Rule.
//
// Evaluate is pure: no I/O, no state, no clock. Callers layer session
// grants into rs before calling and own acting on the verdict. Parking
// the run on Ask is the engine/checkpointer's job, not this package's.
func Evaluate(rs RuleSet, call ToolCall) Decision {
	for _, group := range []struct {
		rules   []Rule
		verdict Verdict
		verb    string
	}{
		{rs.Deny, VerdictDeny, "denied"},
		{rs.Ask, VerdictAsk, "requires approval"},
		{rs.Allow, VerdictAllow, "allowed"},
	} {
		for i := range group.rules {
			r := &group.rules[i]
			if ruleMatches(r, call) {
				return Decision{
					Verdict: group.verdict,
					Rule:    r,
					Reason:  fmt.Sprintf("%s by rule %q", group.verb, r),
				}
			}
		}
	}
	return Decision{
		Verdict: VerdictAsk,
		Reason:  fmt.Sprintf("no rule matches %s; the default is to ask", call.Tool),
	}
}

func ruleMatches(r *Rule, call ToolCall) bool {
	if r.Tool != call.Tool {
		return false
	}
	if r.Bare() {
		return true
	}
	return Match(r.Pattern, call.Surface)
}

// VisibleTools filters the registry's tool list down to what the agent may
// see. A deny rule's two forms behave differently:
//
//   - A bare rule hides its tool entirely: the model is never told it
//     exists.
//   - A scoped rule hides nothing: the tool stays visible, and matching
//     calls are blocked at Evaluate time.
//
// The model layer must build the tool list it advertises through this
// function, never from the registry directly.
func VisibleTools(rs RuleSet, tools []string) []string {
	hidden := make(map[string]bool)
	for _, r := range rs.Deny {
		if r.Bare() {
			hidden[r.Tool] = true
		}
	}
	visible := make([]string, 0, len(tools))
	for _, t := range tools {
		if !hidden[t] {
			visible = append(visible, t)
		}
	}
	return visible
}
