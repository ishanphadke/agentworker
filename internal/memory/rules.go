package memory

import "github.com/ishanphadke/agentworker/internal/permissions"

// DefaultRules returns the bundled rules #68 prescribes for one group's
// own memory: allow own-group writes and reads so an unattended run,
// consolidation especially, never parks on the engine's default-ask
// verdict at its first memory access, and deny the one surface the
// design puts out of an agent's reach. The safety model is
// reversibility rather than pre-approval, since every write is one
// revertible Dolt commit.
//
// The rules are returned for the composition root to layer into the
// RuleSet it hands tools.NewToolRunner. Nothing applies them
// automatically, and the tools never consult them. Anything outside the
// group is deliberately left to the surrounding rule set: with no
// further configuration it falls to the engine's default ask, and a
// deployment that wants a hard deny writes one.
//
// read_memory is allowed bare because its surface is the query text per
// #68's table, so a scoped rule cannot name a group. Restricting reads
// across groups is the design's deferred cross-group read policy, not
// something this rule set can express today.
//
// The one deny is the app-wide system prompt's surface, which #68 makes
// read-only to agents: a prompt an agent can rewrite loads into every
// later run, which is prompt injection with a persistence mechanism and
// a distribution network. It is scoped rather than bare so update_memory
// stays visible for the tiers an agent may legitimately write, and it
// leads the group literally rather than with a wildcard because the
// pattern grammar knows nothing about path separators: "*/prompt" also
// matches "research/block/prompt", denying an ordinary block whose label
// happens to be that word. Another group's prompt surface names an
// application-wide thing under a group that does not own it, and it
// falls to the surrounding rule set's default ask like every other
// cross-group call.
//
// The deny is belt to prompt.go's braces. update_memory writes the block
// and record tiers only and has no path to the prompt table however it
// is called, so what the rule adds is that an attempt is refused and
// spanned at the chokepoint instead of reaching a handler at all.
//
// The group name is validated first, and its charset carries no pattern
// metacharacters, so it is spliced into the patterns as a literal.
func DefaultRules(group string) (permissions.RuleSet, error) {
	if err := validateGroup(group); err != nil {
		return permissions.RuleSet{}, err
	}
	return permissions.ParseRuleSet(
		[]string{
			toolUpdateMemory + "(" + group + "/" + tierPrompt + ")",
			toolUpdateMemory + "(" + group + "/" + tierPrompt + "/*)",
		},
		nil,
		[]string{
			toolLoadMemory + "(" + group + ")",
			toolReadMemory,
			toolUpdateMemory + "(" + group + "/*)",
		})
}
