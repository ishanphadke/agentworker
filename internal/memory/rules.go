package memory

import "github.com/ishanphadke/agentworker/internal/permissions"

// DefaultRules returns the bundled default-allow rules #68 prescribes for
// one group's own memory: allow own-group writes and reads so an
// unattended run, consolidation especially, never parks on the engine's
// default-ask verdict at its first memory access. The safety model is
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
// The group name is validated first, and its charset carries no pattern
// metacharacters, so it is spliced into the patterns as a literal.
func DefaultRules(group string) (permissions.RuleSet, error) {
	if err := validateGroup(group); err != nil {
		return permissions.RuleSet{}, err
	}
	return permissions.ParseRuleSet(nil, nil, []string{
		toolLoadMemory + "(" + group + ")",
		toolReadMemory,
		toolUpdateMemory + "(" + group + "/*)",
	})
}
