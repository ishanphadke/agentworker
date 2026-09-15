package memory

import (
	"fmt"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/permissions"
)

// The dreaming pass: sleep-time consolidation of a group's archival
// records, the half of #68 the scheduler triggers.
//
// It is a graph built in Go rather than a definition on disk. Nobody
// authors it, nothing about it is per-agent configuration, and a copy in
// the user's agents directory would only invite edits that break the
// memory system. What the package exposes is the graph and the constants
// that shape it. Running it is the composition root's, exactly as running
// a definition is, so a dream is an ordinary run: its tool calls go
// through the one dispatch chokepoint, permission-gated and spanned, its
// writes land on a run branch forked off the group, and completion merges
// that branch on success and discards it on failure. A bad dream vanishes
// the way a failed run's beliefs vanish, and a good one is auditable in
// the group's history write by write. The scheduler owns the trigger and
// this package never schedules itself, which is the contract README.md
// fixes between the two.
//
// The draft/commit split #68 decided lives on the branch. Every
// update_memory call the loop makes is one commit on the run branch,
// which is the draft: nothing on that branch is the group's until the
// composition root merges it. The tool is deterministic and dispatched
// like any other, so the model composes the consolidated record and the
// chokepoint commits it, and the model never touches the store except
// through that call. Consolidation never deletes a source. update_memory
// has no delete to offer, so a consolidated record supersedes what it
// replaces structurally, and the originals stay readable at every commit
// before the merge and through GetRecord after it.
//
// The loop reads through read_memory rather than being handed the group's
// records in its prompt, because README.md is explicit that archival
// records enter the context window only by search, and a pass that
// spliced every record into its prompt would grow with the store the way
// the tier split exists to prevent.
//
// A dream is one read and one write: every read_memory call the loop
// makes comes before every update_memory call, and nothing is read
// after the first write. That is forced by the split tools.go fixes
// between the two halves. The read tools serve the group branch, since
// what a group knows is what has merged, and update_memory writes the
// thread's run branch, which reaches the group only when the
// composition root merges it at the end. So a search made after a write
// cannot see that write: a record the pass has just superseded still
// comes back as live, and naming it in a second supersedes list fails
// at the store with *AlreadySupersededError. A loop told to iterate
// would therefore consolidate once and then talk itself into an error,
// which is what agentworker-vlk's review found it doing. The prompt
// asks for all of the searching first and none of it afterwards, and
// every update_memory receipt names the ids that call superseded, so
// the loop can see what it has already spent without asking the store
// again.
//
// The alternative, having the read tools resolve the calling thread's
// run branch when it has one, is a change to a contract every reader in
// the build shares (tools.go's header, and agentworker-aa1). It is also
// one that would make a read answer differently on a replay than on the
// first attempt, since the replayed loop finds the dead attempt's
// commits already on the branch, which is the determinism the write
// path's idempotency key exists to hold. Neither is this pass's to
// decide, so the pass is shaped to the contract instead.

const (
	// DreamingGraphName names the pass's graph, and so the thread ids its
	// runs get and the job the scheduler runs it as.
	DreamingGraphName = "dreaming"

	// DreamingModel is the alias the pass drafts with. The graph names the
	// alias and the machine's models.yaml says what it means, the split
	// every shipped definition makes.
	DreamingModel = "smart"

	// DreamingBudget bounds one pass in tokens, counted the way every
	// agent node's budget is. Deliberately modest: the pass runs
	// unattended on a machine that is usually also hosting the model, and
	// consolidation is never urgent. A group the budget does not cover in
	// one night is consolidated over several, since each pass supersedes
	// what it merged and the next starts from what is left.
	DreamingBudget = 60000

	// dreamingNode is the one node of the pass.
	dreamingNode = "dream"
)

// Dreaming returns the consolidation pass over group as a graph: one
// agent node drafting with load_memory, read_memory and update_memory
// under DreamingBudget, and the four channels those tools write, since
// the loop returns every channel its calls wrote and the merge barrier
// refuses one the graph does not declare.
//
// The group is named in the prompt because an agent node declares no
// inputs and its prompt is the whole of what the loop starts from. The
// bundled DefaultRules for the same group allow the calls the prompt asks
// for, so a dream configured under its group runs unattended, and a
// write the model aims at any other group falls to the surrounding rule
// set like any other cross-group call.
//
// One attempt per run. A retry would replay the loop on a branch that
// already holds the first attempt's commits, and a second consolidation
// of records the first attempt superseded fails at the store, so a pass
// that dies is discarded and the next night's starts clean.
//
// The graph is validated before it is returned, since a graph built in
// Go skips the load that validates a definition, and the pass has to be
// refused here rather than at the first node if this file and the
// engine's rules ever drift.
func Dreaming(group string) (*engine.Graph, error) {
	if err := validateGroup(group); err != nil {
		return nil, err
	}
	g := &engine.Graph{
		Version:     engine.SchemaVersion,
		Name:        DreamingGraphName,
		Description: "Consolidates a memory group's overlapping records into dense ones, on a run branch that reaches the group only if the pass succeeds.",
		Entry:       dreamingNode,
		Channels: []engine.Channel{
			{Name: ChannelBlocks, Type: engine.TypeObject},
			{Name: ChannelIndex, Type: engine.TypeObject},
			{Name: ChannelResults, Type: engine.TypeArray},
			{Name: ChannelWrite, Type: engine.TypeObject},
		},
		Nodes: []engine.Node{{
			ID:    dreamingNode,
			Kind:  engine.KindAgent,
			Retry: engine.RetryPolicy{PerEntry: 1, MaxEntries: 1},
			Agent: &engine.AgentNode{
				Model:  DreamingModel,
				Prompt: dreamingPrompt(group),
				Tools:  []string{toolLoadMemory, toolReadMemory, toolUpdateMemory},
				Budget: engine.Budget{Tokens: DreamingBudget},
			},
		}},
		Retention: engine.DefaultRetention(),
	}
	if err := engine.Validate(g); err != nil {
		return nil, fmt.Errorf("the dreaming graph does not validate: %w", err)
	}
	return g, nil
}

// DreamingCalls returns the calls the pass makes over group as the
// permission engine sees them: one per tool, with the surface that
// tool's own Surface func builds for the arguments the prompt asks for.
// A rule set that allows all three runs the pass unattended, which is
// what DefaultRules(group) is for, and a composition root checks them
// before the first model call so a dream that would stop to ask is
// refused rather than parked.
//
// Refusing is the whole point. A dream runs at three in the morning
// over a graph that exists only in Go, so an ask it raises has nobody
// to answer it and no definition for "agent resume" to name: the run
// waits forever, the scheduler counts the job done, and the branch it
// forked is never settled. Everything about that is better said before
// the model is paid for, which is the argument the bare-deny check
// already makes for itself.
//
// read_memory's surface is the query text (#68's table, and see
// DefaultRules), which nothing can predict, so its call carries an
// empty surface. That is what a bare rule matches, which is the form
// DefaultRules uses and the only form a check made before the loop runs
// can judge. A scoped rule on read_memory that asks about some queries
// and not others is not caught here, and is caught at runtime instead,
// where a park is the pass failing.
func DreamingCalls(group string) ([]permissions.ToolCall, error) {
	if err := validateGroup(group); err != nil {
		return nil, err
	}
	return []permissions.ToolCall{
		{Tool: toolLoadMemory, Surface: group},
		{Tool: toolReadMemory},
		{Tool: toolUpdateMemory, Surface: group + "/" + tierRecord},
	}, nil
}

// dreamingPrompt is the task the loop starts from. It is instructions,
// which is what a prompt is, and everything the model learns about the
// group afterwards arrives as tool results, which is data: nothing from
// the store is spliced in here.
func dreamingPrompt(group string) string {
	return fmt.Sprintf(`You are consolidating memory group %[1]q while nothing else is using it.

Its records were written one at a time by earlier runs, so several may say the same thing in different words, or each hold part of one fact. Replace each such set with one dense record, and leave everything else as it is.

This is a single pass: you do all of your reading first, then all of your writing, and then you stop.
1. Call load_memory with group %[1]q to see the group's blocks and how many records it holds.
2. Call read_memory with group %[1]q to find those records. It matches words inside a record, so search with words a record itself would contain: "*", "all records" and "everything" match nothing. Start from the topics the blocks name and from what the group is called, and when a group has no blocks, from the plain nouns its records would use. Each result carries a record's id and its content. Stop searching once your searches have turned up as many records as load_memory counted, or once three searches in a row come back empty: a group you cannot search is one to leave exactly as it is.
3. Then, for each set of records that overlap, call update_memory with group %[1]q, tier "record", content holding everything those records say in one clear entry, and supersedes listing every id the entry replaces. Keep every fact, name, date and number: a consolidated record that drops something is worse than the records it replaces. Do not write blocks, and do not rewrite a record only to rephrase it. A record that overlaps nothing is left alone.
4. Stop, with no further calls. Never write a record about this pass, about what you could not find, or about what you did: the group holds what it knows, not a log of the night.

Do not call read_memory again once you have called update_memory. A search answers with what the group has already agreed, which does not include anything you have written in this pass, so a record you have just superseded still comes back as live. Superseding the same record twice is an error. Each update_memory result lists the ids that call superseded: those ids are spent, and no later call may name one again.

A group with no overlapping records is left exactly as it was: make no calls to update_memory at all.`, group)
}
