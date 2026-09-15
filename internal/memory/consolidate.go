package memory

import (
	"fmt"

	"github.com/ishanphadke/agentworker/internal/engine"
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

// dreamingPrompt is the task the loop starts from. It is instructions,
// which is what a prompt is, and everything the model learns about the
// group afterwards arrives as tool results, which is data: nothing from
// the store is spliced in here.
func dreamingPrompt(group string) string {
	return fmt.Sprintf(`You are consolidating memory group %[1]q while nothing else is using it.

Its records were written one at a time by earlier runs, so several may say the same thing in different words, or each hold part of one fact. Replace each such set with one dense record, and leave everything else as it is.

Work through it like this:
1. Call load_memory with group %[1]q to see the group's blocks and how many records it holds.
2. Call read_memory with group %[1]q and a query for each topic the blocks name, or for terms the records are likely to share, and read what comes back. Each result carries the record's id and its content.
3. Where two or more records overlap, call update_memory with group %[1]q, tier "record", content holding everything those records say in one clear entry, and supersedes listing every id the entry replaces. Keep every fact, name, date and number: a consolidated record that drops something is worse than the records it replaces. Do not write blocks, and do not rewrite a record only to rephrase it.
4. Search again for other topics while the searches keep turning up overlap.

Stop, with no further calls, when there is nothing left to consolidate. A group with no overlapping records is left exactly as it was.`, group)
}
