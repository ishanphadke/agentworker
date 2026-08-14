package engine

import (
	"context"
	"errors"
	"testing"
)

var errNotWritten = errors.New("memory store rejected the write")

// The tenth sample workflow, built in Go rather than parsed from YAML.
//
// Sleep-time consolidation is not a workflow anyone authors. The scheduler
// triggers it while the machine is idle, it reads whatever memory exists,
// and nothing about it is per-agent configuration. Expressing it in code
// keeps it out of the user's agents directory, where it would only invite
// edits that break the memory system.
//
// It also demonstrates that the YAML format is one way to produce a Graph
// and not the only one. Both paths land on the same types and go through
// the same validation, which is what the format contract promises.
func dreamingGraph() *Graph {
	return &Graph{
		Version:     SchemaVersion,
		Name:        "sleep-time-consolidation",
		Description: "Reorganizes memory while the machine is idle.",
		Entry:       "gather",

		Channels: []Channel{
			{Name: "since", Type: TypeString},
			{Name: "sessions", Type: TypeArray, Reducer: ReducerAppend},
			{Name: "candidates", Type: TypeArray, Reducer: ReducerAppend},
			{Name: "rewritten", Type: TypeArray, Reducer: ReducerAppend},
			{Name: "superseded", Type: TypeArray, Reducer: ReducerAppend},
			{Name: "consolidated", Type: TypeInteger, Reducer: ReducerAdd},
		},

		Nodes: []Node{
			{
				ID:     "gather",
				Kind:   KindTool,
				Routes: []string{"found", "nothing"},
				Retry:  RetryPolicy{PerEntry: 2, MaxEntries: 1},
				Tool:   &ToolNode{Tool: "memory_recent_sessions", Args: map[string]string{"after": "since"}},
			},
			{
				// Cheap and deterministic, so it runs before anything
				// expensive decides whether there is work worth doing.
				ID:       "worth_doing",
				Kind:     KindFunction,
				Routes:   []string{"proceed", "skip"},
				Retry:    RetryPolicy{PerEntry: 1, MaxEntries: 1},
				Function: &FunctionNode{Fn: "consolidation_threshold", Args: map[string]string{"items": "sessions"}},
			},
			{
				// The agent decides what is worth remembering, which is not
				// something a fixed chain can enumerate ahead of time. The
				// budget is what stops it running until morning.
				ID:     "reflect",
				Kind:   KindAgent,
				Routes: []string{"rewrote", "nothing_useful"},
				Retry:  RetryPolicy{PerEntry: 2, MaxEntries: 2},
				Agent: &AgentNode{
					Model: "smart",
					Tools: []string{"memory_read_block", "memory_search_archival", "memory_draft_block"},
					Budget: Budget{
						// Deliberately modest. This runs unattended on a
						// machine that is also hosting the model, and a
						// consolidation pass is never urgent.
						Tokens: 60000,
					},
				},
			},
			{
				ID:     "commit",
				Kind:   KindTool,
				Routes: []string{"written"},
				Retry:  RetryPolicy{PerEntry: 3, MaxEntries: 2},
				Tool:   &ToolNode{Tool: "memory_write_blocks", Args: map[string]string{"blocks": "rewritten"}},
			},
			{
				ID:       "retire_superseded",
				Kind:     KindFunction,
				Retry:    RetryPolicy{PerEntry: 1, MaxEntries: 1},
				Function: &FunctionNode{Fn: "memory_retire", Args: map[string]string{"ids": "superseded"}},
			},
			{
				ID:       "skip",
				Kind:     KindFunction,
				Retry:    RetryPolicy{PerEntry: 1, MaxEntries: 1},
				Function: &FunctionNode{Fn: "record_no_consolidation"},
			},
			{
				// No human anywhere in this graph. A consolidation pass that
				// woke someone at 3am to approve a memory rewrite would be
				// worse than not running.
				ID:       "rollback",
				Kind:     KindFunction,
				Retry:    RetryPolicy{PerEntry: 1, MaxEntries: 1},
				Function: &FunctionNode{Fn: "memory_restore_snapshot"},
			},
		},

		Edges: []Edge{
			{From: "gather", Routes: map[string][]string{
				"found":   {"worth_doing"},
				"nothing": {"skip"},
			}},
			{From: "worth_doing", Routes: map[string][]string{
				"proceed": {"reflect"},
				"skip":    {"skip"},
			}},
			{From: "reflect", Routes: map[string][]string{
				"rewrote":        {"commit"},
				"nothing_useful": {"skip"},
			}},
			{From: "commit", Routes: map[string][]string{
				"written":  {"retire_superseded"},
				ErrorRoute: {"rollback"},
			}},
		},

		// Nothing here is worth keeping once it has run. The report records
		// how many memories were consolidated, which is the only part
		// anyone will ever look at.
		Retention: Retention{OnSuccess: RetainReportOnly, OnFailure: RetainKeepAll},
	}
}

func TestSampleDreamingGraphIsValid(t *testing.T) {
	if err := Validate(dreamingGraph()); err != nil {
		t.Fatalf("the code-defined sample does not validate: %v", err)
	}
}

// A graph built in Go runs through the same executor as one parsed from
// YAML, which is the claim the format contract rests on.
func TestSampleDreamingGraphRuns(t *testing.T) {
	g := dreamingGraph()
	r := newRunner().
		on("gather", scripted{res: Result{Route: "found", Writes: Writes{"sessions": "s1"}}}).
		on("worth_doing", scripted{res: Result{Route: "proceed"}}).
		on("reflect",
			scripted{res: Result{More: true, Writes: Writes{"candidates": "c1"}}},
			scripted{res: Result{More: true, Writes: Writes{"candidates": "c2"}}},
			scripted{res: Result{Route: "rewrote", Writes: Writes{"rewritten": "block1"}}},
		).
		on("commit", scripted{res: Result{Route: "written", Writes: Writes{"consolidated": 1}}})

	cp := NewMemoryCheckpointer()
	e := &Executor{Graph: g, Runner: r, Checkpointer: cp}

	final, err := e.Run(context.Background(), "nightly-1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}
	if r.count("retire_superseded") != 1 {
		t.Errorf("the retirement step ran %d times, want 1", r.count("retire_superseded"))
	}
	if r.count("rollback") != 0 {
		t.Error("rollback should not run on a clean pass")
	}

	// The agent's iterations are checkpointed individually, so a crash
	// partway through a consolidation costs one step rather than the
	// whole pass.
	report, err := BuildReport(context.Background(), cp, "nightly-1", g.Name)
	if err != nil {
		t.Fatalf("BuildReport: %v", err)
	}
	if report.AgentIterations["reflect"] < 2 {
		t.Errorf("agent iterations = %d, want one checkpoint per loop step", report.AgentIterations["reflect"])
	}
}

// The error route exists so a half-written memory rewrite is undone rather
// than left in place.
func TestSampleDreamingGraphRollsBackAFailedCommit(t *testing.T) {
	g := dreamingGraph()
	r := newRunner().
		on("gather", scripted{res: Result{Route: "found", Writes: Writes{"sessions": "s1"}}}).
		on("worth_doing", scripted{res: Result{Route: "proceed"}}).
		on("reflect", scripted{res: Result{Route: "rewrote", Writes: Writes{"rewritten": "block1"}}}).
		on("commit", scripted{err: errNotWritten})

	e := &Executor{Graph: g, Runner: r, Checkpointer: NewMemoryCheckpointer()}
	if _, err := e.Run(context.Background(), "nightly-2"); err != nil {
		t.Fatalf("the error route should have handled the failure: %v", err)
	}
	if r.count("rollback") != 1 {
		t.Errorf("rollback ran %d times, want 1", r.count("rollback"))
	}
	// Three attempts, not the 3x2 ceiling. The error route leads to
	// rollback rather than back to commit, so only one entry is ever
	// spent. The second entry would be reached only by a graph that
	// routes its own failure back into the failing node.
	if got := r.count("commit"); got != 3 {
		t.Errorf("commit ran %d times, want its 3 attempts in one entry", got)
	}
}
