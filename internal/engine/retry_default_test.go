package engine

import (
	"context"
	"slices"
	"testing"
)

// An agent node that declares no retry runs once in a run. Its failure
// takes its error route, and when that route leads back to it, the node is
// out of attempts and takes the error route again without running, which
// is what the error route always did with a spent node. One that declares
// retry runs again, and a node of another kind keeps the same default.
func TestAgentNodeRetriesOnlyWhenItDeclaresRetry(t *testing.T) {
	const agentNode = `
  work:
    kind: agent
    model: smart
    prompt: Do the thing.
    budget: { tokens: 100 }
    routes: [next]`
	const toolNode = `
  work:
    kind: tool
    tool: web_fetch
    routes: [next]`
	graph := func(node, retry string) string {
		return `
version: v1
name: agent-retry-default
entry: work
nodes:` + node + retry + `
  fix:
    kind: function
    fn: notify
    routes: [again]
  after: { kind: function, fn: notify }
edges:
  work:
    next: after
    error: fix
  fix:
    again: work
`
	}
	tests := []struct {
		name string
		def  string
		runs int
	}{
		{"agent, no retry", graph(agentNode, ""), 1},
		{"agent, retry declared", graph(agentNode, "\n    retry: { per_entry: 2 }"), 2},
		{"agent, entries declared", graph(agentNode, "\n    retry: { max_entries: 3 }"), 3},
		{"tool, no retry", graph(toolNode, ""), 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newPriorRunner(map[string]int{"work": 10}, map[string][]string{"fix": slices.Repeat([]string{"again"}, 50)})
			e, _ := newExec(t, tt.def, r)
			e.MaxSteps = 30
			if _, err := e.Run(context.Background(), "t1"); err == nil {
				t.Fatal("a node failing on every attempt behind an error route that loops back finished the run")
			}
			if got := r.calls["work"]; got != tt.runs {
				t.Errorf("work ran %d times, want %d", got, tt.runs)
			}
		})
	}
}
