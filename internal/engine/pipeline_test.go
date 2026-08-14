package engine

import (
	"strings"
	"testing"
)

// Load owns the parse, inline, validate sequence. These tests fence the
// cases where doing one of those steps out of order, or not at all, would
// let a broken definition through.

func TestLoadRunsTheWholePipeline(t *testing.T) {
	g, err := Load([]byte(parentWithSub), mapResolver{"validator.yaml": validatorSub})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	for _, n := range g.Nodes {
		if n.Kind == KindSubgraph {
			t.Fatalf("node %q survived as a subgraph, so Load did not inline", n.ID)
		}
	}
	if _, ok := g.Node("validate.check"); !ok {
		t.Error("expected the inlined subgraph nodes")
	}
}

func TestLoadRejectsAParseError(t *testing.T) {
	_, err := Load([]byte("version: v1\nname: x\nentry: n\nnodes:\n  n: { kind: wizard }\n"), nil)
	if err == nil || !strings.Contains(err.Error(), "unknown kind") {
		t.Fatalf("want a parse error, got: %v", err)
	}
}

func TestLoadRejectsAValidationError(t *testing.T) {
	_, err := Load([]byte("version: v1\nname: x\nentry: nowhere\nnodes:\n  n: { kind: function, fn: f }\n"), nil)
	if err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("want a validation error, got: %v", err)
	}
}

// The case that motivated folding the stages together. Two subgraphs, each
// holding an agent, forked from one node. Nothing is wrong with either
// file on its own, and validating before inlining would see two ordinary
// subgraph nodes and pass. Load inlines first, so the agents are visible
// when the parallel-agent check runs.
func TestLoadCatchesProblemsOnlyVisibleAfterInlining(t *testing.T) {
	const agentSub = `
version: v1
name: worker
entry: run
nodes:
  run: { kind: agent, model: smart, budget: { tokens: 100 } }
`
	const parent = `
version: v1
name: parent
entry: start
nodes:
  start: { kind: function, fn: noop, routes: [go] }
  a: { kind: subgraph, source: worker.yaml }
  b: { kind: subgraph, source: worker.yaml }
edges:
  start:
    go: [a, b]
`
	r := mapResolver{"worker.yaml": agentSub}

	// Validating the parsed graph on its own misses it, which is the
	// mistake Load exists to prevent.
	if err := Validate(mustParse(t, parent)); err != nil {
		t.Fatalf("the un-inlined graph looks fine, which is the point: %v", err)
	}

	_, err := Load([]byte(parent), r)
	if err == nil {
		t.Fatal("Load should reject two agents forked from one node")
	}
	if !strings.Contains(err.Error(), "one super-step") {
		t.Errorf("want the parallel-agent rejection, got: %v", err)
	}
}

// Inlining can also introduce a dangling reference, since edges are
// rewritten to namespaced ids. Validation has to run after that rewrite.
func TestLoadValidatesTheInlinedGraph(t *testing.T) {
	const sub = `
version: v1
name: broken
entry: only
nodes:
  only: { kind: function, fn: f, routes: [out] }
edges:
  only:
    out: ghost
`
	const parent = `
version: v1
name: parent
entry: wrap
nodes:
  wrap: { kind: subgraph, source: broken.yaml }
`
	_, err := Load([]byte(parent), mapResolver{"broken.yaml": sub})
	if err == nil {
		t.Fatal("a subgraph edge pointing nowhere should be caught after inlining")
	}
	if !strings.Contains(err.Error(), "not a node") {
		t.Errorf("want a dangling target error, got: %v", err)
	}
}

// A definition with no subgraphs needs no resolver, so the common case
// stays simple.
func TestLoadAcceptsANilResolverWithoutSubgraphs(t *testing.T) {
	if _, err := Load([]byte(validDefinition), nil); err != nil {
		t.Fatalf("a graph without subgraphs should load with no resolver: %v", err)
	}
}

// A definition that does name subgraphs gets told what is missing instead
// of panicking on a nil interface.
func TestLoadReportsAMissingResolver(t *testing.T) {
	_, err := Load([]byte(parentWithSub), nil)
	if err == nil {
		t.Fatal("subgraphs with no resolver should be an error")
	}
	if !strings.Contains(err.Error(), "no resolver") {
		t.Errorf("error should say a resolver is missing, got: %v", err)
	}
}
