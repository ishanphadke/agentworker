package engine

import (
	"errors"
	"strings"
	"testing"
)

// mapResolver resolves subgraphs from definitions held in memory, so
// inlining tests need no file system.
type mapResolver map[string]string

func (m mapResolver) Resolve(source string) (*Graph, error) {
	def, ok := m[source]
	if !ok {
		return nil, errors.New("no such subgraph")
	}
	// parse, not Load: a subgraph is inlined into its parent and validated
	// there, so it need not stand alone as a runnable graph.
	return parse([]byte(def))
}

const validatorSub = `
version: v1
name: validator
entry: check
state:
  text: string
  verdict: string
nodes:
  check:
    kind: function
    fn: validate
    args: { input: text }
    routes: [ok, bad]
  fix:
    kind: function
    fn: repair
    args: { input: text }
edges:
  check:
    ok: fix
    bad: fix
`

const parentWithSub = `
version: v1
name: parent
entry: draft
state:
  draft: string
  result: string
nodes:
  draft:
    kind: model
    model: fast
    prompt: Write something.
    routes: [done]
    output_schema: { type: object }
  validate:
    kind: subgraph
    source: validator.yaml
    inputs: { text: draft }
    outputs: { verdict: result }
edges:
  draft:
    done: validate
`

func TestInlineReplacesSubgraphNodes(t *testing.T) {
	g := mustParse(t, parentWithSub)
	r := mapResolver{"validator.yaml": validatorSub}

	out, err := Inline(g, r)
	if err != nil {
		t.Fatalf("Inline: %v", err)
	}

	for _, n := range out.Nodes {
		if n.Kind == KindSubgraph {
			t.Fatalf("node %q is still a subgraph after inlining", n.ID)
		}
	}

	// The subgraph's nodes arrive namespaced under the node they replaced.
	for _, want := range []string{"validate.check", "validate.fix"} {
		if _, ok := out.Node(want); !ok {
			t.Errorf("expected inlined node %q", want)
		}
	}
	if _, ok := out.Node("validate"); ok {
		t.Error("the subgraph node itself should be gone")
	}
}

// An edge that pointed at the subgraph node now points at its entry.
func TestInlineRewritesEdgesToTheSubgraphEntry(t *testing.T) {
	out, err := Inline(mustParse(t, parentWithSub), mapResolver{"validator.yaml": validatorSub})
	if err != nil {
		t.Fatalf("Inline: %v", err)
	}
	e, ok := out.Edge("draft")
	if !ok {
		t.Fatal("parent edge missing")
	}
	if got := e.Routes["done"]; len(got) != 1 || got[0] != "validate.check" {
		t.Errorf("route done = %v, want the namespaced subgraph entry", got)
	}
}

// The subgraph's own edges come along, namespaced on both ends.
func TestInlineNamespacesSubgraphEdges(t *testing.T) {
	out, err := Inline(mustParse(t, parentWithSub), mapResolver{"validator.yaml": validatorSub})
	if err != nil {
		t.Fatalf("Inline: %v", err)
	}
	e, ok := out.Edge("validate.check")
	if !ok {
		t.Fatal("inlined subgraph edge missing")
	}
	if got := e.Routes["ok"]; len(got) != 1 || got[0] != "validate.fix" {
		t.Errorf("route ok = %v, want validate.fix", got)
	}
}

// The mapping is what stops a reusable flow from reading state it was not
// handed. A subgraph channel the parent maps is rewritten to the parent's
// name wherever the subgraph referenced it.
func TestInlineAppliesChannelMapping(t *testing.T) {
	out, err := Inline(mustParse(t, parentWithSub), mapResolver{"validator.yaml": validatorSub})
	if err != nil {
		t.Fatalf("Inline: %v", err)
	}
	check, ok := out.Node("validate.check")
	if !ok {
		t.Fatal("inlined node missing")
	}
	if got := check.Function.Args["input"]; got != "draft" {
		t.Errorf("arg input = %q, want the parent channel %q", got, "draft")
	}
}

// Two uses of one subgraph must not collide, which is the whole point of
// namespacing by the host node's id.
func TestInlineTwoUsesDoNotCollide(t *testing.T) {
	const parent = `
version: v1
name: parent
entry: first
state:
  draft: string
  result: string
nodes:
  first:
    kind: subgraph
    source: validator.yaml
    inputs: { text: draft }
  second:
    kind: subgraph
    source: validator.yaml
    inputs: { text: draft }
`
	out, err := Inline(mustParse(t, parent), mapResolver{"validator.yaml": validatorSub})
	if err != nil {
		t.Fatalf("Inline: %v", err)
	}
	for _, want := range []string{"first.check", "first.fix", "second.check", "second.fix"} {
		if _, ok := out.Node(want); !ok {
			t.Errorf("expected node %q", want)
		}
	}
	if len(out.Nodes) != 4 {
		t.Errorf("got %d nodes, want 4", len(out.Nodes))
	}
}

// Entry is rewritten when the graph starts at a subgraph node, or the run
// would begin at an id that no longer exists.
func TestInlineRewritesEntry(t *testing.T) {
	const parent = `
version: v1
name: parent
entry: validate
state:
  draft: string
nodes:
  validate:
    kind: subgraph
    source: validator.yaml
    inputs: { text: draft }
`
	out, err := Inline(mustParse(t, parent), mapResolver{"validator.yaml": validatorSub})
	if err != nil {
		t.Fatalf("Inline: %v", err)
	}
	if out.Entry != "validate.check" {
		t.Errorf("entry = %q, want validate.check", out.Entry)
	}
}

func TestInlineDetectsCycles(t *testing.T) {
	const selfReferential = `
version: v1
name: loop
entry: again
nodes:
  again:
    kind: subgraph
    source: loop.yaml
`
	_, err := Inline(mustParse(t, selfReferential), mapResolver{"loop.yaml": selfReferential})
	if err == nil {
		t.Fatal("a subgraph including itself should be rejected")
	}
	if !strings.Contains(err.Error(), "includes itself") {
		t.Errorf("error should name the cycle, got: %v", err)
	}
}

func TestInlineDetectsMutualCycles(t *testing.T) {
	const a = `
version: v1
name: a
entry: n
nodes:
  n: { kind: subgraph, source: b.yaml }
`
	const b = `
version: v1
name: b
entry: n
nodes:
  n: { kind: subgraph, source: a.yaml }
`
	_, err := Inline(mustParse(t, a), mapResolver{"a.yaml": a, "b.yaml": b})
	if err == nil {
		t.Fatal("a mutual cycle should be rejected")
	}
	if !strings.Contains(err.Error(), "includes itself") {
		t.Errorf("error should name the cycle, got: %v", err)
	}
}

// Mapping a channel the subgraph never declares is a mistake worth naming,
// since the mapping would silently do nothing.
func TestInlineRejectsUnknownChannelMapping(t *testing.T) {
	const parent = `
version: v1
name: parent
entry: validate
state:
  draft: string
nodes:
  validate:
    kind: subgraph
    source: validator.yaml
    inputs: { nonexistent: draft }
`
	_, err := Inline(mustParse(t, parent), mapResolver{"validator.yaml": validatorSub})
	if err == nil {
		t.Fatal("mapping an undeclared channel should be rejected")
	}
	if !strings.Contains(err.Error(), "nonexistent") {
		t.Errorf("error should name the channel, got: %v", err)
	}
}

func TestInlineReportsUnresolvableSource(t *testing.T) {
	_, err := Inline(mustParse(t, parentWithSub), mapResolver{})
	if err == nil {
		t.Fatal("an unresolvable source should be reported")
	}
	if !strings.Contains(err.Error(), "validator.yaml") {
		t.Errorf("error should name the source, got: %v", err)
	}
}

// Nesting works, and the namespace accumulates so ids stay unique at every
// level.
func TestInlineNested(t *testing.T) {
	const inner = `
version: v1
name: inner
entry: leaf
nodes:
  leaf: { kind: function, fn: work }
`
	const middle = `
version: v1
name: middle
entry: wrap
nodes:
  wrap: { kind: subgraph, source: inner.yaml }
`
	const outer = `
version: v1
name: outer
entry: nest
nodes:
  nest: { kind: subgraph, source: middle.yaml }
`
	out, err := Inline(mustParse(t, outer), mapResolver{"inner.yaml": inner, "middle.yaml": middle})
	if err != nil {
		t.Fatalf("Inline: %v", err)
	}
	if _, ok := out.Node("nest.wrap.leaf"); !ok {
		var ids []string
		for _, n := range out.Nodes {
			ids = append(ids, n.ID)
		}
		t.Fatalf("expected nest.wrap.leaf, got %v", ids)
	}
	if out.Entry != "nest.wrap.leaf" {
		t.Errorf("entry = %q, want nest.wrap.leaf", out.Entry)
	}
}

// A graph with no subgraphs passes straight through, and the original is
// never modified.
func TestInlineLeavesPlainGraphsAlone(t *testing.T) {
	g := mustParse(t, validDefinition)
	before := len(g.Nodes)

	out, err := Inline(g, mapResolver{})
	if err != nil {
		t.Fatalf("Inline: %v", err)
	}
	if len(out.Nodes) != before {
		t.Errorf("node count changed: %d to %d", before, len(out.Nodes))
	}
	if len(g.Nodes) != before {
		t.Error("Inline modified its argument")
	}
}

// Inlining runs before validation, so an agent hidden inside a forked
// subgraph is caught by the parallel-agent check.
func TestInlinedAgentsAreCaughtByValidation(t *testing.T) {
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
	inlined, err := Inline(mustParse(t, parent), mapResolver{"worker.yaml": agentSub})
	if err != nil {
		t.Fatalf("Inline: %v", err)
	}
	err = Validate(inlined)
	if err == nil {
		t.Fatal("two subgraphs each holding an agent should be rejected once inlined")
	}
	if !strings.Contains(err.Error(), "one super-step") {
		t.Errorf("error should be the parallel-agent rejection, got: %v", err)
	}
}
