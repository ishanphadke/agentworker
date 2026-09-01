package engine

import (
	"context"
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
    output_schema: { type: object, properties: { text: { type: string } } }
    outputs: { text: draft }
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

// A model node's inputs and outputs name channels exactly as a function
// node's args do, so the same mapping has to reach them. Left unrenamed,
// the pasted node would read and write the subgraph's inner names, which
// the parent does not declare, and every use of a subgraph holding a model
// node would fail to load.
func TestInlineAppliesChannelMappingToAModelNode(t *testing.T) {
	const grader = `
version: v1
name: grader
entry: grade
state:
  text: string
  verdict: string
nodes:
  grade:
    kind: model
    model: fast
    prompt: Grade it.
    inputs: { text: text }
    output_schema: { type: object, properties: { verdict: { type: string } } }
    outputs: { verdict: verdict }
`
	const parent = `
version: v1
name: parent
entry: review
state:
  article: string
  grade: string
nodes:
  review:
    kind: subgraph
    source: grader.yaml
    inputs: { text: article }
    outputs: { verdict: grade }
`
	g, err := Load([]byte(parent), mapResolver{"grader.yaml": grader})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	n, ok := g.Node("review.grade")
	if !ok {
		t.Fatal("inlined node missing")
	}
	if got := n.Model.Inputs["text"]; got != "article" {
		t.Errorf("input text = %q, want the parent channel %q", got, "article")
	}
	if got := n.Model.Outputs["verdict"]; got != "grade" {
		t.Errorf("output verdict = %q, want the parent channel %q", got, "grade")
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

// A subgraph that does not end the branch hands its exits whatever left the
// subgraph node. Dropping that edge instead would leave everything
// downstream unreachable, and since a node nothing points at is not a
// validation error, the run would simply stop early without complaint.
func TestInlineChainsPastASubgraph(t *testing.T) {
	const sub = `
version: v1
name: checker
entry: check
state:
  text: string
nodes:
  check: { kind: function, fn: validate, routes: [done] }
`
	const parent = `
version: v1
name: parent
entry: prep
state:
  body: string
nodes:
  prep: { kind: function, fn: prep, routes: [go] }
  checked:
    kind: subgraph
    source: checker.yaml
    inputs: { text: body }
    routes: [done]
  after: { kind: function, fn: finish }
edges:
  prep:
    go: checked
  checked:
    done: after
`
	g, err := Load([]byte(parent), mapResolver{"checker.yaml": sub})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	e, ok := g.Edge("checked.check")
	if !ok {
		t.Fatal("the subgraph's exit node has no outgoing edge")
	}
	if got := e.Routes["done"]; len(got) != 1 || got[0] != "after" {
		t.Fatalf("exit routes to %v, want the parent's target [after]", got)
	}

	// And it runs, which is the part that was silently broken.
	r := newRunner().
		on("prep", scripted{res: Result{Route: "go"}}).
		on("checked.check", scripted{res: Result{Route: "done"}})

	ex := &Executor{Graph: g, Runner: r, Checkpointer: NewMemoryCheckpointer()}
	if _, err := ex.Run(context.Background(), "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if r.count("after") != 1 {
		t.Errorf("the node after the subgraph ran %d times, want 1", r.count("after"))
	}
}

// A subgraph that ends the branch keeps working, so the fix does not
// require every subgraph to declare exits.
func TestInlineTerminalSubgraphNeedsNoOnwardEdge(t *testing.T) {
	const sub = `
version: v1
name: finisher
entry: last
nodes:
  last: { kind: tool, tool: notify }
`
	const parent = `
version: v1
name: parent
entry: done
nodes:
  done: { kind: subgraph, source: finisher.yaml }
`
	g, err := Load([]byte(parent), mapResolver{"finisher.yaml": sub})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if _, ok := g.Edge("done.last"); ok {
		t.Error("a terminal subgraph should gain no edges")
	}
}

// Every exit inherits the onward edge, not just one of them.
func TestInlineChainsFromEveryExit(t *testing.T) {
	const sub = `
version: v1
name: forked
entry: split
nodes:
  split: { kind: function, fn: split, routes: [a, b] }
  left: { kind: function, fn: l, routes: [done] }
  right: { kind: function, fn: r, routes: [done] }
edges:
  split:
    a: left
    b: right
`
	const parent = `
version: v1
name: parent
entry: work
nodes:
  work: { kind: subgraph, source: forked.yaml, routes: [done] }
  after: { kind: function, fn: finish }
edges:
  work:
    done: after
`
	g, err := Load([]byte(parent), mapResolver{"forked.yaml": sub})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	for _, exit := range []string{"work.left", "work.right"} {
		e, ok := g.Edge(exit)
		if !ok {
			t.Errorf("exit %q gained no onward edge", exit)
			continue
		}
		if got := e.Routes["done"]; len(got) != 1 || got[0] != "after" {
			t.Errorf("exit %q routes to %v, want [after]", exit, got)
		}
	}
	// The internal node that already routes onward is left alone.
	e, _ := g.Edge("work.split")
	if _, hasDone := e.Routes["done"]; hasDone {
		t.Error("a node that already routes onward should not inherit the parent's edge")
	}
}

// Exits that report different outcomes take different edges. A subgraph
// whose clean path exits on "ok" must not also own the edge for
// "rejected", or validation rejects the graph for carrying an edge the
// node never emits.
func TestInlineSplitsOnwardEdgesByExitLabel(t *testing.T) {
	const sub = `
version: v1
name: gate
entry: scan
nodes:
  scan: { kind: function, fn: scan, routes: [clean, dirty] }
  passed: { kind: function, fn: pass, routes: [ok] }
  blocked: { kind: function, fn: block, routes: [rejected] }
edges:
  scan:
    clean: passed
    dirty: blocked
`
	const parent = `
version: v1
name: parent
entry: check
nodes:
  check: { kind: subgraph, source: gate.yaml, routes: [ok, rejected] }
  ship: { kind: tool, tool: publish }
  fix: { kind: function, fn: repair }
edges:
  check:
    ok: ship
    rejected: fix
`
	g, err := Load([]byte(parent), mapResolver{"gate.yaml": sub})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	passed, ok := g.Edge("check.passed")
	if !ok {
		t.Fatal("the clean exit gained no edge")
	}
	if len(passed.Routes) != 1 || passed.Routes["ok"][0] != "ship" {
		t.Errorf("clean exit routes = %v, want only ok -> ship", passed.Routes)
	}

	blocked, ok := g.Edge("check.blocked")
	if !ok {
		t.Fatal("the blocked exit gained no edge")
	}
	if len(blocked.Routes) != 1 || blocked.Routes["rejected"][0] != "fix" {
		t.Errorf("blocked exit routes = %v, want only rejected -> fix", blocked.Routes)
	}
}

// One node can both carry on inside the subgraph and leave it, under
// different labels. A retry loop with a way out is the ordinary shape of
// that, and it must not cost the author a node that exists only to pass
// the exit along.
func TestInlineSplitsOneNodeBetweenInsideAndOut(t *testing.T) {
	const sub = `
version: v1
name: gate
entry: check
state:
  attempts: { type: integer, reducer: add }
nodes:
  check: { kind: function, fn: check, routes: [retry, done] }
  wait: { kind: function, fn: backoff, routes: [again] }
edges:
  check:
    retry: wait
  wait:
    again: check
`
	const parent = `
version: v1
name: parent
entry: gate
nodes:
  gate: { kind: subgraph, source: gate.yaml, routes: [done] }
  ship: { kind: tool, tool: publish }
edges:
  gate:
    done: ship
`
	g, err := Load([]byte(parent), mapResolver{"gate.yaml": sub})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	e, ok := g.Edge("gate.check")
	if !ok {
		t.Fatal("the gate node lost its edges")
	}
	// One block, holding both what the subgraph wired and what it inherited.
	if got := len(e.Routes); got != 2 {
		t.Fatalf("routes = %v, want both retry and done", e.Routes)
	}
	if targets := e.Routes["retry"]; len(targets) != 1 || targets[0] != "gate.wait" {
		t.Errorf("retry = %v, want it still inside the subgraph", targets)
	}
	if targets := e.Routes["done"]; len(targets) != 1 || targets[0] != "ship" {
		t.Errorf("done = %v, want it to leave for the parent's ship", targets)
	}
}

// A label the subgraph wires itself stays wired. The parent's edge fills in
// what is left over, so an internal route is never overwritten by an
// inherited one that happens to share its name.
func TestInlineDoesNotOverwriteAWiredLabel(t *testing.T) {
	const sub = `
version: v1
name: gate
entry: check
nodes:
  check: { kind: function, fn: check, routes: [done] }
  tidy: { kind: function, fn: cleanup }
edges:
  check:
    done: tidy
`
	const parent = `
version: v1
name: parent
entry: gate
nodes:
  gate: { kind: subgraph, source: gate.yaml, routes: [done] }
  ship: { kind: tool, tool: publish }
edges:
  gate:
    done: ship
`
	// The subgraph never leaves, so the parent's ship is unreachable and
	// load says so rather than silently rewiring anything.
	_, err := Load([]byte(parent), mapResolver{"gate.yaml": sub})
	if err == nil {
		t.Fatal("a subgraph that never exits leaves the parent's next node unreachable")
	}
	if !strings.Contains(err.Error(), "unreachable") {
		t.Errorf("want the unreachable explanation, got: %v", err)
	}
}

// A subgraph that promises an exit the parent never wired is a mistake
// worth naming, rather than a branch that quietly stops.
func TestInlineExitWithoutAParentEdgeIsRejected(t *testing.T) {
	const sub = `
version: v1
name: gate
entry: scan
nodes:
  scan: { kind: function, fn: scan, routes: [ok, rejected] }
`
	const parent = `
version: v1
name: parent
entry: check
nodes:
  check: { kind: subgraph, source: gate.yaml, routes: [ok] }
  ship: { kind: tool, tool: publish }
edges:
  check:
    ok: ship
`
	_, err := Load([]byte(parent), mapResolver{"gate.yaml": sub})
	if err == nil {
		t.Fatal("an exit label the parent never wired should be rejected")
	}
	if !strings.Contains(err.Error(), "rejected") {
		t.Errorf("error should name the unwired label, got: %v", err)
	}
}

// joiningSub contains a wait-mode join over its own unbalanced fork. left
// reaches meet one super-step before right does, which is the shape a join
// exists for and must survive being pasted into a parent.
const joiningSub = `
version: v1
name: meeting
entry: split
state:
  notes: { type: array, reducer: append }
nodes:
  split: { kind: function, fn: split, routes: [go] }
  left: { kind: function, fn: l, routes: [met] }
  right: { kind: function, fn: r, routes: [slow] }
  slow: { kind: function, fn: s, routes: [met] }
  meet:
    kind: function
    fn: m
    args: { seen: notes }
    join: [left, slow]
    routes: [done]
edges:
  split:
    go: [left, right]
  left:
    met: meet
  right:
    slow: slow
  slow:
    met: meet
`

const parentOfJoiningSub = `
version: v1
name: parent
entry: work
state:
  transcript: { type: array, reducer: append }
nodes:
  work:
    kind: subgraph
    source: meeting.yaml
    outputs: { notes: transcript }
    routes: [done]
  after: { kind: function, fn: finish }
edges:
  work:
    done: after
`

// A join's wait list names nodes, so it is namespaced like every other
// node reference. Before this, a subgraph containing one could not be
// inlined at all: the ids became work.left and work.slow while the wait
// list still said left and slow, and the load failed with
//
//	node "work.meet" joins on "left", which is not a node
//
// which made joins and subgraphs mutually exclusive with nothing saying
// so (agentworker-m6b).
func TestInlineNamespacesAJoinsWaitList(t *testing.T) {
	g, err := Load([]byte(parentOfJoiningSub), mapResolver{"meeting.yaml": joiningSub})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	n, ok := g.Node("work.meet")
	if !ok {
		t.Fatal("the joining node did not survive inlining")
	}
	if n.Join == nil {
		t.Fatal("work.meet lost its join")
	}
	want := []string{"work.left", "work.slow"}
	if !sameStringSet(want, n.Join.Wait) {
		t.Errorf("work.meet joins on %v, want the namespaced predecessors %v", n.Join.Wait, want)
	}
}

// The wait list has to keep meaning what it meant, not merely load. The
// members of a wait-mode join are not co-active, which is the whole point
// of one, so this fork is deliberately unbalanced: work.left settles a
// super-step before work.slow does, and work.meet must run once, after
// both.
func TestInlineExecutesASubgraphsWaitJoin(t *testing.T) {
	g, err := Load([]byte(parentOfJoiningSub), mapResolver{"meeting.yaml": joiningSub})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	r := newRunner().
		on("work.split", scripted{res: Result{Route: "go"}}).
		on("work.left", scripted{res: Result{Route: "met", Writes: Writes{"transcript": "left"}}}).
		on("work.right", scripted{res: Result{Route: "slow"}}).
		on("work.slow", scripted{res: Result{Route: "met", Writes: Writes{"transcript": "slow"}}}).
		on("work.meet", scripted{res: Result{Route: "done"}})

	ex := &Executor{Graph: g, Runner: r, Checkpointer: NewMemoryCheckpointer()}
	final, err := ex.Run(context.Background(), "join-in-a-subgraph")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := r.count("work.meet"); got != 1 {
		t.Fatalf("work.meet ran %d times, want exactly 1", got)
	}
	seen, _ := final.State.Get("transcript")
	if items, _ := seen.([]any); len(items) != 2 {
		t.Errorf("work.meet ran before both branches had written: transcript holds %v", items)
	}
	if r.count("after") != 1 {
		t.Errorf("the node past the subgraph ran %d times, want 1", r.count("after"))
	}
}
