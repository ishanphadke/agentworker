package engine

import (
	"strings"
	"testing"
)

// mustParse reads a definition without validating it, so validation
// tests can exercise Validate on its own.
func mustParse(t *testing.T, def string) *Graph {
	t.Helper()
	g, err := parse([]byte(def))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	return g
}

const validDefinition = `
version: v1
name: briefing
entry: classify
state:
  query: string
  scores: { type: array, reducer: append }
  attempts: { type: integer, reducer: add }
nodes:
  classify:
    kind: model
    model: fast
    prompt: Route this.
    routes: [simple, hard]
    output_schema:
      type: object
      properties:
        score: { type: number }
        difficulty: { type: string, enum: [simple, hard] }
    outputs: { score: scores }
  simple_answer:
    kind: model
    model: fast
    prompt: Answer.
  research:
    kind: agent
    model: smart
    budget: { tokens: 50000 }
edges:
  classify:
    simple: simple_answer
    hard: research
`

func TestValidateAcceptsAGoodGraph(t *testing.T) {
	if err := Validate(mustParse(t, validDefinition)); err != nil {
		t.Fatalf("Validate rejected a valid graph: %v", err)
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		def     string
		wantErr string
	}{
		{
			"entry does not exist",
			"version: v1\nname: x\nentry: nowhere\nnodes:\n  n: { kind: function, fn: f }\n",
			`entry node "nowhere" does not exist`,
		},
		{
			"edge target does not exist",
			"version: v1\nname: x\nentry: n\nnodes:\n  n: { kind: function, fn: f, routes: [go] }\nedges:\n  n:\n    go: ghost\n",
			`leads to "ghost", which is not a node`,
		},
		{
			"declared route has no edge",
			"version: v1\nname: x\nentry: n\nnodes:\n  n: { kind: function, fn: f, routes: [go] }\n",
			`can emit route "go" but has no edges`,
		},
		{
			"edge for a route the node never emits",
			"version: v1\nname: x\nentry: n\nnodes:\n  n: { kind: function, fn: f, routes: [go] }\n  m: { kind: function, fn: g }\nedges:\n  n:\n    go: m\n    typo: m\n",
			`has an edge for route "typo", which it never emits`,
		},
		{
			"agent without a budget",
			"version: v1\nname: x\nentry: n\nnodes:\n  n: { kind: agent, model: smart, budget: { tokens: 0 } }\n",
			"has no token budget",
		},
		{
			"model with routes but no output schema",
			"version: v1\nname: x\nentry: n\nnodes:\n  n: { kind: model, model: fast, prompt: p, routes: [a] }\n  m: { kind: function, fn: f }\nedges:\n  n:\n    a: m\n",
			"declares routes but no output_schema",
		},
		{
			"model with an output schema but no outputs",
			"version: v1\nname: x\nentry: n\nstate:\n  c: string\nnodes:\n  n: { kind: model, model: fast, prompt: p, output_schema: { type: object, properties: { a: { type: string } } } }\n",
			"declares an output_schema but no outputs",
		},
		{
			"model with outputs but no output schema",
			"version: v1\nname: x\nentry: n\nstate:\n  c: string\nnodes:\n  n: { kind: model, model: fast, prompt: p, outputs: { a: c } }\n",
			"declares outputs but no output_schema",
		},
		{
			"model output names a channel the graph does not declare",
			"version: v1\nname: x\nentry: n\nnodes:\n  n: { kind: model, model: fast, prompt: p, output_schema: { type: object, properties: { a: { type: string } } }, outputs: { a: ghost } }\n",
			`writes output "a" to channel "ghost", which the graph does not declare`,
		},
		{
			"model output names a property the schema does not declare",
			"version: v1\nname: x\nentry: n\nstate:\n  c: string\nnodes:\n  n: { kind: model, model: fast, prompt: p, output_schema: { type: object, properties: { a: { type: string } } }, outputs: { b: c } }\n",
			`maps output "b", which its output_schema does not declare as a property`,
		},
		{
			"two model outputs share one channel",
			"version: v1\nname: x\nentry: n\nstate:\n  c: { type: array, reducer: append }\nnodes:\n  n: { kind: model, model: fast, prompt: p, output_schema: { type: object, properties: { a: { type: string }, b: { type: string } } }, outputs: { a: c, b: c } }\n",
			`maps outputs "a" and "b" to the same channel "c"`,
		},
		{
			"model input names a channel the graph does not declare",
			"version: v1\nname: x\nentry: n\nnodes:\n  n: { kind: model, model: fast, prompt: p, inputs: { a: ghost } }\n",
			`reads input "a" from channel "ghost", which the graph does not declare`,
		},
		{
			"append reducer on a non-array",
			"version: v1\nname: x\nentry: n\nstate:\n  c: { type: string, reducer: append }\nnodes:\n  n: { kind: function, fn: f }\n",
			"append reducer but is a string",
		},
		{
			"add reducer on a non-number",
			"version: v1\nname: x\nentry: n\nstate:\n  c: { type: string, reducer: add }\nnodes:\n  n: { kind: function, fn: f }\n",
			"add reducer but is a string",
		},
		{
			"function names no function",
			"version: v1\nname: x\nentry: n\nnodes:\n  n: { kind: function }\n",
			"names no function",
		},
		{
			"human has no prompt",
			"version: v1\nname: x\nentry: n\nnodes:\n  n: { kind: human }\n",
			"has no prompt to show the person",
		},
		{
			"subgraph names no source",
			"version: v1\nname: x\nentry: n\nnodes:\n  n: { kind: subgraph }\n",
			"names no source to inline",
		},
		{
			"edges declared for a node that does not exist",
			"version: v1\nname: x\nentry: n\nnodes:\n  n: { kind: function, fn: f }\nedges:\n  ghost:\n    go: n\n",
			`edges are declared for "ghost"`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := Validate(mustParse(t, tt.def))
			if err == nil {
				t.Fatalf("expected an error containing %q", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %q, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}

// The error route is always available, whether or not a node declares it,
// because any node can exhaust its retries.
func TestValidateAllowsUndeclaredErrorRoute(t *testing.T) {
	const def = `
version: v1
name: x
entry: work
nodes:
  work: { kind: tool, tool: web_fetch, retry: { per_entry: 3, max_entries: 3 } }
  cleanup: { kind: function, fn: notify }
edges:
  work:
    error: cleanup
`
	if err := Validate(mustParse(t, def)); err != nil {
		t.Fatalf("an undeclared error route should be allowed: %v", err)
	}
}

// Two agents in one fork have no consistent checkpoint, so v1 rejects the
// graph at load instead of failing confusingly at runtime.
func TestValidateRejectsParallelAgents(t *testing.T) {
	const def = `
version: v1
name: x
entry: start
nodes:
  start: { kind: function, fn: noop, routes: [go] }
  a: { kind: agent, model: smart, budget: { tokens: 100 } }
  b: { kind: agent, model: smart, budget: { tokens: 100 } }
edges:
  start:
    go: [a, b]
`
	err := Validate(mustParse(t, def))
	if err == nil {
		t.Fatal("parallel agent nodes should be rejected in v1")
	}
	if !strings.Contains(err.Error(), "one super-step") {
		t.Errorf("error should explain the super-step problem, got: %v", err)
	}
	for _, want := range []string{"a", "b"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error should name agent %q, got: %v", want, err)
		}
	}
}

// One agent forked alongside non-agent nodes is fine. The restriction is
// specifically about two agents checkpointing into one thread.
func TestValidateAllowsOneAgentInAFork(t *testing.T) {
	const def = `
version: v1
name: x
entry: start
nodes:
  start: { kind: function, fn: noop, routes: [go] }
  a: { kind: agent, model: smart, budget: { tokens: 100 } }
  b: { kind: model, model: fast, prompt: p }
  c: { kind: function, fn: score }
edges:
  start:
    go: [a, b, c]
`
	if err := Validate(mustParse(t, def)); err != nil {
		t.Fatalf("one agent in a fork should be allowed: %v", err)
	}
}

// A human node parks the whole super-step, so anything forked beside it
// never runs and is never heard from again.
func TestValidateRejectsAHumanForkedBesideOtherWork(t *testing.T) {
	const def = `
version: v1
name: x
entry: start
nodes:
  start: { kind: function, fn: noop, routes: [go] }
  reviewer: { kind: human, prompt: Sign this off, routes: [ok] }
  worker: { kind: function, fn: prepare, routes: [done] }
  end: { kind: function, fn: finish }
edges:
  start:
    go: [reviewer, worker]
  reviewer:
    ok: end
  worker:
    done: end
`
	err := Validate(mustParse(t, def))
	if err == nil {
		t.Fatal("a human forked beside other work should be rejected: the other work never runs")
	}
	for _, want := range []string{"reviewer", "worker", "parks"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error should mention %q, got: %v", want, err)
		}
	}
}

// Two humans in one fork strand each other for the same reason, since the
// run parks on the first and the second is never asked.
func TestValidateRejectsTwoHumansInAFork(t *testing.T) {
	const def = `
version: v1
name: x
entry: start
nodes:
  start: { kind: function, fn: noop, routes: [go] }
  legal: { kind: human, prompt: Legal sign-off, routes: [ok] }
  finance: { kind: human, prompt: Finance sign-off, routes: [ok] }
  end: { kind: function, fn: finish }
edges:
  start:
    go: [legal, finance]
  legal:
    ok: end
  finance:
    ok: end
`
	err := Validate(mustParse(t, def))
	if err == nil {
		t.Fatal("two humans in one fork should be rejected")
	}
	if !strings.Contains(err.Error(), "finance") {
		t.Errorf("error should name the human left waiting, got: %v", err)
	}
}

// A human reached on its own is the ordinary approval shape and stays legal.
func TestValidateAllowsAHumanOnItsOwn(t *testing.T) {
	const def = `
version: v1
name: x
entry: start
nodes:
  start: { kind: function, fn: noop, routes: [go] }
  reviewer: { kind: human, prompt: Sign this off, routes: [ok] }
  end: { kind: function, fn: finish }
edges:
  start:
    go: reviewer
  reviewer:
    ok: end
`
	if err := Validate(mustParse(t, def)); err != nil {
		t.Fatalf("a human node reached on its own should be allowed: %v", err)
	}
}

// Voting fans out several model nodes, which must stay legal.
func TestValidateAllowsModelFanOut(t *testing.T) {
	const def = `
version: v1
name: vote
entry: start
state:
  scores: { type: array, reducer: append }
nodes:
  start: { kind: function, fn: noop, routes: [go] }
  a: { kind: model, model: fast, prompt: p }
  b: { kind: model, model: fast, prompt: p }
  c: { kind: model, model: fast, prompt: p }
edges:
  start:
    go: [a, b, c]
`
	if err := Validate(mustParse(t, def)); err != nil {
		t.Fatalf("model fan-out is the voting pattern and must be allowed: %v", err)
	}
}

// A hand-built graph can pair the wrong config with a kind, which Load
// cannot produce but a caller can.
func TestValidateRejectsMismatchedConfig(t *testing.T) {
	g := &Graph{
		Name: "x", Entry: "n",
		Nodes: []Node{{
			ID: "n", Kind: KindFunction,
			Retry: RetryPolicy{PerEntry: 1, MaxEntries: 1},
			Agent: &AgentNode{Model: "smart", Budget: Budget{Tokens: 10}},
		}},
	}
	err := Validate(g)
	if err == nil {
		t.Fatal("a function node carrying agent config should be rejected")
	}
	if !strings.Contains(err.Error(), "carries agent config") {
		t.Errorf("error should name the mismatch, got: %v", err)
	}
	if !strings.Contains(err.Error(), "carries no function config") {
		t.Errorf("error should note the missing config, got: %v", err)
	}
}

func TestValidateRejectsDuplicateNodeIDs(t *testing.T) {
	g := &Graph{
		Name: "x", Entry: "n",
		Nodes: []Node{
			{ID: "n", Kind: KindFunction, Retry: RetryPolicy{PerEntry: 1, MaxEntries: 1}, Function: &FunctionNode{Fn: "f"}},
			{ID: "n", Kind: KindFunction, Retry: RetryPolicy{PerEntry: 1, MaxEntries: 1}, Function: &FunctionNode{Fn: "g"}},
		},
	}
	err := Validate(g)
	if err == nil || !strings.Contains(err.Error(), "declared more than once") {
		t.Fatalf("duplicate ids should be rejected, got: %v", err)
	}
}

// A user fixing a definition should see every problem at once.
func TestValidateReportsEveryProblem(t *testing.T) {
	const def = `
version: v1
name: x
entry: nowhere
state:
  c: { type: string, reducer: append }
nodes:
  n: { kind: agent, model: smart, budget: { tokens: 0 } }
`
	err := Validate(mustParse(t, def))
	if err == nil {
		t.Fatal("expected errors")
	}
	msg := err.Error()
	for _, want := range []string{"nowhere", "append reducer", "token budget"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error should mention %q, got:\n%s", want, msg)
		}
	}
}

// A node nothing routes to can never run. Treating that as legal is what
// let a dropped edge go unnoticed: the nodes past it went quiet instead of
// failing, and every other check still passed.
func TestValidateRejectsUnreachableNodes(t *testing.T) {
	const def = `
version: v1
name: x
entry: start
nodes:
  start: { kind: function, fn: begin, routes: [done] }
  middle: { kind: function, fn: work }
  orphan: { kind: function, fn: never_runs }
edges:
  start:
    done: middle
`
	err := Validate(mustParse(t, def))
	if err == nil {
		t.Fatal("a node nothing routes to should be rejected")
	}
	if !strings.Contains(err.Error(), `node "orphan" is unreachable`) {
		t.Errorf("error should name the orphan, got: %v", err)
	}
	if strings.Contains(err.Error(), `node "middle"`) {
		t.Errorf("middle is reachable and should not be reported: %v", err)
	}
}

// A node reached only when something fails is still reached.
func TestValidateCountsTheErrorRouteAsReaching(t *testing.T) {
	const def = `
version: v1
name: x
entry: work
nodes:
  work: { kind: tool, tool: web_fetch }
  cleanup: { kind: function, fn: notify }
edges:
  work:
    error: cleanup
`
	if err := Validate(mustParse(t, def)); err != nil {
		t.Fatalf("a node on the error route is reachable: %v", err)
	}
}

// Reachability follows cycles, so a loop's body is not reported as orphaned
// just because the only way in is from further along.
func TestValidateFollowsCyclesWhenCheckingReachability(t *testing.T) {
	const def = `
version: v1
name: x
entry: check
state:
  tries: { type: integer, reducer: add }
nodes:
  check: { kind: function, fn: check, routes: [ok, again] }
  retry: { kind: function, fn: bump, routes: [back] }
  done: { kind: function, fn: finish }
edges:
  check:
    ok: done
    again: retry
  retry:
    back: check
`
	if err := Validate(mustParse(t, def)); err != nil {
		t.Fatalf("a cycle should not make its own nodes unreachable: %v", err)
	}
}

// Every node behind a fan-out is reachable, including through a join.
func TestValidateReachabilityThroughForksAndJoins(t *testing.T) {
	const def = `
version: v1
name: x
entry: split
state:
  results: { type: array, reducer: append }
nodes:
  split: { kind: function, fn: split, routes: [go] }
  a: { kind: function, fn: score, routes: [done] }
  b: { kind: function, fn: score, routes: [done] }
  combine: { kind: function, fn: combine, join: [a, b] }
edges:
  split:
    go: [a, b]
  a:
    done: combine
  b:
    done: combine
`
	if err := Validate(mustParse(t, def)); err != nil {
		t.Fatalf("fork and join should both be reachable: %v", err)
	}
}

// A bogus entry is reported on its own. Continuing from one would call
// every node in the graph unreachable and bury the real problem.
func TestValidateDoesNotPileUnreachabilityOnABadEntry(t *testing.T) {
	const def = `
version: v1
name: x
entry: nowhere
nodes:
  a: { kind: function, fn: f, routes: [done] }
  b: { kind: function, fn: g }
edges:
  a:
    done: b
`
	err := Validate(mustParse(t, def))
	if err == nil {
		t.Fatal("expected the bad entry to be reported")
	}
	if !strings.Contains(err.Error(), "entry node") {
		t.Errorf("want the entry error, got: %v", err)
	}
	if strings.Contains(err.Error(), "unreachable") {
		t.Errorf("a bad entry should not also report every node unreachable: %v", err)
	}
}

// A node three fork branches converge on has to say whether it waits.
// Leaving it unsaid is exactly what let a fork run its join early: the
// graph loads, the run finishes, and only a node that ran twice gives it
// away.
func TestValidateRequiresJoinOnAConvergencePoint(t *testing.T) {
	const def = `
version: v1
name: x
entry: split
nodes:
  split: { kind: function, fn: split, routes: [go] }
  a: { kind: function, fn: f, routes: [done] }
  b: { kind: function, fn: f, routes: [done] }
  c: { kind: function, fn: f, routes: [done] }
  collate: { kind: function, fn: collate }
edges:
  split:
    go: [a, b, c]
  a:
    done: collate
  b:
    done: collate
  c:
    done: collate
`
	err := Validate(mustParse(t, def))
	if err == nil {
		t.Fatal("a node three fork branches converge on must declare join")
	}
	if !strings.Contains(err.Error(), `"collate"`) || !strings.Contains(err.Error(), "must declare join") {
		t.Errorf("error should name collate and explain why, got: %v", err)
	}
}

// A wait-mode join has to name every direct predecessor, not a subset.
// Naming fewer is exactly the shape of the original bug: the node fires
// once the ones it named have arrived, whether or not the rest have.
func TestValidateRejectsAWaitJoinMissingAPredecessor(t *testing.T) {
	const def = `
version: v1
name: x
entry: split
nodes:
  split: { kind: function, fn: split, routes: [go] }
  a: { kind: function, fn: f, routes: [done] }
  b: { kind: function, fn: f, routes: [done] }
  c: { kind: function, fn: f, routes: [done] }
  collate: { kind: function, fn: collate, join: [a, b] }
edges:
  split:
    go: [a, b, c]
  a:
    done: collate
  b:
    done: collate
  c:
    done: collate
`
	err := Validate(mustParse(t, def))
	if err == nil {
		t.Fatal("a join naming only 2 of 3 real predecessors should be rejected")
	}
	if !strings.Contains(err.Error(), "want exactly its direct predecessors") {
		t.Errorf("error should explain the mismatch, got: %v", err)
	}
}

// A wait-mode join naming a predecessor that has no route here at all is
// as much a mistake as leaving one out.
func TestValidateRejectsAWaitJoinNamingAPhantomPredecessor(t *testing.T) {
	const def = `
version: v1
name: x
entry: split
nodes:
  split: { kind: function, fn: split, routes: [go] }
  a: { kind: function, fn: f, routes: [done] }
  b: { kind: function, fn: f, routes: [done] }
  stray: { kind: function, fn: f }
  collate: { kind: function, fn: collate, join: [a, b, stray] }
edges:
  split:
    go: [a, b]
  a:
    done: collate
  b:
    done: collate
`
	err := Validate(mustParse(t, def))
	if err == nil {
		t.Fatal("a join naming a node with no route here should be rejected")
	}
	if !strings.Contains(err.Error(), "want exactly its direct predecessors") {
		t.Errorf("error should explain the mismatch, got: %v", err)
	}
}

// An exact match against every real predecessor is accepted, and the join
// clears the fork from validation's list of things left unresolved.
func TestValidateAllowsAWaitJoinNamingExactlyItsPredecessors(t *testing.T) {
	const def = `
version: v1
name: x
entry: split
nodes:
  split: { kind: function, fn: split, routes: [go] }
  a: { kind: function, fn: f, routes: [done] }
  b: { kind: function, fn: f, routes: [done] }
  c: { kind: function, fn: f, routes: [done] }
  collate: { kind: function, fn: collate, join: [a, b, c] }
edges:
  split:
    go: [a, b, c]
  a:
    done: collate
  b:
    done: collate
  c:
    done: collate
`
	if err := Validate(mustParse(t, def)); err != nil {
		t.Fatalf("an exact-match wait join should be accepted: %v", err)
	}
}

// A node downstream of an already-declared join does not need its own
// declaration. Once a fork's branches converge, everything past that
// point is a single thread again.
func TestValidateDoesNotRequireJoinDownstreamOfOne(t *testing.T) {
	const def = `
version: v1
name: x
entry: split
nodes:
  split: { kind: function, fn: split, routes: [go] }
  a: { kind: function, fn: f, routes: [done] }
  b: { kind: function, fn: f, routes: [done] }
  collate: { kind: function, fn: collate, join: [a, b], routes: [collated] }
  next: { kind: function, fn: next }
edges:
  split:
    go: [a, b]
  a:
    done: collate
  b:
    done: collate
  collate:
    collated: next
`
	if err := Validate(mustParse(t, def)); err != nil {
		t.Fatalf("a node with one predecessor, itself a join, should not need its own: %v", err)
	}
}

// An any-mode join needs no predecessor list, and is accepted wherever a
// wait-mode join would be required.
func TestValidateAllowsAnAnyJoin(t *testing.T) {
	const def = `
version: v1
name: x
entry: split
nodes:
  split: { kind: function, fn: split, routes: [go] }
  a: { kind: function, fn: f, routes: [done] }
  b: { kind: function, fn: f, routes: [done] }
  collate: { kind: function, fn: collate, join: any }
edges:
  split:
    go: [a, b]
  a:
    done: collate
  b:
    done: collate
`
	if err := Validate(mustParse(t, def)); err != nil {
		t.Fatalf("an any join should be accepted: %v", err)
	}
}

// join does not support sitting inside a cycle in v1. Resetting its
// arrivals for a second pass through the loop is left open.
func TestValidateRejectsAJoinInACycle(t *testing.T) {
	const def = `
version: v1
name: x
entry: split
nodes:
  split: { kind: function, fn: split, routes: [go] }
  a: { kind: function, fn: f, routes: [done] }
  b: { kind: function, fn: f, routes: [done] }
  collate: { kind: function, fn: collate, join: [a, b], routes: [retry, done] }
edges:
  split:
    go: [a, b]
  a:
    done: collate
  b:
    done: collate
  collate:
    retry: split
`
	err := Validate(mustParse(t, def))
	if err == nil {
		t.Fatal("a join that sits in a cycle should be rejected")
	}
	if !strings.Contains(err.Error(), "sits in a cycle") {
		t.Errorf("error should explain the cycle, got: %v", err)
	}
}

// A join that is also an error target is out of scope for v1.
func TestValidateRejectsAJoinThatIsAnErrorTarget(t *testing.T) {
	const def = `
version: v1
name: x
entry: split
nodes:
  split: { kind: function, fn: split, routes: [go] }
  a: { kind: function, fn: f, routes: [done] }
  b: { kind: function, fn: f, routes: [done] }
  collate: { kind: function, fn: collate, join: [a, b] }
edges:
  split:
    go: [a, b]
    error: collate
  a:
    done: collate
  b:
    done: collate
`
	err := Validate(mustParse(t, def))
	if err == nil {
		t.Fatal("a join that is also an error target should be rejected")
	}
	if !strings.Contains(err.Error(), "error route") {
		t.Errorf("error should mention the error route, got: %v", err)
	}
}

// join is not supported on a subgraph node, since the node vanishes at
// inlining and there is nowhere for the declaration to land.
func TestLoadRejectsJoinOnASubgraphNode(t *testing.T) {
	const def = `
version: v1
name: x
entry: check
nodes:
  check: { kind: subgraph, source: sub.yaml, join: any }
`
	_, err := parse([]byte(def))
	if err == nil {
		t.Fatal("join on a subgraph node should be rejected")
	}
	if !strings.Contains(err.Error(), "subgraph node") {
		t.Errorf("error should explain why, got: %v", err)
	}
}

// A model node that only chooses a branch stores nothing on purpose. The
// route property is independent of writes, so requiring a mapping here
// would force an author to declare a channel they do not want in order to
// express a decision they do. An omitted outputs is still the mistake the
// rule exists to catch, and the two are told apart by an absent mapping
// parsing to a nil map where an empty one does not.
func TestValidateAcceptsAModelNodeThatOnlyRoutes(t *testing.T) {
	const def = `
version: v1
name: routing_only
entry: triage
state:
  ticket: string
nodes:
  triage:
    kind: model
    model: fast
    prompt: Which queue?
    inputs: { ticket: ticket }
    output_schema:
      type: object
      properties:
        queue: { type: string, enum: [billing, technical] }
      required: [queue]
    outputs: {}
    routes: [billing, technical]
  billing:   { kind: function, fn: noop }
  technical: { kind: function, fn: noop }
edges:
  triage:
    billing: billing
    technical: technical
`
	if _, err := Load([]byte(def), nil); err != nil {
		t.Fatalf("a model node that only routes was rejected: %v", err)
	}
}

// The rule validateModelRoutes restates from models.routeProperty, pinned
// case by case so a change on either side of the package boundary has to be
// deliberate. The mismatch case is the one the corpus shipped for a while:
// house-style.yaml's grade node declared routes its schema never offered,
// so the graph loaded, validated, and then failed on its first entry with
// the model call already paid for.
func TestValidateChecksRoutesAgainstTheSchemaEnum(t *testing.T) {
	// def puts a schema and a route list on a model node with two ways out,
	// which is the shape the rule applies to.
	def := func(schema, routes string) string {
		return "version: v1\nname: x\nentry: n\nnodes:\n" +
			"  n: { kind: model, model: fast, prompt: p, output_schema: " + schema + ", outputs: {}, routes: " + routes + " }\n" +
			"  a: { kind: function, fn: f }\n  b: { kind: function, fn: f }\n" +
			"edges:\n  n:\n    a: a\n    b: b\n"
	}

	tests := []struct {
		name    string
		schema  string
		routes  string
		wantErr string
	}{
		{
			"no property offers the labels",
			"{ type: object, properties: { note: { type: string } } }",
			"[a, b]",
			`node "n" declares routes [a b] but its output_schema has no property whose enum matches them`,
		},
		{
			"an enum offering more than the node routes on",
			"{ type: object, properties: { pick: { type: string, enum: [a, b, c] } } }",
			"[a, b]",
			"has no property whose enum matches them",
		},
		{
			"an enum offering fewer than the node routes on",
			"{ type: object, properties: { pick: { type: string, enum: [a] } } }",
			"[a, b]",
			"has no property whose enum matches them",
		},
		{
			"an enum of something other than strings",
			"{ type: object, properties: { pick: { enum: [1, 2] } } }",
			"[a, b]",
			"has no property whose enum matches them",
		},
		{
			"two properties both offering the labels",
			"{ type: object, properties: { pick: { type: string, enum: [a, b] }, choice: { type: string, enum: [b, a] } } }",
			"[a, b]",
			`properties [choice pick] all declare an enum matching them`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := Validate(mustParse(t, def(tc.schema, tc.routes)))
			if err == nil {
				t.Fatalf("Validate accepted a definition it must reject: %s", tc.name)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error = %q\nwant it to contain %q", err, tc.wantErr)
			}
		})
	}

	t.Run("a matching enum is accepted", func(t *testing.T) {
		good := def("{ type: object, properties: { pick: { type: string, enum: [b, a] } } }", "[a, b]")
		if err := Validate(mustParse(t, good)); err != nil {
			t.Fatalf("Validate rejected a node whose enum offers exactly its routes: %v", err)
		}
	})
}

// Order is not part of the match, and the property carrying the label need
// not be named anything in particular nor be mapped to a channel. The
// samples use "risk_level" and "severity", never "route".
func TestValidateFindsTheRoutePropertyByItsEnumAlone(t *testing.T) {
	const def = `
version: v1
name: x
entry: assess
state:
  risks: { type: array, reducer: append }
nodes:
  assess:
    kind: model
    model: smart
    prompt: p
    output_schema:
      type: object
      properties:
        risk_level: { type: string, enum: [high, low, medium] }
        risks: { type: array, items: { type: string } }
    outputs: { risks: risks }
    routes: [low, medium, high]
  a: { kind: function, fn: f }
  b: { kind: function, fn: f }
  c: { kind: function, fn: f }
edges:
  assess:
    low: a
    medium: b
    high: c
`
	if err := Validate(mustParse(t, def)); err != nil {
		t.Fatalf("Validate rejected a node whose route property is found by its enum: %v", err)
	}
}

// A node with one way out may leave its label unstated, and a node with
// none emits nothing at all, so neither needs a property to pick from.
// Demanding one would reject most of the corpus.
func TestValidateDoesNotDemandAnEnumBelowTwoRoutes(t *testing.T) {
	const def = `
version: v1
name: x
entry: draft
state:
  text: string
nodes:
  draft:
    kind: model
    model: fast
    prompt: p
    output_schema: { type: object, properties: { text: { type: string } } }
    outputs: { text: text }
    routes: [drafted]
  send:
    kind: model
    model: fast
    prompt: p
    output_schema: { type: object, properties: { text: { type: string } } }
    outputs: { text: text }
edges:
  draft:
    drafted: send
`
	if err := Validate(mustParse(t, def)); err != nil {
		t.Fatalf("Validate rejected a node that needs no route property: %v", err)
	}
}

// Routes with no schema is already reported under its own message, and
// saying it a second time in different words would make one mistake look
// like two.
func TestValidateReportsAMissingSchemaOnlyOnce(t *testing.T) {
	const def = `
version: v1
name: x
entry: n
nodes:
  n: { kind: model, model: fast, prompt: p, routes: [a, b] }
  a: { kind: function, fn: f }
  b: { kind: function, fn: f }
edges:
  n:
    a: a
    b: b
`
	err := Validate(mustParse(t, def))
	if err == nil {
		t.Fatal("a model node with routes and no output_schema should be rejected")
	}
	if got := strings.Count(err.Error(), "output_schema"); got != 1 {
		t.Errorf("output_schema is named %d times, want once:\n%s", got, err)
	}
}
