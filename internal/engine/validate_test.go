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
    output_schema: { type: object }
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
  join: { kind: function, fn: combine }
edges:
  split:
    go: [a, b]
  a:
    done: join
  b:
    done: join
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
