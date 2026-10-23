package engine

import (
	"reflect"
	"testing"
)

// fingerprintGraph has one node of every runtime kind, so an edit to any
// kind-struct has something to land on, and every ignored field set to
// something, so ignoring it is shown rather than assumed.
const fingerprintGraph = `
version: v1
name: briefing
description: Classify, then answer or research, then have a person review it.
entry: classify
state:
  query: string
  scores: { type: array, reducer: append }
  answer: string
nodes:
  classify:
    kind: model
    model: fast
    prompt: Route this.
    inputs: { q: query }
    routes: [simple, hard]
    output_schema: { type: object, properties: { score: { type: number }, difficulty: { type: string, enum: [simple, hard] } } }
    outputs: { score: scores }
  simple_answer:
    kind: function
    fn: answer
    args: { q: query }
    routes: [done]
    retry: { per_entry: 2, max_entries: 2 }
  research:
    kind: agent
    model: smart
    tools: [search]
    budget: { tokens: 50000 }
    routes: [done]
  format:
    kind: tool
    tool: uppercase
    args: { text: answer }
    routes: [done]
    join: any
  review:
    kind: human
    prompt: Ship it?
    routes: [ok]
    expires: 30d
  publish:
    kind: function
    fn: publish
edges:
  classify:
    simple: simple_answer
    hard: research
  simple_answer:
    done: format
  research:
    done: format
  format:
    done: review
  review:
    ok: publish
`

// Fingerprint hashes an explicit subset of the graph (see graphIdentity),
// which is what keeps an engine upgrade from stranding every parked run.
// The cost is that a field added to Graph, Node, Edge or a kind-struct has
// to be placed: in the projection, because it changes what a node does or
// how control flows, or in the ignore list below, because changing it must
// not strand a park. A field in neither fails here, so the decision cannot
// be skipped by accident, and one in both fails too.
func TestFingerprintPlacesEveryField(t *testing.T) {
	// The reasons are the ones recorded on agentworker-84p.
	ignored := map[string][]string{
		"Graph": {
			// The file format's version, not the definition's content.
			"Version",
			// Recorded on the checkpoint as GraphName, unhashed, so a
			// rename does not strand a park while the inbox can still say
			// which agent a thread belongs to.
			"Name",
			// Presentation.
			"Description",
			// The fingerprint answers "is this still the question the
			// person was asked", which is the node, not the state shape.
			// A changed reducer is real, but it is not what an approval
			// was about, and hashing it would strand parks on a channel
			// rename.
			"Channels",
			// What happens to checkpoints after the run, not what the
			// run does.
			"Retention",
		},
		"Node": {
			// Tuning: how often a node may run, not what it does.
			"Retry",
			// Scheduling bookkeeping about arrivals, not what the node
			// does.
			"Join",
		},
		"AgentNode": {
			// Tuning: what the loop may spend, not what it does.
			"Budget",
			// Tuning too: how many corrections in a row the loop
			// offers, not what the node does.
			"MaxConsecutiveErrors",
		},
		"HumanNode": {
			// Lengthening a review window must not invalidate the review
			// waiting in it.
			"Expiry",
		},
	}
	pairs := []struct {
		src, projection any
	}{
		{Graph{}, graphIdentity{}},
		{Node{}, nodeIdentity{}},
		{FunctionNode{}, functionIdentity{}},
		{ToolNode{}, toolIdentity{}},
		{ModelNode{}, modelIdentity{}},
		{AgentNode{}, agentIdentity{}},
		{HumanNode{}, humanIdentity{}},
		{SubgraphNode{}, subgraphIdentity{}},
		{Edge{}, edgeIdentity{}},
	}
	for _, p := range pairs {
		src := reflect.TypeOf(p.src)
		proj := reflect.TypeOf(p.projection)

		hashed := map[string]bool{}
		for i := 0; i < proj.NumField(); i++ {
			hashed[proj.Field(i).Name] = true
		}
		skipped := map[string]bool{}
		for _, name := range ignored[src.Name()] {
			skipped[name] = true
		}

		for i := 0; i < src.NumField(); i++ {
			name := src.Field(i).Name
			switch {
			case hashed[name] && skipped[name]:
				t.Errorf("%s.%s is both hashed by Fingerprint and listed as ignored", src.Name(), name)
			case !hashed[name] && !skipped[name]:
				t.Errorf("%s.%s is neither hashed by Fingerprint nor listed as ignored: decide whether changing it should strand a parked run, then add it to %s or to this test's ignore list",
					src.Name(), name, proj.Name())
			}
		}

		// A projection field or ignore entry naming no field of the
		// struct is a typo, or a field since removed, and either leaves
		// the lists out of step with what they describe.
		for name := range hashed {
			if _, ok := src.FieldByName(name); !ok {
				t.Errorf("%s.%s is hashed by Fingerprint but %s has no such field", proj.Name(), name, src.Name())
			}
		}
		for name := range skipped {
			if _, ok := src.FieldByName(name); !ok {
				t.Errorf("%s.%s is listed as ignored but %s has no such field", src.Name(), name, src.Name())
			}
		}
	}
}

// The same definition fingerprints the same way every time it is loaded,
// and the hash is over what the graph means rather than the bytes it was
// written in: a comment and a different key order inside a node change
// nothing.
func TestFingerprintIsStableAcrossLoads(t *testing.T) {
	want := mustGraph(t, fingerprintGraph).Fingerprint()
	if len(want) != 64 {
		t.Fatalf("Fingerprint() = %q, want 64 hex characters of sha256", want)
	}
	if got := mustGraph(t, fingerprintGraph).Fingerprint(); got != want {
		t.Errorf("loading the same definition twice gave %s and then %s", want, got)
	}

	const reformatted = `
version: v1
# The same briefing, written differently.
name: briefing
description: Classify, then answer or research, then have a person review it.
entry: classify
state:
  query: string
  scores: { type: array, reducer: append }
  answer: string
nodes:
  classify:
    prompt: Route this.
    model: fast
    kind: model
    outputs: { score: scores }
    output_schema: { properties: { difficulty: { enum: [simple, hard], type: string }, score: { type: number } }, type: object }
    routes: [simple, hard]
    inputs: { q: query }
  simple_answer: { kind: function, fn: answer, args: { q: query }, routes: [done], retry: { per_entry: 2, max_entries: 2 } }
  research: { kind: agent, model: smart, tools: [search], budget: { tokens: 50000 }, routes: [done] }
  format: { kind: tool, tool: uppercase, args: { text: answer }, routes: [done], join: any }
  review: { kind: human, prompt: Ship it?, routes: [ok], expires: 30d }
  publish: { kind: function, fn: publish }
edges:
  classify: { simple: simple_answer, hard: research }
  simple_answer: { done: format }
  research: { done: format }
  format: { done: review }
  review: { ok: publish }
`
	if got := mustGraph(t, reformatted).Fingerprint(); got != want {
		t.Errorf("the reformatted definition fingerprints as %s, want %s: the hash is over the bytes rather than the graph", got, want)
	}
}

// Every field in the hashed subset changes the fingerprint when it
// changes, and so does the set of nodes itself. The tool swap is the
// agentworker-u72 scenario: a parked approval must not carry over to a
// node whose tool was edited while the person decided.
func TestFingerprintChangesWhenTheDefinitionChanges(t *testing.T) {
	base := mustGraph(t, fingerprintGraph).Fingerprint()

	edits := []struct {
		name string
		edit func(g *Graph)
	}{
		{"entry", func(g *Graph) { g.Entry = "research" }},
		{"node kind", func(g *Graph) {
			n, _ := g.Node("publish")
			n.Kind = KindTool
			n.Tool, n.Function = &ToolNode{Tool: "publish"}, nil
		}},
		{"node routes", func(g *Graph) { n, _ := g.Node("review"); n.Routes = append(n.Routes, "rework") }},
		{"function fn", func(g *Graph) { n, _ := g.Node("simple_answer"); n.Function.Fn = "shell" }},
		{"function args", func(g *Graph) { n, _ := g.Node("simple_answer"); n.Function.Args["q"] = "answer" }},
		{"tool", func(g *Graph) { n, _ := g.Node("format"); n.Tool.Tool = "shell" }},
		{"tool args", func(g *Graph) { n, _ := g.Node("format"); n.Tool.Args["text"] = "query" }},
		{"model model", func(g *Graph) { n, _ := g.Node("classify"); n.Model.Model = "smart" }},
		{"model prompt", func(g *Graph) { n, _ := g.Node("classify"); n.Model.Prompt = "Route this carefully." }},
		{"model inputs", func(g *Graph) { n, _ := g.Node("classify"); n.Model.Inputs["q"] = "answer" }},
		{"model output schema", func(g *Graph) { n, _ := g.Node("classify"); n.Model.OutputSchema["required"] = []any{"score"} }},
		{"model outputs", func(g *Graph) { n, _ := g.Node("classify"); n.Model.Outputs["score"] = "answer" }},
		{"agent model", func(g *Graph) { n, _ := g.Node("research"); n.Agent.Model = "fast" }},
		{"agent tools", func(g *Graph) { n, _ := g.Node("research"); n.Agent.Tools = append(n.Agent.Tools, "shell") }},
		{"human prompt", func(g *Graph) { n, _ := g.Node("review"); n.Human.Prompt = "Delete it?" }},
		{"edge target", func(g *Graph) { e, _ := g.Edge("review"); e.Routes["ok"] = []string{"format"} }},
		{"edge label", func(g *Graph) { e, _ := g.Edge("review"); e.Routes["no"] = []string{"publish"} }},
		{"node added", func(g *Graph) {
			g.Nodes = append(g.Nodes, Node{ID: "extra", Kind: KindFunction, Function: &FunctionNode{Fn: "noop"}})
		}},
		{"node removed", func(g *Graph) { g.Nodes = g.Nodes[:len(g.Nodes)-1] }},
	}
	for _, tc := range edits {
		t.Run(tc.name, func(t *testing.T) {
			g := mustGraph(t, fingerprintGraph)
			tc.edit(g)
			if got := g.Fingerprint(); got == base {
				t.Errorf("editing the %s left the fingerprint at %s: a parked approval would carry over to the changed definition", tc.name, base)
			}
		})
	}
}

// Inlining removes subgraph nodes before the executor sees a graph, but a
// graph built in code can still hold one, and what it names is what it
// does.
func TestFingerprintCoversSubgraphNodes(t *testing.T) {
	withSub := func(source string) *Graph {
		g := mustGraph(t, fingerprintGraph)
		g.Nodes = append(g.Nodes, Node{ID: "sub", Kind: KindSubgraph, Subgraph: &SubgraphNode{Source: source, Inputs: map[string]string{"q": "query"}}})
		return g
	}
	if withSub("a.yaml").Fingerprint() == withSub("b.yaml").Fingerprint() {
		t.Error("two subgraph nodes naming different sources share a fingerprint")
	}
}

// The ignore list is load-bearing in the other direction: each of these is
// an edit a person makes to a definition while a run is parked, and none
// changes what the parked node does, so none may strand the park.
func TestFingerprintIgnoresBookkeeping(t *testing.T) {
	base := mustGraph(t, fingerprintGraph).Fingerprint()

	edits := []struct {
		name string
		edit func(g *Graph)
	}{
		{"version", func(g *Graph) { g.Version = "v2" }},
		{"name", func(g *Graph) { g.Name = "briefing-renamed" }},
		{"description", func(g *Graph) { g.Description = "Reworded." }},
		{"channel reducer", func(g *Graph) { c, _ := g.Channel("scores"); c.Reducer = ReducerReplace }},
		{"channel added", func(g *Graph) { g.Channels = append(g.Channels, Channel{Name: "notes", Type: TypeString}) }},
		{"retention", func(g *Graph) { g.Retention = Retention{OnSuccess: RetainKeepAll, OnFailure: RetainKeepAll} }},
		{"node retry", func(g *Graph) { n, _ := g.Node("simple_answer"); n.Retry = RetryPolicy{PerEntry: 5, MaxEntries: 5} }},
		{"node join", func(g *Graph) { n, _ := g.Node("format"); n.Join = &Join{Wait: []string{"simple_answer", "research"}} }},
		{"agent budget", func(g *Graph) { n, _ := g.Node("research"); n.Agent.Budget.Tokens = 1 }},
		{"human expiry", func(g *Graph) { n, _ := g.Node("review"); n.Human.Expiry = Expiry{Never: true} }},
	}
	for _, tc := range edits {
		t.Run(tc.name, func(t *testing.T) {
			g := mustGraph(t, fingerprintGraph)
			tc.edit(g)
			if got := g.Fingerprint(); got != base {
				t.Errorf("editing the %s changed the fingerprint from %s to %s: every run parked under the old definition would be stranded", tc.name, base, got)
			}
		})
	}
}

// An agent node's prompt is what its loop starts from, and a loop parked
// mid-task replays it out of its own payload. Editing it while a run is
// parked changes what the node does, so it has to move the fingerprint:
// otherwise the approval a person gave against the old task is spent on a
// new one. This is the agentworker-u72 scenario for the kind that has a
// task rather than a tool.
func TestFingerprintCoversAnAgentPrompt(t *testing.T) {
	base := mustGraph(t, fingerprintGraph).Fingerprint()

	g := mustGraph(t, fingerprintGraph)
	n, _ := g.Node("research")
	n.Agent.Prompt = "Find something else entirely."

	if got := g.Fingerprint(); got == base {
		t.Errorf("editing an agent node's prompt left the fingerprint at %s: a parked approval would carry over to a different task", base)
	}
}
