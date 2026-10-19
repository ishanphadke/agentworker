package engine

import (
	"strings"
	"testing"
	"time"
)

const fullDefinition = `
version: v1
name: daily-briefing
description: Summarizes feeds every morning.
entry: classify

state:
  query: string
  messages:
    type: array
    reducer: append
  attempts:
    type: integer
    reducer: add

nodes:
  classify:
    kind: model
    model: fast
    prompt: Route this request.
    inputs:
      query: query
    routes: [simple, hard]
    output_schema:
      type: object
      properties:
        note: { type: string }
    outputs:
      note: messages
  simple_answer:
    kind: model
    model: fast
    prompt: Answer briefly.
  research:
    kind: agent
    model: smart
    tools: [web_fetch]
    budget:
      tokens: 100000
    retry:
      per_entry: 3
      max_entries: 3
  check:
    kind: function
    fn: validate_draft
    args:
      field: draft
  review:
    kind: human
    prompt: Approve this draft?
    expires: never
  publish:
    kind: tool
    tool: web_fetch

edges:
  classify:
    simple: simple_answer
    hard: research
  check:
    error: review

retention:
  on_success: keep_all
`

func TestLoadFullDefinition(t *testing.T) {
	g, err := parse([]byte(fullDefinition))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if g.Name != "daily-briefing" || g.Entry != "classify" {
		t.Errorf("header wrong: name=%q entry=%q", g.Name, g.Entry)
	}

	if len(g.Channels) != 3 {
		t.Fatalf("got %d channels, want 3", len(g.Channels))
	}
	if c := g.Channels[0]; c.Name != "query" || c.Type != TypeString || c.Reducer != ReducerReplace {
		t.Errorf("shorthand channel wrong: %+v", c)
	}
	if c := g.Channels[1]; c.Reducer != ReducerAppend {
		t.Errorf("messages reducer = %v, want append", c.Reducer)
	}
	if c := g.Channels[2]; c.Reducer != ReducerAdd {
		t.Errorf("attempts reducer = %v, want add", c.Reducer)
	}

	if len(g.Nodes) != 6 {
		t.Fatalf("got %d nodes, want 6", len(g.Nodes))
	}

	agent, _ := g.Node("research")
	if agent.Agent == nil || agent.Agent.Budget.Tokens != 100000 {
		t.Errorf("agent budget not loaded: %+v", agent.Agent)
	}
	if agent.Retry.Attempts() != 9 {
		t.Errorf("retry ceiling = %d, want 9", agent.Retry.Attempts())
	}

	human, _ := g.Node("review")
	if human.Human == nil || !human.Human.Expiry.Never {
		t.Errorf("expires: never not loaded: %+v", human.Human)
	}

	fn, _ := g.Node("check")
	if fn.Function == nil || fn.Function.Args["field"] != "draft" {
		t.Errorf("function args not loaded: %+v", fn.Function)
	}

	e, ok := g.Edge("classify")
	if !ok || e.Routes["simple"][0] != "simple_answer" || e.Routes["hard"][0] != "research" {
		t.Errorf("edges not loaded: %+v", e)
	}

	// on_success given, on_failure omitted, so the omitted one keeps its
	// own default rather than inheriting the one that was set.
	if g.Retention.OnSuccess != RetainKeepAll {
		t.Errorf("on_success = %v, want keep_all", g.Retention.OnSuccess)
	}
	if g.Retention.OnFailure != RetainKeepAll {
		t.Errorf("on_failure = %v, want the keep_all default", g.Retention.OnFailure)
	}
}

// Document order has to survive loading, because the file the user wrote
// must round-trip without reordering.
func TestLoadPreservesDocumentOrder(t *testing.T) {
	g, err := parse([]byte(fullDefinition))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	wantNodes := []string{"classify", "simple_answer", "research", "check", "review", "publish"}
	for i, want := range wantNodes {
		if g.Nodes[i].ID != want {
			t.Errorf("node %d = %q, want %q", i, g.Nodes[i].ID, want)
		}
	}
	wantChannels := []string{"query", "messages", "attempts"}
	for i, want := range wantChannels {
		if g.Channels[i].Name != want {
			t.Errorf("channel %d = %q, want %q", i, g.Channels[i].Name, want)
		}
	}
}

func TestLoadFanOutTarget(t *testing.T) {
	const def = `
version: v1
name: vote
entry: start
nodes:
  start:
    kind: function
    fn: noop
    routes: [go]
  a: { kind: model, model: fast, prompt: x }
  b: { kind: model, model: fast, prompt: x }
  c: { kind: model, model: fast, prompt: x }
edges:
  start:
    go: [a, b, c]
`
	g, err := parse([]byte(def))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	e, _ := g.Edge("start")
	if !e.FansOut() {
		t.Fatal("a list target should be a fork")
	}
	if got := e.Routes["go"]; len(got) != 3 {
		t.Errorf("targets = %v, want 3", got)
	}
}

func TestLoadDefaultsRetryToOne(t *testing.T) {
	const def = `
version: v1
name: x
entry: n
nodes:
  n: { kind: function, fn: noop }
`
	g, err := parse([]byte(def))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	n, _ := g.Node("n")
	if n.Retry.PerEntry != 1 || n.Retry.MaxEntries != 1 {
		t.Errorf("retry defaults = %+v, want one attempt in one entry", n.Retry)
	}
	if n.Retry.Attempts() != 1 {
		t.Errorf("Attempts() = %d, want 1", n.Retry.Attempts())
	}
}

// An agent node gets no retry unless it declares one, and gets exactly
// what it declares when it does.
func TestLoadGivesAnAgentNodeRetryOnlyWhenDeclared(t *testing.T) {
	load := func(retry string) RetryPolicy {
		t.Helper()
		def := `
version: v1
name: x
entry: n
nodes:
  n:
    kind: agent
    model: smart
    prompt: Do the thing.
    budget: { tokens: 100 }` + retry + `
`
		g, err := parse([]byte(def))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		n, _ := g.Node("n")
		return n.Retry
	}
	if got := load(""); got != (RetryPolicy{PerEntry: 1, MaxEntries: 1}) {
		t.Errorf("an agent node declaring no retry loaded %+v, want one attempt in one entry", got)
	}
	if got := load("\n    retry: { per_entry: 2, max_entries: 3 }"); got != (RetryPolicy{PerEntry: 2, MaxEntries: 3}) {
		t.Errorf("an agent node declaring retry loaded %+v, want what it declared", got)
	}
}

func TestLoadErrors(t *testing.T) {
	tests := []struct {
		name    string
		def     string
		wantErr string
	}{
		{
			"wrong version",
			"version: v2\nname: x\nentry: n\nnodes:\n  n: { kind: function, fn: f }\n",
			`version "v2" is not supported`,
		},
		{
			"unknown kind",
			"version: v1\nname: x\nentry: n\nnodes:\n  n: { kind: wizard }\n",
			`unknown kind "wizard"`,
		},
		{
			"missing kind",
			"version: v1\nname: x\nentry: n\nnodes:\n  n: { fn: f }\n",
			"missing kind",
		},
		{
			"unknown reducer",
			"version: v1\nname: x\nentry: n\nstate:\n  c: { type: array, reducer: multiply }\nnodes:\n  n: { kind: function, fn: f }\n",
			`unknown reducer "multiply"`,
		},
		{
			"unknown channel type",
			"version: v1\nname: x\nentry: n\nstate:\n  c: blob\nnodes:\n  n: { kind: function, fn: f }\n",
			`unknown type "blob"`,
		},
		{
			"unknown retention policy",
			"version: v1\nname: x\nentry: n\nnodes:\n  n: { kind: function, fn: f }\nretention:\n  on_success: burn_it\n",
			`unknown policy "burn_it"`,
		},
		{
			"bad expiry unit",
			"version: v1\nname: x\nentry: n\nnodes:\n  n: { kind: human, prompt: p, expires: 5y }\n",
			"unknown unit",
		},
		{
			"field from another kind is rejected, not ignored",
			"version: v1\nname: x\nentry: n\nnodes:\n  n: { kind: function, fn: f, budget: { tokens: 5 } }\n",
			`field "budget" is not valid on a function node`,
		},
		{
			"field the format does not have at all",
			"version: v1\nname: x\nentry: n\nnodes:\n  n: { kind: function, fn: f, colour: blue }\n",
			"colour",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parse([]byte(tt.def))
			if err == nil {
				t.Fatalf("expected an error containing %q", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %q, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}

// A user fixing a definition should see every bad enum at once instead of
// one per attempt, matching how ParseRuleSet reports permission rules.
func TestLoadReportsAllEnumErrors(t *testing.T) {
	const def = `
version: v1
name: x
entry: n
state:
  a: { type: array, reducer: multiply }
  b: blob
nodes:
  n: { kind: wizard }
retention:
  on_failure: burn_it
`
	_, err := parse([]byte(def))
	if err == nil {
		t.Fatal("expected errors")
	}
	msg := err.Error()
	for _, want := range []string{"multiply", "blob", "wizard", "burn_it"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error should mention %q, got:\n%s", want, msg)
		}
	}
}

func TestParseExpiry(t *testing.T) {
	tests := []struct {
		in      string
		want    Expiry
		wantErr bool
	}{
		{"", Expiry{}, false},
		{"never", Expiry{Never: true}, false},
		{"30s", Expiry{After: 30 * time.Second}, false},
		{"15m", Expiry{After: 15 * time.Minute}, false},
		{"6h", Expiry{After: 6 * time.Hour}, false},
		{"3d", Expiry{After: 72 * time.Hour}, false},
		{"5y", Expiry{}, true},
		{"0d", Expiry{}, true},
		{"-2h", Expiry{}, true},
		{"soon", Expiry{}, true},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			got, err := parseExpiry(tt.in)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("parseExpiry(%q) should fail", tt.in)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseExpiry(%q): %v", tt.in, err)
			}
			if got != tt.want {
				t.Errorf("parseExpiry(%q) = %+v, want %+v", tt.in, got, tt.want)
			}
		})
	}
}

// The default expiry is the global one, so a node that says nothing is not
// silently pinned to a duration.
func TestLoadHumanNodeDefaultsToGlobalExpiry(t *testing.T) {
	const def = `
version: v1
name: x
entry: n
nodes:
  n: { kind: human, prompt: Approve? }
`
	g, err := parse([]byte(def))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	n, _ := g.Node("n")
	if !n.Human.Expiry.Default() {
		t.Errorf("expiry = %+v, want the global default", n.Human.Expiry)
	}
}

// An agent node's prompt is the task, and the whole of what its loop
// starts from: the node declares no inputs, so nothing else reaches the
// model. The format has always accepted the field and every shipped sample
// writes one, so dropping it at load left a loop with nothing to do.
func TestLoadReadsAnAgentPrompt(t *testing.T) {
	const def = `
version: v1
name: agent-prompt
entry: work

state:
  result: string

nodes:
  work:
    kind: agent
    model: smart
    prompt: |
      Work out what is failing.
    tools: [log_search]
    budget:
      tokens: 500
`
	g, err := Load([]byte(def), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	n, ok := g.Node("work")
	if !ok || n.Agent == nil {
		t.Fatalf("agent node not loaded: %+v", n)
	}
	if n.Agent.Prompt != "Work out what is failing.\n" {
		t.Errorf("prompt = %q, want the one the definition wrote", n.Agent.Prompt)
	}
}
