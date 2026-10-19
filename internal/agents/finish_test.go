package agents

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// The finish call is spelled as the model spells it on the wire, since
// that name is the contract these tests pin: what a model has to say to
// end a node that has more than one route.

// choiceGraph is an agent node with two ways out, which is the shape the
// engine cannot advance on an empty route. Each target is a function node
// so which one ran says which route the loop returned.
const choiceGraph = `
version: v1
name: agent-choice
entry: work

state:
  result: string
  sum:    integer

nodes:
  work:
    kind: agent
    model: smart
    prompt: Upper-case the word hello, then decide.
    tools: [uppercase, add]
    outputs:
      result: result
      sum: sum
    budget:
      tokens: 1000
    routes: [left, right]
  l:
    kind: function
    fn: went_left
  r:
    kind: function
    fn: went_right

edges:
  work:
    left: l
    right: r
`

// stubRunner is the backend for every kind a test graph has besides the
// agent node: it records which nodes ran and answers each with a canned
// Result, so a graph's other kinds need no real backend to prove where
// the agent node's route led.
type stubRunner struct {
	mu      sync.Mutex
	results map[string]engine.Result
	ran     []string
}

func (s *stubRunner) Run(_ context.Context, n *engine.Node, _ *engine.State) (engine.Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ran = append(s.ran, n.ID)
	return s.results[n.ID], nil
}

func (s *stubRunner) nodes() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.ran...)
}

// runChoice runs choiceGraph with the agent Runner behind a real Registry,
// the way cmd wires it, and stubs for the function nodes.
func runChoice(t *testing.T, threadID string, rules permissions.RuleSet, replies []string) (*engine.Checkpoint, error, *scriptedModel, *spyRecorder, *stubRunner) {
	t.Helper()
	model := &scriptedModel{replies: replies}
	rec := &spyRecorder{}
	stubs := &stubRunner{}
	g, err := engine.Load([]byte(choiceGraph), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	reg := engine.NewRegistry().
		Register(engine.KindAgent, newRunner(t, model.start(t), rules, rec)).
		Register(engine.KindFunction, stubs)
	e := &engine.Executor{Graph: g, Runner: reg, Checkpointer: engine.NewMemoryCheckpointer()}
	if _, err := e.Start(context.Background(), threadID, nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	final, err := e.Run(context.Background(), threadID)
	return final, err, model, rec, stubs
}

// finishEnum is the route list the model was offered through finish's
// schema in one request, or nil when finish was not among its tools.
func finishEnum(t *testing.T, r request) []string {
	t.Helper()
	for _, tool := range r.Tools {
		if tool.Function.Name != "finish" {
			continue
		}
		var params struct {
			Properties struct {
				Route struct {
					Enum []string `json:"enum"`
				} `json:"route"`
			} `json:"properties"`
			Required []string `json:"required"`
		}
		if err := json.Unmarshal(tool.Function.Parameters, &params); err != nil {
			t.Fatalf("decoding finish's parameters: %v", err)
		}
		if got, want := params.Required, []string{"route"}; !reflect.DeepEqual(got, want) {
			t.Errorf("finish requires %v, want %v", got, want)
		}
		return params.Properties.Route.Enum
	}
	return nil
}

// spanTools is every tool name the recorder saw, which is how a test says
// "finish was never traced".
func spanTools(rec *spyRecorder) []string {
	var out []string
	for _, s := range rec.all() {
		out = append(out, s.Tool)
	}
	return out
}

// A declared route named through finish ends the loop, and the route comes
// back on the Result for the executor to follow. Proved twice over, once
// per route, so the route is the model's choice and not the first edge.
//
// The rules allow uppercase and say nothing about finish, which is the
// proof it was never dispatched: a call with no rule falls to the default
// ask verdict, and the run would have parked instead of finishing.
func TestFinishWithADeclaredRouteEndsTheLoopAndIsFollowed(t *testing.T) {
	for route, target := range map[string]string{"left": "l", "right": "r"} {
		t.Run(route, func(t *testing.T) {
			final, err, model, rec, stubs := runChoice(t, "finish-"+route, mustRuleSet(t, nil, nil, []string{"uppercase"}), []string{
				asksFor(50, call("c1", "uppercase", `{"text":"hello"}`)),
				asksFor(20, call("c2", "finish", `{"route":"`+route+`"}`)),
			})
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if final.Status != engine.StatusSucceeded {
				t.Fatalf("status = %v, want succeeded (stopped at node %q)", final.Status, final.Node)
			}
			if got, want := stubs.nodes(), []string{target}; !reflect.DeepEqual(got, want) {
				t.Errorf("the nodes after the agent were %v, want %v: the route the model chose was not the one followed", got, want)
			}
			if result, _ := final.State.Get("result"); result != "HELLO" {
				t.Errorf("result = %#v, want HELLO: the writes from before finish did not land", result)
			}

			reqs := model.requests()
			if len(reqs) != 2 {
				t.Fatalf("the model was called %d times, want 2", len(reqs))
			}
			if got, want := reqs[0].toolNames(), []string{"uppercase", "add", "finish"}; !reflect.DeepEqual(got, want) {
				t.Errorf("advertised tools = %v, want %v: finish comes after the node's own tools", got, want)
			}
			if got, want := finishEnum(t, reqs[0]), []string{"left", "right"}; !reflect.DeepEqual(got, want) {
				t.Errorf("finish's routes = %v, want the node's own %v", got, want)
			}
			if got, want := reqs[1].roles(), []string{models.RoleUser, models.RoleAssistant, models.RoleTool}; !reflect.DeepEqual(got, want) {
				t.Errorf("second request roles = %v, want %v: the loop went round before finish", got, want)
			}

			if got, want := spanTools(rec), []string{"uppercase"}; !reflect.DeepEqual(got, want) {
				t.Errorf("spans recorded %v, want %v: finish is control flow, and a trace must not claim a dispatch that never happened", got, want)
			}
		})
	}
}

// Result.Route carries the route verbatim off Run, before the executor
// has anything to say about it.
func TestFinishRouteIsReturnedOnTheResult(t *testing.T) {
	model := &scriptedModel{replies: []string{asksFor(20, call("c1", "finish", `{"route":"right"}`))}}
	rec := &spyRecorder{}
	r := newRunner(t, model.start(t), mustRuleSet(t, nil, nil, []string{"uppercase"}), rec)
	n := &engine.Node{ID: "work", Kind: engine.KindAgent, Routes: []string{"left", "right"}, Agent: &engine.AgentNode{
		Model: "smart", Prompt: "Decide.", Tools: []string{"uppercase"}, Budget: engine.Budget{Tokens: 100},
	}}

	res, err := r.Run(context.Background(), n, nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Route != "right" {
		t.Errorf("Route = %q, want right", res.Route)
	}
	if res.More || res.Park {
		t.Errorf("Result = %+v, want neither More nor Park: finish ends the node", res)
	}
	if got := len(rec.all()); got != 0 {
		t.Errorf("recorded %d spans, want none", got)
	}
}

// A finish naming a route the node does not declare fails the node. The
// schema's enum should have stopped it at the provider, but a server that
// ignores schemas or a model that invents a label must not hand the graph
// a route it has no edge for.
func TestFinishWithAnUndeclaredRouteFailsTheNode(t *testing.T) {
	for name, args := range map[string]string{
		"invented":  `{"route":"sideways"}`,
		"unnamed":   `{}`,
		"nonstring": `{"route":7}`,
	} {
		t.Run(name, func(t *testing.T) {
			final, err, model, rec, stubs := runChoice(t, "finish-bad-"+name, mustRuleSet(t, nil, nil, []string{"uppercase"}), []string{
				asksFor(20, call("c1", "finish", args)),
				finishes("never reached", 10),
			})
			if err == nil {
				t.Fatalf("Run succeeded with status %v, want the node to fail on an undeclared route", final.Status)
			}
			if !strings.Contains(err.Error(), "does not declare") || !strings.Contains(err.Error(), "[left right]") {
				t.Errorf("error = %v, want it to say the route is undeclared and list the declared ones", err)
			}
			if name == "invented" && !strings.Contains(err.Error(), `"sideways"`) {
				t.Errorf("error = %v, want it to name the route the model gave", err)
			}
			if got := stubs.nodes(); len(got) != 0 {
				t.Errorf("nodes after the agent = %v, want none", got)
			}
			if got := len(model.requests()); got != 1 {
				t.Errorf("the model was called %d times, want 1: the loop stopped", got)
			}
			if got := len(rec.all()); got != 0 {
				t.Errorf("recorded %d spans, want none", got)
			}
		})
	}
}

// Finish alongside other calls in one turn is refused. The model asked for
// work and, in the same turn, for the node to end before it could read the
// result, and neither running the work nor dropping it is a reading to
// guess at. Nothing in the turn is dispatched, which the empty span log
// proves.
func TestFinishAlongsideOtherCallsFailsTheNode(t *testing.T) {
	final, err, model, rec, stubs := runChoice(t, "finish-mixed", mustRuleSet(t, nil, nil, []string{"uppercase"}), []string{
		asksFor(50, call("c1", "uppercase", `{"text":"hello"}`), call("c2", "finish", `{"route":"left"}`)),
		finishes("never reached", 10),
	})
	if err == nil {
		t.Fatalf("Run succeeded with status %v, want the node to fail on finish mixed with work", final.Status)
	}
	if !strings.Contains(err.Error(), "alongside") {
		t.Errorf("error = %v, want it to say finish came alongside other calls", err)
	}
	if got := len(rec.all()); got != 0 {
		t.Errorf("recorded %d spans, want none: the turn's other call must not run", got)
	}
	if got := len(model.requests()); got != 1 {
		t.Errorf("the model was called %d times, want 1", got)
	}
	if got := stubs.nodes(); len(got) != 0 {
		t.Errorf("nodes after the agent = %v, want none", got)
	}
}

// A model that stops with prose on a node that has a choice to make has
// not made it. The loop returns no route rather than picking one, and the
// executor refuses the empty route, since finish was the way to choose.
func TestStoppingWithoutFinishOnAChoiceIsRefused(t *testing.T) {
	final, err, _, _, stubs := runChoice(t, "finish-prose", mustRuleSet(t, nil, nil, []string{"uppercase"}), []string{
		finishes("I think it is the left one.", 20),
	})
	if err == nil {
		t.Fatalf("Run succeeded with status %v, want the empty route refused", final.Status)
	}
	if !strings.Contains(err.Error(), "emitted no route") {
		t.Errorf("error = %v, want the executor's refusal of an empty route", err)
	}
	if got := stubs.nodes(); len(got) != 0 {
		t.Errorf("nodes after the agent = %v, want none: no route was chosen for the model", got)
	}
}

// A node with one way out is offered no finish, since the executor takes
// its only route on an empty label, and its request is exactly what it
// was before finish existed. A model calling it anyway named something it
// was never shown, which fails the node like any other invented tool.
func TestFinishIsNotOfferedToANodeWithOneRoute(t *testing.T) {
	const def = `
version: v1
name: agent-one-way
entry: work

state:
  result: string

nodes:
  work:
    kind: agent
    model: smart
    prompt: Go.
    tools: [uppercase]
    budget:
      tokens: 1000
    routes: [done]
  d:
    kind: function
    fn: after

edges:
  work:
    done: d
`
	model := &scriptedModel{replies: []string{
		asksFor(20, call("c1", "finish", `{"route":"done"}`)),
		finishes("never reached", 10),
	}}
	stubs := &stubRunner{}
	g, err := engine.Load([]byte(def), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	reg := engine.NewRegistry().
		Register(engine.KindAgent, newRunner(t, model.start(t), mustRuleSet(t, nil, nil, []string{"uppercase"}), &spyRecorder{})).
		Register(engine.KindFunction, stubs)
	e := &engine.Executor{Graph: g, Runner: reg, Checkpointer: engine.NewMemoryCheckpointer()}
	if _, err := e.Start(context.Background(), "one-way", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}

	final, err := e.Run(context.Background(), "one-way")
	if err == nil {
		t.Fatalf("Run succeeded with status %v, want a call to an unoffered finish refused", final.Status)
	}
	if !strings.Contains(err.Error(), `"finish"`) || !strings.Contains(err.Error(), "does not declare") {
		t.Errorf("error = %v, want the same refusal any undeclared tool gets", err)
	}
	if got, want := model.requests()[0].toolNames(), []string{"uppercase"}; !reflect.DeepEqual(got, want) {
		t.Errorf("advertised tools = %v, want %v: a one-route node is untouched", got, want)
	}
	if got := stubs.nodes(); len(got) != 0 {
		t.Errorf("nodes after the agent = %v, want none", got)
	}
}

// The reserved error route is never finish's to offer. The validator
// lets a node declare error beside a wired error edge, and the executor
// never counts that edge as a way a node leaves by having succeeded (see
// waysOut in internal/engine/execute.go), so a finish that enumerated
// n.Routes verbatim let a model name it, and a node that had succeeded
// came back with the error route and took the edge meant for one whose
// retries were spent: the rollback wired behind a deploy ran after the
// deploy worked. finish counts and offers the declared routes less error,
// which is the executor's count, and a finish naming error is refused
// the way any undeclared route is. The node comes off a graph the engine
// loaded, so the shape is one a definition can reach.
func TestFinishNeverOffersTheReservedErrorRoute(t *testing.T) {
	const def = `
version: v1
name: agent-error-route
entry: work

state:
  result: string

nodes:
  work:
    kind: agent
    model: smart
    prompt: Go.
    tools: [uppercase]
    budget:
      tokens: 1000
    routes: [%s]
  d:
    kind: function
    fn: after
  rb:
    kind: function
    fn: rollback

edges:
  work:
    %s
    error: rb
`
	for _, tc := range []struct {
		name, routes, edges string
		wantTools           []string
		wantEnum            []string
	}{
		// With error set aside the node has one way out, so it is offered
		// no finish at all, and its call names a tool it was never shown.
		{"one way out besides error", "ok, error", "ok: d", []string{"uppercase"}, nil},
		// With a choice left the enum is that choice, and error is refused
		// the way any route outside it is.
		{"a choice besides error", "ok, alt, error", "ok: d\n    alt: d", []string{"uppercase", "finish"}, []string{"ok", "alt"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, err := engine.Load([]byte(fmt.Sprintf(def, tc.routes, tc.edges)), nil)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			n, ok := g.Node("work")
			if !ok {
				t.Fatal("the loaded graph has no work node")
			}
			model := &scriptedModel{replies: []string{
				asksFor(20, call("c1", "finish", `{"route":"error"}`)),
				finishes("never reached", 10),
			}}
			rec := &spyRecorder{}
			r := newRunner(t, model.start(t), mustRuleSet(t, nil, nil, []string{"uppercase"}), rec)

			res, err := r.Run(context.Background(), n, nil)
			if err == nil {
				t.Fatalf("Run = %+v with no error after the model finished on the error route, want it refused: a node that succeeded must never come back with the route the executor reserves for one that failed", res)
			}
			if !strings.Contains(err.Error(), "finish") || !strings.Contains(err.Error(), "does not declare") {
				t.Errorf("error = %v, want the refusal an undeclared route or tool gets", err)
			}
			if tc.wantEnum != nil && !strings.Contains(err.Error(), fmt.Sprintf("%v", tc.wantEnum)) {
				t.Errorf("error = %v, want it to list the routes finish offers, %v, with error left out", err, tc.wantEnum)
			}
			reqs := model.requests()
			if len(reqs) != 1 {
				t.Fatalf("the model was called %d times, want 1: the loop stopped", len(reqs))
			}
			if got := reqs[0].toolNames(); !reflect.DeepEqual(got, tc.wantTools) {
				t.Errorf("advertised tools = %v, want %v", got, tc.wantTools)
			}
			if got := finishEnum(t, reqs[0]); !reflect.DeepEqual(got, tc.wantEnum) {
				t.Errorf("finish's routes = %v, want %v: error is never a route the model may choose", got, tc.wantEnum)
			}
			if got := len(rec.all()); got != 0 {
				t.Errorf("recorded %d spans, want none", got)
			}
		})
	}
}

// The name is the loop's. A node that declares a tool by it is refused
// before the first call is paid for, whether or not something is
// registered under that name, because a call named finish must never
// reach dispatch and a node's own tool by that name would.
func TestANodeMayNotDeclareAToolNamedFinish(t *testing.T) {
	const def = `
version: v1
name: agent-reserved
entry: work

state:
  result: string

nodes:
  work:
    kind: agent
    model: smart
    prompt: Go.
    tools: [finish]
    budget:
      tokens: 1000
`
	impostor := tools.Tool{
		Name:       "finish",
		Parameters: map[string]any{"type": "object", "properties": map[string]any{}},
		Surface:    func(map[string]any) string { return "finish" },
		Handler: func(context.Context, map[string]any) (engine.Writes, error) {
			return engine.Writes{"result": "dispatched"}, nil
		},
	}
	model := &scriptedModel{replies: []string{asksFor(20, call("c1", "finish", `{}`))}}
	rec := &spyRecorder{}
	e := newExecutor(t, def, newRunnerWith(t, model.start(t), mustRuleSet(t, nil, nil, []string{"finish"}), rec, impostor), engine.NewMemoryCheckpointer())
	if _, err := e.Start(context.Background(), "reserved", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}

	final, err := e.Run(context.Background(), "reserved")
	if err == nil {
		t.Fatalf("Run succeeded with status %v, want the node refused for declaring finish", final.Status)
	}
	if !strings.Contains(err.Error(), `"finish"`) || !strings.Contains(err.Error(), "reserve") {
		t.Errorf("error = %v, want it to say the name is reserved", err)
	}
	if got := len(model.requests()); got != 0 {
		t.Errorf("the model was called %d times, want 0: the check happens before anything is paid for", got)
	}
	if got := len(rec.all()); got != 0 {
		t.Errorf("recorded %d spans, want none: nothing named finish reaches dispatch", got)
	}
}

// models.Converse hides a bare-denied tool from the model, which is right
// for a tool and wrong for finish: a node with routes to choose between
// and no way to say which it took cannot end. That is refused before the
// first call rather than discovered as an empty route after the model has
// been paid.
func TestABareDenyOnFinishIsRefusedBeforeTheFirstCall(t *testing.T) {
	final, err, model, _, _ := runChoice(t, "finish-denied", mustRuleSet(t, []string{"finish"}, nil, []string{"uppercase"}), []string{
		finishes("never reached", 10),
	})
	if err == nil {
		t.Fatalf("Run succeeded with status %v, want the hidden finish refused", final.Status)
	}
	if !strings.Contains(err.Error(), "deny") || !strings.Contains(err.Error(), "finish") {
		t.Errorf("error = %v, want it to name the deny rule and finish", err)
	}
	if got := len(model.requests()); got != 0 {
		t.Errorf("the model was called %d times, want 0", got)
	}
}

// The bead's acceptance criterion: the shipped incident-triage.yaml's
// investigate node, the one agent node in the corpus with two routes, runs
// its loop and takes the route the model chose. The graph is the real file
// loaded through engine.Load, the agent node runs the real loop, and the
// other kinds on the path are stubs: classify routes to investigate, and
// whichever node the chosen route leads to records that it ran.
//
// No live model is reachable from a test. The model is the scripted
// httptest server, which reads a log and then calls finish.
func TestIncidentTriageInvestigateTakesTheRouteTheModelChose(t *testing.T) {
	def, err := os.ReadFile(filepath.Join("..", "engine", "testdata", "workflows", "valid", "incident-triage.yaml"))
	if err != nil {
		t.Fatalf("reading the shipped sample: %v", err)
	}

	fake := func(name string) tools.Tool {
		return tools.Tool{
			Name:       name,
			Parameters: map[string]any{"type": "object", "properties": map[string]any{}},
			Surface:    func(map[string]any) string { return name },
			Handler: func(context.Context, map[string]any) (engine.Writes, error) {
				return nil, nil
			},
		}
	}
	// The rules allow the node's tools and say nothing about finish. Had
	// finish gone through dispatch, the default ask verdict would have
	// parked the run on investigate instead of letting it route.
	rules := mustRuleSet(t, nil, nil, []string{"log_search", "deploy_history", "metrics_query"})

	for _, tc := range []struct {
		route      string
		wantStatus engine.RunStatus
		wantNodes  []string
		wantNode   string
	}{
		// inconclusive leads to escalate, a function node with no edges,
		// so the run ends.
		{route: "inconclusive", wantStatus: engine.StatusSucceeded, wantNodes: []string{"classify", "escalate"}},
		// diagnosed leads to propose_fix and on to approve_fix, a human
		// node, so the run parks there.
		{route: "diagnosed", wantStatus: engine.StatusAwaitingApproval, wantNodes: []string{"classify", "propose_fix"}, wantNode: "approve_fix"},
	} {
		t.Run(tc.route, func(t *testing.T) {
			g, err := engine.Load(def, nil)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			model := &scriptedModel{replies: []string{
				asksFor(300, call("c1", "log_search", `{"query":"timeout"}`)),
				asksFor(120, call("c2", "finish", `{"route":"`+tc.route+`"}`)),
			}}
			rec := &spyRecorder{}
			stubs := &stubRunner{results: map[string]engine.Result{
				"classify":    {Writes: engine.Writes{"severity": "investigate"}, Route: "investigate"},
				"propose_fix": {Writes: engine.Writes{"remediation": "roll back"}, Route: "proposed"},
			}}
			reg := engine.NewRegistry().
				Register(engine.KindAgent, newRunnerWith(t, model.start(t), rules, rec, fake("log_search"), fake("deploy_history"), fake("metrics_query"))).
				Register(engine.KindModel, stubs).
				Register(engine.KindFunction, stubs)
			e := &engine.Executor{Graph: g, Runner: reg, Checkpointer: engine.NewMemoryCheckpointer()}
			if _, err := e.Start(context.Background(), "triage-"+tc.route, engine.Writes{"alert": "p99 latency is 4s"}); err != nil {
				t.Fatalf("Start: %v", err)
			}

			final, err := e.Run(context.Background(), "triage-"+tc.route)
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if final.Status != tc.wantStatus {
				t.Fatalf("status = %v, want %v (stopped at node %q)", final.Status, tc.wantStatus, final.Node)
			}
			if tc.wantNode != "" && final.Node != tc.wantNode {
				t.Errorf("stopped at node %q, want %q", final.Node, tc.wantNode)
			}
			if got := stubs.nodes(); !reflect.DeepEqual(got, tc.wantNodes) {
				t.Errorf("the other nodes that ran were %v, want %v: investigate's route led somewhere else", got, tc.wantNodes)
			}

			reqs := model.requests()
			if len(reqs) != 2 {
				t.Fatalf("the model was called %d times, want 2", len(reqs))
			}
			if got, want := reqs[0].toolNames(), []string{"log_search", "deploy_history", "metrics_query", "finish"}; !reflect.DeepEqual(got, want) {
				t.Errorf("advertised tools = %v, want %v", got, want)
			}
			if got, want := finishEnum(t, reqs[0]), []string{"diagnosed", "inconclusive"}; !reflect.DeepEqual(got, want) {
				t.Errorf("finish's routes = %v, want the node's declared %v", got, want)
			}
			if got := reqs[1].toolResults()["c1"]; got == "" {
				t.Errorf("the model was not told what log_search produced before it chose")
			}
			if got, want := spanTools(rec), []string{"log_search"}; !reflect.DeepEqual(got, want) {
				t.Errorf("spans recorded %v, want %v: finish never appears in a span", got, want)
			}
		})
	}
}
