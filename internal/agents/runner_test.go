package agents

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// The first acceptance criterion: a graph containing an agent node runs its
// loop to completion. The model is asked, it chooses a tool, the tool runs,
// the result goes back, and the model says it is done.
//
// The proof that the loop really iterated rather than made one call is the
// second request: it carries the assistant turn that chose the tool and the
// tool turn reporting what it produced, which only exist if the first
// round trip completed and was fed back.
func TestLoopRunsToCompletion(t *testing.T) {
	final, err, model, rec := runLoop(t, "loop-1", mustRuleSet(t, nil, nil, []string{"uppercase"}), []string{
		asksFor(50, call("c1", "uppercase", `{"text":"hello"}`)),
		finishes("Done.", 20),
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded (stopped at node %q)", final.Status, final.Node)
	}
	if result, _ := final.State.Get("result"); result != "HELLO" {
		t.Errorf("result = %#v, want %q: the loop's tool write did not land", result, "HELLO")
	}

	reqs := model.requests()
	if len(reqs) != 2 {
		t.Fatalf("the model was called %d times, want 2 (one that chose a tool, one that finished)", len(reqs))
	}
	if got, want := reqs[0].roles(), []string{models.RoleUser}; !reflect.DeepEqual(got, want) {
		t.Errorf("first request roles = %v, want %v: the loop starts from the node's prompt alone", got, want)
	}
	if got, want := reqs[1].roles(), []string{models.RoleUser, models.RoleAssistant, models.RoleTool}; !reflect.DeepEqual(got, want) {
		t.Errorf("second request roles = %v, want %v: the loop did not feed the call and its result back", got, want)
	}
	if got := reqs[1].Messages[1].ToolCalls; len(got) != 1 || got[0].ID != "c1" || got[0].Function.Name != "uppercase" {
		t.Errorf("second request's assistant turn = %+v, want the uppercase call it asked for, quoted back", got)
	}
	if got := reqs[1].toolResults()["c1"]; !strings.Contains(got, "HELLO") {
		t.Errorf("the model was told %q about call c1, want what uppercase wrote", got)
	}
	if got, want := reqs[0].toolNames(), []string{"uppercase", "add"}; !reflect.DeepEqual(got, want) {
		t.Errorf("advertised tools = %v, want %v", got, want)
	}

	if spans := rec.all(); len(spans) != 1 {
		t.Fatalf("recorded %d spans, want 1: %+v", len(spans), spans)
	}
}

// A turn may name more than one tool. Every call in it runs, in order, and
// each gets its own result quoted back against its own id.
func TestLoopSettlesEveryCallInOneTurn(t *testing.T) {
	final, err, model, rec := runLoop(t, "loop-2", mustRuleSet(t, nil, nil, []string{"uppercase", "add"}), []string{
		asksFor(50, call("c1", "uppercase", `{"text":"hello"}`), call("c2", "add", `{"a":2,"b":3}`)),
		finishes("Done.", 20),
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if result, _ := final.State.Get("result"); result != "HELLO" {
		t.Errorf("result = %#v, want HELLO", result)
	}
	if sum, _ := final.State.Get("sum"); sum != 5 {
		t.Errorf("sum = %#v, want 5", sum)
	}

	results := model.requests()[1].toolResults()
	if len(results) != 2 {
		t.Fatalf("the model was told about %d calls, want 2: %v", len(results), results)
	}
	if !strings.Contains(results["c1"], "HELLO") || !strings.Contains(results["c2"], "5") {
		t.Errorf("tool results = %v, want each call's own writes against its own id", results)
	}

	if spans := rec.all(); len(spans) != 2 {
		t.Errorf("recorded %d spans, want one per call", len(spans))
	}
}

// The second acceptance criterion, denial half: a call the rules refuse
// does not run, and the refusal is traced. The tool stays visible, because
// the deny is scoped, which is the whole distinction
// internal/permissions/README.md draws.
//
// The loop reports the refusal back rather than failing the node, so the
// model can pick different arguments. The proof that nothing ran is the
// sum channel: add's handler is the only thing that writes it.
func TestDeniedCallIsRefusedTracedAndReportedBack(t *testing.T) {
	final, err, model, rec := runLoop(t, "loop-3", mustRuleSet(t, []string{"add(2*)"}, nil, []string{"uppercase", "add"}), []string{
		asksFor(50, call("c1", "add", `{"a":2,"b":3}`)),
		finishes("I cannot add those.", 20),
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}
	if sum, _ := final.State.Get("sum"); sum != 0 {
		t.Errorf("sum = %#v, want 0: the denied call's handler ran", sum)
	}

	spans := rec.all()
	if len(spans) != 1 {
		t.Fatalf("recorded %d spans, want 1: a denied call is traced like any other", len(spans))
	}
	if spans[0].Verdict != permissions.VerdictDeny {
		t.Errorf("verdict = %v, want deny", spans[0].Verdict)
	}
	if spans[0].Tool != "add" || spans[0].Surface != "2+3" {
		t.Errorf("span = %q(%q), want add(2+3)", spans[0].Tool, spans[0].Surface)
	}

	reqs := model.requests()
	if got, want := reqs[0].toolNames(), []string{"uppercase", "add"}; !reflect.DeepEqual(got, want) {
		t.Errorf("advertised tools = %v, want %v: a scoped deny hides nothing", got, want)
	}
	if got := reqs[1].toolResults()["c1"]; !strings.Contains(got, "denied") {
		t.Errorf("the model was told %q about the denied call, want the denial", got)
	}
}

// The second acceptance criterion, tracing half: a span for a call the loop
// dispatched carries the same session, tool, surface, verdict and rule a
// tool node's call would, because it is the same Dispatch that recorded it.
func TestLoopDispatchedCallIsSpannedLikeAToolNodes(t *testing.T) {
	_, err, _, rec := runLoop(t, "loop-4", mustRuleSet(t, nil, nil, []string{"uppercase(hel*)"}), []string{
		asksFor(50, call("c1", "uppercase", `{"text":"hello"}`)),
		finishes("Done.", 20),
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	spans := rec.all()
	if len(spans) != 1 {
		t.Fatalf("recorded %d spans, want 1", len(spans))
	}
	span := spans[0]
	if span.SessionID != "loop-4" {
		t.Errorf("span.SessionID = %q, want the thread id the executor set", span.SessionID)
	}
	if span.Tool != "uppercase" || span.Surface != "hello" {
		t.Errorf("span = %q(%q), want uppercase(hello): the surface is the tool's own, built from the model's arguments", span.Tool, span.Surface)
	}
	if span.Verdict != permissions.VerdictAllow {
		t.Errorf("span.Verdict = %v, want allow", span.Verdict)
	}
	if span.Rule == nil || span.Rule.String() != "uppercase(hel*)" {
		t.Errorf("span.Rule = %v, want the scoped rule that allowed it", span.Rule)
	}
	if span.Ask != nil {
		t.Errorf("span.Ask = %+v, want nil on an allow verdict", span.Ask)
	}
}

// The third acceptance criterion: exhausting the budget fails the node
// rather than completing it. The model is still asking for tools, and the
// loop stops without them.
//
// The calls that last turn asked for are not dispatched, which the empty
// span log proves: a node about to fail should not leave side effects
// behind it.
func TestBudgetExhaustionFailsTheNode(t *testing.T) {
	const def = `
version: v1
name: agent-loop
entry: work

state:
  result: string
  sum:    integer

nodes:
  work:
    kind: agent
    model: smart
    prompt: Keep going.
    tools: [uppercase, add]
    budget:
      tokens: 60
`
	model := &scriptedModel{replies: []string{
		asksFor(80, call("c1", "uppercase", `{"text":"hello"}`)),
	}}
	rec := &spyRecorder{}
	e := newExecutor(t, def, newRunner(t, model.start(t), mustRuleSet(t, nil, nil, []string{"uppercase"}), rec), engine.NewMemoryCheckpointer())
	if _, err := e.Start(context.Background(), "budget-1", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}

	final, err := e.Run(context.Background(), "budget-1")
	if err == nil {
		t.Fatalf("Run succeeded with status %v, want the node to fail on its budget", final.Status)
	}
	var budget *BudgetError
	if !errors.As(err, &budget) {
		t.Fatalf("Run failed with %v, want a *BudgetError", err)
	}
	if budget.Node != "work" || budget.Budget != 60 || budget.Spent != 80 {
		t.Errorf("BudgetError = %+v, want node work having spent 80 of 60", budget)
	}
	if spans := rec.all(); len(spans) != 0 {
		t.Errorf("recorded %d spans, want none: the calls of the turn that blew the budget must not run", len(spans))
	}
}

// A loop that finishes on the call that spends the last of its budget has
// finished. The ceiling stops new work, and there is no un-spending what a
// completed turn cost.
func TestBudgetIsNotSpentUntilMoreWorkIsAskedFor(t *testing.T) {
	const def = `
version: v1
name: agent-loop
entry: work

state:
  result: string
  sum:    integer

nodes:
  work:
    kind: agent
    model: smart
    prompt: Answer.
    tools: [uppercase]
    budget:
      tokens: 10
`
	model := &scriptedModel{replies: []string{finishes("Done.", 900)}}
	e := newExecutor(t, def, newRunner(t, model.start(t), mustRuleSet(t, nil, nil, []string{"uppercase"}), &spyRecorder{}), engine.NewMemoryCheckpointer())
	if _, err := e.Start(context.Background(), "budget-2", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	final, err := e.Run(context.Background(), "budget-2")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}
}

// A server that reports no usage fails the node. The budget is the only
// thing bounding this loop, and one counting down from a measurement that
// never arrives never reaches zero.
func TestUncountedCallFailsTheNode(t *testing.T) {
	_, err, _, _ := runLoop(t, "loop-5", mustRuleSet(t, nil, nil, []string{"uppercase"}), []string{
		finishesUncounted("Done."),
	})
	if err == nil {
		t.Fatal("Run succeeded, want the node to fail on a server that counts no tokens")
	}
	if !strings.Contains(err.Error(), "no token usage") {
		t.Errorf("error = %v, want it to name the missing usage", err)
	}
}

// A model that names a tool the node does not declare fails the node. It
// was never advertised, so this is not a call the model could have been
// told about, and running it would let the graph's declared tool list be
// widened by the model it hired.
func TestCallToAnUndeclaredToolFailsTheNode(t *testing.T) {
	_, err, _, rec := runLoop(t, "loop-6", mustRuleSet(t, nil, nil, []string{"uppercase", "add"}), []string{
		asksFor(50, call("c1", "shell", `{"cmd":"rm -rf /"}`)),
	})
	if err == nil {
		t.Fatal("Run succeeded, want the node to fail on a tool it does not declare")
	}
	if !strings.Contains(err.Error(), `"shell"`) {
		t.Errorf("error = %v, want it to name the tool", err)
	}
	if spans := rec.all(); len(spans) != 0 {
		t.Errorf("recorded %d spans, want none: nothing was dispatched", len(spans))
	}
}

// A node naming a tool no registry implements fails before the first call
// is paid for, rather than at whatever iteration the model reaches for it.
func TestUnimplementedToolFailsBeforeTheFirstCall(t *testing.T) {
	const def = `
version: v1
name: agent-loop
entry: work

state:
  result: string

nodes:
  work:
    kind: agent
    model: smart
    prompt: Go.
    tools: [ghost]
    budget:
      tokens: 100
`
	model := &scriptedModel{}
	e := newExecutor(t, def, newRunner(t, model.start(t), permissions.RuleSet{}, &spyRecorder{}), engine.NewMemoryCheckpointer())
	if _, err := e.Start(context.Background(), "ghost-1", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if _, err := e.Run(context.Background(), "ghost-1"); err == nil {
		t.Fatal("Run succeeded, want the node to fail on an unimplemented tool")
	}
	if got := len(model.requests()); got != 0 {
		t.Errorf("the model was called %d times, want 0: the check happens before anything is paid for", got)
	}
}

func TestNewRunnerRejectsMissingBackends(t *testing.T) {
	if _, err := NewRunner(nil, &tools.ToolRunner{}); err == nil {
		t.Error("want an error with no model runner")
	}
	if _, err := NewRunner(&models.Runner{}, nil); err == nil {
		t.Error("want an error with no tool runner, since an agent's calls must go through the same chokepoint")
	}
}

func TestRunRejectsANodeOfAnotherKind(t *testing.T) {
	r := newRunner(t, "", permissions.RuleSet{}, &spyRecorder{})
	n := &engine.Node{ID: "work", Kind: engine.KindTool, Tool: &engine.ToolNode{Tool: "uppercase"}}
	if _, err := r.Run(context.Background(), n, nil); err == nil {
		t.Error("want an error running a tool node through the agent backend")
	}
	if _, err := r.Resume(context.Background(), n, nil, engine.Answer{}); err == nil {
		t.Error("want an error resuming a tool node through the agent backend")
	}
}

// An agent node with no prompt has nothing to start from, and says so
// rather than opening a conversation with an empty turn.
func TestNodeWithNoPromptFails(t *testing.T) {
	r := newRunner(t, "", permissions.RuleSet{}, &spyRecorder{})
	n := &engine.Node{ID: "work", Kind: engine.KindAgent, Agent: &engine.AgentNode{Model: "smart", Budget: engine.Budget{Tokens: 10}}}
	if _, err := r.Run(context.Background(), n, nil); err == nil || !strings.Contains(err.Error(), "no prompt") {
		t.Errorf("error = %v, want one naming the missing prompt", err)
	}
}

// A resume with no payload at all is unrecoverable, and a resume whose
// payload has no pending call has lost track of what was approved. Both
// fail rather than carrying on with a loop they can no longer describe.
func TestResumeWithoutSomethingToFinishFails(t *testing.T) {
	r := newRunner(t, "", permissions.RuleSet{}, &spyRecorder{})
	n := &engine.Node{ID: "work", Kind: engine.KindAgent, Agent: &engine.AgentNode{Model: "smart", Prompt: "go", Budget: engine.Budget{Tokens: 10}}}

	if _, err := r.Resume(context.Background(), n, nil, engine.Answer{Node: "work"}); err == nil {
		t.Error("want an error resuming with no park payload")
	}

	empty, err := json.Marshal(Park{Conversation: []models.Message{{Role: models.RoleUser, Content: "go"}}})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if _, err := r.Resume(context.Background(), n, nil, engine.Answer{Node: "work", Payload: empty}); err == nil {
		t.Error("want an error resuming with nothing pending")
	}
}

// A parked agent offers the same two answers a parked tool node offers,
// because it is the same question. engine.Approve reads this to refuse
// anything else at the moment a person chooses.
func TestAskRoutesAreToolsOwnVocabulary(t *testing.T) {
	r := newRunner(t, "", permissions.RuleSet{}, &spyRecorder{})
	if got, want := r.AskRoutes(nil), []string{tools.RouteApprove, tools.RouteDeny}; !reflect.DeepEqual(got, want) {
		t.Errorf("AskRoutes = %v, want %v", got, want)
	}
}

// A tool whose handler failed fails the node, the same as it would from a
// tool node. Only a denial is soft: the permission engine designed a
// scoped deny to leave the model something to do differently, and nothing
// else in a dispatch failure is that.
func TestAToolThatFailsFailsTheNode(t *testing.T) {
	const def = `
version: v1
name: agent-loop
entry: work

state:
  result: string

nodes:
  work:
    kind: agent
    model: smart
    prompt: Go.
    tools: [breaks]
    budget:
      tokens: 1000
`
	breaks := tools.Tool{
		Name:       "breaks",
		Parameters: map[string]any{"type": "object", "properties": map[string]any{}},
		Surface:    func(map[string]any) string { return "breaks" },
		Handler: func(context.Context, map[string]any) (engine.Writes, error) {
			return nil, errors.New("the disk is on fire")
		},
	}
	model := &scriptedModel{replies: []string{
		asksFor(50, call("c1", "breaks", `{}`)),
		finishes("never reached", 10),
	}}
	rec := &spyRecorder{}
	r := newRunnerWith(t, model.start(t), mustRuleSet(t, nil, nil, []string{"breaks"}), rec, breaks)
	e := newExecutor(t, def, r, engine.NewMemoryCheckpointer())
	if _, err := e.Start(context.Background(), "broken-1", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}

	if _, err := e.Run(context.Background(), "broken-1"); err == nil {
		t.Fatal("Run succeeded, want the node to fail on a tool that failed")
	} else if !strings.Contains(err.Error(), "the disk is on fire") {
		t.Errorf("error = %v, want the tool's own failure", err)
	}
	if spans := rec.all(); len(spans) != 1 {
		t.Errorf("recorded %d spans, want 1: an allowed call is traced whether or not its handler worked", len(spans))
	}
	if got := len(model.requests()); got != 1 {
		t.Errorf("the model was called %d times, want 1: a failed tool is not reported back for another try", got)
	}
}

// A model that names a tool the node did not declare fails the node even
// when the installation has that tool registered and the rules would allow
// it. The registry is wider than any one node's list, and the node's list
// is what bounds this agent: without the check, a node given uppercase
// could reach whatever else happens to be mounted.
func TestCallToARegisteredButUndeclaredToolFailsTheNode(t *testing.T) {
	const def = `
version: v1
name: agent-loop
entry: work

state:
  result: string
  sum:    integer

nodes:
  work:
    kind: agent
    model: smart
    prompt: Upper-case the word hello.
    tools: [uppercase]
    budget:
      tokens: 1000
`
	model := &scriptedModel{replies: []string{
		asksFor(50, call("c1", "add", `{"a":2,"b":3}`)),
		finishes("never reached", 10),
	}}
	rec := &spyRecorder{}
	e := newExecutor(t, def, newRunner(t, model.start(t), mustRuleSet(t, nil, nil, []string{"uppercase", "add"}), rec), engine.NewMemoryCheckpointer())
	if _, err := e.Start(context.Background(), "undeclared-1", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}

	final, err := e.Run(context.Background(), "undeclared-1")
	if err == nil {
		t.Fatalf("Run succeeded with status %v, want the node to fail on a tool it does not declare", final.Status)
	}
	if !strings.Contains(err.Error(), `"add"`) || !strings.Contains(err.Error(), "does not declare") {
		t.Errorf("error = %v, want it to say the node does not declare add", err)
	}
	if spans := rec.all(); len(spans) != 0 {
		t.Errorf("recorded %d spans, want none: the call never reached dispatch", len(spans))
	}
	if got := len(model.requests()); got != 1 {
		t.Errorf("the model was called %d times, want 1: the loop stopped rather than carrying on", got)
	}
	if got, want := model.requests()[0].toolNames(), []string{"uppercase"}; !reflect.DeepEqual(got, want) {
		t.Errorf("advertised tools = %v, want %v: add was never offered", got, want)
	}
}
