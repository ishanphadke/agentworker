package agents

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// askingRules allow uppercase and say nothing about add, so add falls to
// the engine's default Ask and parks the run mid-turn. That is the shape
// the whole park is about: a turn whose first call ran and whose second
// needs a person.
func askingRules(t *testing.T) permissions.RuleSet {
	t.Helper()
	return mustRuleSet(t, nil, nil, []string{"uppercase"})
}

// parkMidLoop runs the first half: a turn naming two tools, the first
// allowed and the second needing a person. It returns the checkpoint the
// run parked on, plus the span log of the process that parked.
func parkMidLoop(t *testing.T, threadID string, cp engine.Checkpointer) (*engine.Checkpoint, *spyRecorder) {
	t.Helper()
	model := &scriptedModel{replies: []string{
		asksFor(50, call("c1", "uppercase", `{"text":"hello"}`), call("c2", "add", `{"a":2,"b":3}`)),
	}}
	rec := &spyRecorder{}
	e := newExecutor(t, loopGraph, newRunner(t, model.start(t), askingRules(t), rec), cp)
	if _, err := e.Start(context.Background(), threadID, nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	parked, err := e.Run(context.Background(), threadID)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != engine.StatusAwaitingApproval {
		t.Fatalf("status = %v, want awaiting approval", parked.Status)
	}
	if len(model.requests()) != 1 {
		t.Fatalf("the model was called %d times before the park, want 1", len(model.requests()))
	}
	return parked, rec
}

// The park payload is the whole of what a resume has to work from, so this
// is what it has to contain: the conversation up to and including the turn
// that asked, what is left of that turn, the question internal/tools
// raised, the budget spent, and what the calls that already ran wrote.
//
// Anything missing here is something the second half would have to find in
// a Go field, which is the rule engine.Runner states and the bug
// agentworker-cb0 was.
func TestParkPayloadCarriesTheWholeLoop(t *testing.T) {
	parked, rec := parkMidLoop(t, "park-1", engine.NewMemoryCheckpointer())

	if parked.Node != "work" {
		t.Errorf("parked on node %q, want work", parked.Node)
	}
	if parked.ParkSurface != "2+3" {
		t.Errorf("ParkSurface = %q, want the surface the rules were matched against", parked.ParkSurface)
	}

	var p Park
	if err := json.Unmarshal(parked.ParkPayload, &p); err != nil {
		t.Fatalf("decoding the park payload: %v", err)
	}

	if got, want := roles(p.Conversation), []string{models.RoleUser, models.RoleAssistant, models.RoleTool}; !reflect.DeepEqual(got, want) {
		t.Errorf("parked conversation = %v, want the prompt, the turn that asked, and the result of the call that ran", got)
	}
	if got := p.Conversation[1].ToolCalls; len(got) != 2 {
		t.Errorf("the parked assistant turn carries %d calls, want both: a provider rejects results for calls it was never shown", len(got))
	}
	if got := p.Conversation[2].ToolCallID; got != "c1" {
		t.Errorf("the parked tool result answers %q, want c1", got)
	}

	if len(p.Pending) != 1 || p.Pending[0].Name != "add" || p.Pending[0].ID != "c2" {
		t.Fatalf("Pending = %+v, want the one call the ask was raised for", p.Pending)
	}
	if got, want := p.Pending[0].Arguments, map[string]any{"a": float64(2), "b": float64(3)}; !reflect.DeepEqual(got, want) {
		t.Errorf("pending arguments = %#v, want %#v", got, want)
	}
	if p.Ask.Tool != "add" || p.Ask.Surface != "2+3" {
		t.Errorf("Ask = %+v, want the question internal/tools raised", p.Ask)
	}
	if p.Spent != 50 {
		t.Errorf("Spent = %d, want 50: a run parked overnight must not come back with a fresh budget", p.Spent)
	}
	wantOutputs := map[string][]any{"result": {"HELLO"}}
	if !reflect.DeepEqual(p.Outputs, wantOutputs) {
		t.Errorf("Outputs = %#v, want %#v: what the call that already ran produced", p.Outputs, wantOutputs)
	}

	if spans := rec.all(); len(spans) != 1 || spans[0].Verdict != permissions.VerdictAllow {
		t.Errorf("spans before the park = %+v, want only the allowed call: an ask has no outcome to record yet", spans)
	}
}

// The park/resume proof across a simulated process boundary. The second
// half is built from nothing but the checkpoint store: a new Runner, a new
// tool registry, a new dispatcher, a new span log and a new model server,
// none of which has ever seen the first half.
//
// If any part of the loop lived in a Go field between the two, this is
// where it would be missing. The evidence that it did not: the resumed
// loop replays the whole conversation to a model server that never sent
// any of it, the write from before the park still lands, and the ask span
// is recorded by the process that finished rather than the one that asked.
func TestResumeFromThePayloadAloneInAFreshProcess(t *testing.T) {
	cp := engine.NewMemoryCheckpointer()
	parked, first := parkMidLoop(t, "park-2", cp)

	// Everything below is the second process. Nothing from the first is
	// reachable from it but the checkpoint store.
	model := &scriptedModel{replies: []string{finishes("Done: HELLO and 5.", 20)}}
	second := &spyRecorder{}
	e := newExecutor(t, loopGraph, newRunner(t, model.start(t), askingRules(t), second), cp)

	if _, err := e.Approve(context.Background(), "park-2", parked.Seq, tools.RouteApprove, nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	final, err := e.Run(context.Background(), "park-2")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded (stopped at node %q)", final.Status, final.Node)
	}

	if result, _ := final.State.Get("result"); result != "HELLO" {
		t.Errorf("result = %#v, want HELLO: the write from before the park did not survive it", result)
	}
	if sum, _ := final.State.Get("sum"); sum != 5 {
		t.Errorf("sum = %#v, want 5: the approved call did not run", sum)
	}

	reqs := model.requests()
	if len(reqs) != 1 {
		t.Fatalf("the second process called the model %d times, want 1", len(reqs))
	}
	if got, want := reqs[0].roles(), []string{models.RoleUser, models.RoleAssistant, models.RoleTool, models.RoleTool}; !reflect.DeepEqual(got, want) {
		t.Fatalf("resumed conversation = %v, want the whole of it rebuilt from the payload", got)
	}
	if got := reqs[0].Messages[0].Content; !strings.Contains(got, "Upper-case") {
		t.Errorf("the resumed conversation starts %q, want the node's prompt", got)
	}
	if got := reqs[0].Messages[1].ToolCalls; len(got) != 2 || got[0].ID != "c1" || got[1].ID != "c2" {
		t.Errorf("the resumed assistant turn = %+v, want both calls quoted back", got)
	}
	if got := reqs[0].Messages[1].ToolCalls[1].Function.Arguments; !strings.Contains(got, `"a":2`) {
		t.Errorf("the resumed call's arguments = %q, want the ones the model sent", got)
	}
	results := reqs[0].toolResults()
	if !strings.Contains(results["c1"], "HELLO") || !strings.Contains(results["c2"], "5") {
		t.Errorf("resumed tool results = %v, want both calls answered", results)
	}

	// The one span the wait produced belongs to the process that finished
	// the call, since that is the first moment an outcome exists.
	if got := len(first.all()); got != 1 {
		t.Errorf("the parking process recorded %d spans, want only the allowed call", got)
	}
	spans := second.all()
	if len(spans) != 1 {
		t.Fatalf("the resuming process recorded %d spans, want the answered ask: %+v", len(spans), spans)
	}
	span := spans[0]
	if span.SessionID != "park-2" || span.Tool != "add" || span.Surface != "2+3" {
		t.Errorf("span = %s %q(%q), want park-2 add(2+3)", span.SessionID, span.Tool, span.Surface)
	}
	if span.Verdict != permissions.VerdictAsk {
		t.Errorf("span.Verdict = %v, want ask", span.Verdict)
	}
	if span.Ask == nil || !span.Ask.Approved {
		t.Errorf("span.Ask = %+v, want an approved outcome", span.Ask)
	}
	if span.Rule != nil {
		t.Errorf("span.Rule = %v, want nil: no configured rule matched and the default ask applied", span.Rule)
	}
}

// Denying at the inbox refuses the call and the loop carries on with the
// refusal in its conversation, the same as a call the rules denied
// outright. The person's answer is what the span records.
func TestResumeWithADenialRefusesTheCall(t *testing.T) {
	cp := engine.NewMemoryCheckpointer()
	parked, _ := parkMidLoop(t, "park-3", cp)

	model := &scriptedModel{replies: []string{finishes("I was not allowed to add.", 20)}}
	rec := &spyRecorder{}
	e := newExecutor(t, loopGraph, newRunner(t, model.start(t), askingRules(t), rec), cp)

	if _, err := e.Approve(context.Background(), "park-3", parked.Seq, tools.RouteDeny, nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	final, err := e.Run(context.Background(), "park-3")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}
	if sum, _ := final.State.Get("sum"); sum != 0 {
		t.Errorf("sum = %#v, want 0: the denied call's handler ran", sum)
	}
	if result, _ := final.State.Get("result"); result != "HELLO" {
		t.Errorf("result = %#v, want HELLO: the allowed call's write is not lost by the denial", result)
	}

	if got := model.requests()[0].toolResults()["c2"]; !strings.Contains(got, "denied") {
		t.Errorf("the model was told %q about the denied call, want the denial", got)
	}

	spans := rec.all()
	if len(spans) != 1 {
		t.Fatalf("recorded %d spans, want the answered ask", len(spans))
	}
	if spans[0].Verdict != permissions.VerdictAsk {
		t.Errorf("verdict = %v, want ask", spans[0].Verdict)
	}
	if spans[0].Ask == nil || spans[0].Ask.Approved {
		t.Errorf("span.Ask = %+v, want a refused outcome", spans[0].Ask)
	}
}

// An approval cannot be spent on a call other than the one it was raised
// for. internal/tools' Finish enforces that, and the check works from here
// because the loop hands back the Ask it parked with rather than one
// rebuilt at resume.
func TestApprovalCannotBeSpentOnAnotherCall(t *testing.T) {
	r := newRunner(t, "", askingRules(t), &spyRecorder{})
	n := &engine.Node{ID: "work", Kind: engine.KindAgent, Agent: &engine.AgentNode{
		Model: "smart", Prompt: "go", Tools: []string{"add"}, Budget: engine.Budget{Tokens: 100},
	}}
	payload, err := json.Marshal(Park{
		Conversation: []models.Message{{Role: models.RoleUser, Content: "go"}},
		Pending:      []models.ToolCall{{ID: "c9", Name: "add", Arguments: map[string]any{"a": 9.0, "b": 9.0}}},
		Ask:          tools.Ask{Tool: "add", Surface: "2+3"},
	})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	_, err = r.Resume(context.Background(), n, nil, engine.Answer{Node: "work", Route: tools.RouteApprove, Payload: payload})
	if err == nil {
		t.Fatal("Resume succeeded, want the mismatched surface refused")
	}
	if !strings.Contains(err.Error(), "the ask was raised for") {
		t.Errorf("error = %v, want internal/tools' own mismatch refusal", err)
	}
}

// The whole park travels as bytes, which is what makes it answerable by a
// later process. A Park that will not encode would stop the run for a
// person whose answer nothing could act on, so this pins the round trip
// itself.
func TestParkRoundTripsThroughJSON(t *testing.T) {
	want := Park{
		Conversation: []models.Message{
			{Role: models.RoleUser, Content: "go"},
			{Role: models.RoleAssistant, ToolCalls: []models.ToolCall{{ID: "c1", Name: "add", Arguments: map[string]any{"a": 2.0}}}},
			{Role: models.RoleTool, ToolCallID: "c1", Content: `{"sum":2}`},
		},
		Pending: []models.ToolCall{{ID: "c2", Name: "uppercase", Arguments: map[string]any{"text": "hi"}}},
		Ask:     tools.Ask{Tool: "uppercase", Surface: "hi", Rule: "uppercase(h*)"},
		Spent:   77,
		Outputs: map[string][]any{"result": {"HI", "HO"}},
	}
	encoded, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var got Park
	if err := json.Unmarshal(encoded, &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("round trip lost something:\n got %+v\nwant %+v", got, want)
	}
}

func roles(conv []models.Message) []string {
	out := make([]string, 0, len(conv))
	for _, m := range conv {
		out = append(out, m.Role)
	}
	return out
}
