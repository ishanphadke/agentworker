package agents

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// picky is a tool that refuses the arguments it will not take the way a
// tool is meant to, and fails at its own work the way anything else
// does, so one test can hold both sides of the split against each other.
// word:"" is the model calling wrongly. word:"boom" is the tool's world
// falling over.
func picky() tools.Tool {
	return tools.Tool{
		Name:        "picky",
		Description: "Records a word.",
		Channels:    []string{"result"},
		Parameters: map[string]any{
			"type":       "object",
			"properties": map[string]any{"word": map[string]any{"type": "string"}},
			"required":   []any{"word"},
		},
		Surface: func(args map[string]any) string { word, _ := args["word"].(string); return word },
		Handler: func(ctx context.Context, args map[string]any) (engine.Writes, error) {
			word, _ := args["word"].(string)
			switch word {
			case "":
				return nil, tools.Invalidf("picky needs a word")
			case "boom":
				return nil, errors.New("the store is unreachable")
			}
			return engine.Writes{"result": word}, nil
		},
	}
}

const pickyGraph = `
version: v1
name: picky-loop
entry: work

state:
  result: string

nodes:
  work:
    kind: agent
    model: smart
    prompt: Record a word.
    tools: [picky]
    outputs:
      result: result
    budget:
      tokens: 1000
`

// runPicky is one loop over the picky tool: the same arrangement runLoop
// makes, over a graph whose one tool is the one under test.
func runPicky(t *testing.T, threadID string, replies []string, registered ...tools.Tool) (*engine.Checkpoint, error, *scriptedModel, *spyRecorder) {
	t.Helper()
	return runPickyGraph(t, pickyGraph, threadID, replies, registered...)
}

// runPickyGraph is runPicky over a graph of the caller's, for the tests
// that set the node's fields differently.
func runPickyGraph(t *testing.T, def, threadID string, replies []string, registered ...tools.Tool) (*engine.Checkpoint, error, *scriptedModel, *spyRecorder) {
	t.Helper()
	if len(registered) == 0 {
		registered = []tools.Tool{picky()}
	}
	model := &scriptedModel{replies: replies}
	rec := &spyRecorder{}
	r := newRunnerWith(t, model.start(t), mustRuleSet(t, nil, nil, []string{"picky"}), rec, registered...)
	e := newExecutor(t, def, r, engine.NewMemoryCheckpointer())
	if _, err := e.Start(context.Background(), threadID, nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	final, err := e.Run(context.Background(), threadID)
	return final, err, model, rec
}

// A handler that refuses the call's arguments is the model calling
// wrongly, and the model is the only thing that can fix it, so the
// refusal comes back as that call's result exactly as a scoped deny
// does and the loop carries on. Before this a single malformed call
// failed the whole node and threw away everything the loop had already
// done, which is what an unattended pass over argument-validating tools
// could not survive.
func TestLoopTellsTheModelWhichArgumentsAToolWillNotTake(t *testing.T) {
	final, err, model, rec := runPicky(t, "invalid", []string{
		asksFor(10, call("c1", "picky", `{}`)),
		asksFor(10, call("c2", "picky", `{"word":"hello"}`)),
		finishes("done", 10),
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded: a correctable call must not fail the node", final.Status)
	}
	if got, _ := final.State.Get("result"); got != "hello" {
		t.Errorf("result = %v, want the corrected call's write to survive the refused one", got)
	}

	reqs := model.requests()
	if len(reqs) != 3 {
		t.Fatalf("the model was called %d times, want 3: refused, corrected, finished", len(reqs))
	}
	told := reqs[1].toolResults()["c1"]
	if !strings.Contains(told, "picky needs a word") {
		t.Errorf("the model was told %q, want the tool's own reason", told)
	}
	if !strings.Contains(told, "picky") {
		t.Errorf("the model was told %q, want the tool named so it knows which call failed", told)
	}

	// Permissions allowed the call and the tool turned it down. The
	// span has to say so, or the advisor reads a tool's own refusal as a
	// rule refusing it.
	spans := rec.all()
	if len(spans) != 2 {
		t.Fatalf("recorded %d spans, want one per call: %+v", len(spans), spans)
	}
	if spans[0].Verdict != permissions.VerdictAllow || spans[0].Outcome != observability.OutcomeFailed {
		t.Errorf("span 0 = %v/%v, want allow with a failed outcome", spans[0].Verdict, spans[0].Outcome)
	}
	if spans[1].Outcome != observability.OutcomeRan {
		t.Errorf("span 1 outcome = %v, want ran", spans[1].Outcome)
	}
}

// Everything that is not the model's doing still fails the node. A
// handler that failed at its own work says nothing about the arguments,
// and a loop invited to call again would pay for the same failure on
// every attempt its budget allowed, which is the argument
// tools.TimeoutError already makes for itself.
func TestLoopStillFailsOnAToolThatFailedAtItsOwnWork(t *testing.T) {
	_, err, model, _ := runPicky(t, "fatal", []string{
		asksFor(10, call("c1", "picky", `{"word":"boom"}`)),
		finishes("done", 10),
	})
	if err == nil {
		t.Fatal("Run succeeded, want the node failed by a handler error that is not about the arguments")
	}
	if !strings.Contains(err.Error(), "the store is unreachable") {
		t.Errorf("error = %v, want the handler's own failure", err)
	}
	var invalid *tools.ArgumentError
	if errors.As(err, &invalid) {
		t.Errorf("error = %v, want it not to read as a bad argument", err)
	}
	if got := len(model.requests()); got != 1 {
		t.Errorf("the model was called %d times, want 1: the node failed rather than asking again", got)
	}
}

// A span that could not be recorded is the one thing no loop may carry
// on from, whatever the call did, so a recorder failing on a call whose
// arguments were bad still fails the node rather than being reported to
// the model.
func TestLoopStillFailsWhenTheRecorderFails(t *testing.T) {
	model := &scriptedModel{replies: []string{
		asksFor(10, call("c1", "picky", `{}`)),
		finishes("done", 10),
	}}
	r := newRunnerWith(t, model.start(t), mustRuleSet(t, nil, nil, []string{"picky"}), brokenRecorder{}, picky())
	e := newExecutor(t, pickyGraph, r, engine.NewMemoryCheckpointer())
	if _, err := e.Start(context.Background(), "recorder", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	_, err := e.Run(context.Background(), "recorder")
	if err == nil || !strings.Contains(err.Error(), "recording span") {
		t.Fatalf("Run err = %v, want the node failed by the recorder", err)
	}
}

// brokenRecorder is a span store that will not accept anything.
type brokenRecorder struct{}

func (brokenRecorder) Record(ctx context.Context, span observability.Span) (observability.Span, error) {
	return observability.Span{}, errors.New("the span store is closed")
}

// The node's budget still bounds corrections when its cap on consecutive
// failures is set higher than the budget will reach. A model that never
// gets the arguments right spends the budget and the node fails with a
// *BudgetError rather than going round forever.
func TestAModelThatNeverGetsTheArgumentsRightRunsOutOfBudget(t *testing.T) {
	replies := make([]string, 0, 40)
	for i := 0; i < 40; i++ {
		replies = append(replies, asksFor(100, call(fmt.Sprintf("c%d", i), "picky", `{}`)))
	}
	def := strings.Replace(pickyGraph, "    budget:", "    max_consecutive_errors: 100\n    budget:", 1)
	_, err, model, _ := runPickyGraph(t, def, "forever", replies)
	var budget *BudgetError
	if !errors.As(err, &budget) {
		t.Fatalf("Run err = %v, want a *BudgetError", err)
	}
	if got := len(model.requests()); got == 0 || got >= 40 {
		t.Errorf("the model was called %d times, want the budget to have stopped it well short of 40", got)
	}
}
