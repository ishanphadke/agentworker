package agents

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// runLocal is runPicky with a Local profile, transcribed so a test can see
// that a correction was recorded.
func runLocal(t *testing.T, replies []string) (*engine.Checkpoint, error, *scriptedModel, *spyRecorder, string) {
	t.Helper()
	model := &scriptedModel{replies: replies}
	rec := &spyRecorder{}
	r := newRunnerWith(t, model.start(t), mustRuleSet(t, nil, nil, []string{"picky"}), rec, picky(), tools.Add)
	r.Models.Local = &models.Local{}
	r.Transcripts = t.TempDir()
	e := newExecutor(t, pickyGraph, r, engine.NewMemoryCheckpointer())
	if _, err := e.Start(context.Background(), "local", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	final, err := e.Run(context.Background(), "local")
	transcript, _ := os.ReadFile(filepath.Join(r.Transcripts, "local.jsonl"))
	return final, err, model, rec, string(transcript)
}

// Each of these ends the node without a profile, which the tests beside the
// loop hold. With one, the model is told and gets to correct itself, and
// only the corrected call runs.
func TestALocalModelsMistakeIsExplainedAndCorrected(t *testing.T) {
	good := asksFor(10, call("ok", "picky", `{"word":"hello"}`))
	for name, tt := range map[string]struct {
		bad  string
		told string
	}{
		"broken arguments":         {asksFor(10, call("c1", "picky", `{"word":`)), "could not be read"},
		"call signalled, not sent": {emptyReply("tool_calls", "", 10), "could not be read"},
		"undeclared tool":          {asksFor(10, call("c1", "shell", `{"cmd":"rm -rf /"}`)), `no tool named \"shell\"`},
		"registered, undeclared":   {asksFor(10, call("c1", "add", `{"a":2,"b":3}`)), `no tool named \"add\"`},
		"call written as text":     {finishes(`<tool_call>{"name":"picky","arguments":{"word":"bad"}}</tool_call>`, 10), "wrote a tool call as text"},
		"call written as JSON":     {finishes("```json\n{\"name\":\"picky\",\"arguments\":{\"word\":\"bad\"}}\n```", 10), "wrote a tool call as text"},
		"answer cut off":           {finishesWith("The word is", "length", 10), "cut off"},
		"thinking cut off":         {emptyReply("length", `"reasoning":"hmm"`, 10), "length limit"},
		"nothing at all":           {emptyReply("stop", "", 10), "no answer and no tool call"},
	} {
		t.Run(name, func(t *testing.T) {
			final, err, model, rec, transcript := runLocal(t, []string{tt.bad, good, finishes("done", 10)})
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if final.Status != engine.StatusSucceeded {
				t.Fatalf("status = %v, want succeeded", final.Status)
			}
			if got := len(model.requests()); got != 3 {
				t.Errorf("the model was called %d times, want 3", got)
			}
			spans := rec.all()
			if len(spans) != 1 || spans[0].Surface != "hello" {
				t.Errorf("spans = %+v, want only the corrected call: the mistake must not run", spans)
			}
			if !strings.Contains(transcript, tt.told) {
				t.Errorf("transcript does not hold %q, what the model was told:\n%s", tt.told, transcript)
			}
			if !strings.Contains(transcript, `"reprompted":true`) && !strings.Contains(transcript, `"fed_back":true`) {
				t.Errorf("transcript does not record the correction:\n%s", transcript)
			}
		})
	}
}

// Recovery is bounded: a model that never improves stops at the same cap
// every other run of failures does.
func TestALocalModelThatNeverImprovesStillStops(t *testing.T) {
	for name, bad := range map[string]string{
		"undeclared tool": asksFor(10, call("c1", "shell", `{}`)),
		"call as text":    finishes(`<tool_call>{}</tool_call>`, 10),
		"unreadable call": asksFor(10, call("c1", "picky", `{"word":`)),
		"empty":           emptyReply("stop", "", 10),
	} {
		t.Run(name, func(t *testing.T) {
			_, err, model, rec, _ := runLocal(t, []string{bad, bad, bad, bad, bad, bad})
			var capped *ErrorCapError
			if !errors.As(err, &capped) {
				t.Fatalf("err = %v, want an *ErrorCapError", err)
			}
			if got, want := len(model.requests()), engine.DefaultMaxConsecutiveErrors+1; got != want {
				t.Errorf("the model was called %d times, want %d", got, want)
			}
			if got := len(rec.all()); got != 0 {
				t.Errorf("%d calls were dispatched, want none", got)
			}
		})
	}
}

// A choice made badly is asked for again, and a call sent beside finish is
// answered but never run.
func TestALocalModelsBadFinishIsAskedForAgain(t *testing.T) {
	for name, bad := range map[string]string{
		"undeclared route":  asksFor(10, call("c1", "finish", `{"route":"sideways"}`)),
		"beside other work": asksFor(10, call("c1", "uppercase", `{"text":"hi"}`), call("c2", "finish", `{"route":"left"}`)),
		"prose instead":     finishes("I think it is the left one.", 10),
	} {
		t.Run(name, func(t *testing.T) {
			model := &scriptedModel{replies: []string{bad, asksFor(10, call("c3", "finish", `{"route":"right"}`))}}
			rec := &spyRecorder{}
			agent := newRunner(t, model.start(t), mustRuleSet(t, nil, nil, []string{"uppercase"}), rec)
			agent.Models.Local = &models.Local{}
			g, err := engine.Load([]byte(choiceGraph), nil)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			stubs := &stubRunner{}
			e := &engine.Executor{Graph: g, Runner: engine.NewRegistry().Register(engine.KindAgent, agent).Register(engine.KindFunction, stubs), Checkpointer: engine.NewMemoryCheckpointer()}
			if _, err := e.Start(context.Background(), "finish", nil); err != nil {
				t.Fatalf("Start: %v", err)
			}
			if _, err := e.Run(context.Background(), "finish"); err != nil {
				t.Fatalf("Run: %v", err)
			}
			if got := stubs.nodes(); len(got) != 1 || got[0] != "r" {
				t.Errorf("nodes after the agent = %v, want [r]", got)
			}
			if got := len(rec.all()); got != 0 {
				t.Errorf("%d calls were dispatched, want none", got)
			}
			second := model.requests()[1]
			if results := second.toolResults(); name == "beside other work" && len(results) != 2 {
				t.Errorf("tool results = %v, want an answer to both calls", results)
			}
		})
	}
}
