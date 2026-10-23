package agents

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/mcp"
	"github.com/ishanphadke/agentworker/internal/mcp/mcptest"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// withCap sets max_consecutive_errors on the one agent node of def.
func withCap(def string, limit int) string {
	return strings.Replace(def, "    budget:", fmt.Sprintf("    max_consecutive_errors: %d\n    budget:", limit), 1)
}

// emptyReply is a turn with no content and no tool call. extra is spliced
// into the message object, for the reasoning field a server sends.
func emptyReply(finish, extra string, cost int) string {
	if extra != "" {
		extra = "," + extra
	}
	return fmt.Sprintf(`{"choices":[{"message":{"content":""%s},"finish_reason":%q}],%s}`, extra, finish, usage(cost))
}

// finishesWith is finishes with the server's reason for stopping.
func finishesWith(content, finish string, cost int) string {
	return fmt.Sprintf(`{"choices":[{"message":{"content":%q},"finish_reason":%q}],%s}`, content, finish, usage(cost))
}

// mountFake mounts this test binary as the fake MCP server.
func mountFake(t *testing.T) *mcp.Mounts {
	t.Helper()
	m, err := mcp.Mount(context.Background(), mcp.Config{Servers: map[string]mcp.Server{
		"fake": {Command: os.Args[0], Args: []string{mcptest.Arg}},
	}}, nil, io.Discard)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { m.Close() })
	return m
}

const mcpGraph = `
version: v1
name: mcp-loop
entry: work

state:
  fake_echo: string

nodes:
  work:
    kind: agent
    model: smart
    prompt: Write the file.
    tools: [fake_fail, fake_echo]
    outputs:
      fake_echo: fake_echo
    budget:
      tokens: 1000
`

// runMCP runs mcpGraph over the given mounted tools.
func runMCP(t *testing.T, threadID string, mounted []tools.Tool, replies []string) (*engine.Checkpoint, error, *scriptedModel) {
	t.Helper()
	model := &scriptedModel{replies: replies}
	r := newRunnerWith(t, model.start(t), mustRuleSet(t, nil, nil, []string{mcptest.Fail, mcptest.Echo}), &spyRecorder{}, mounted...)
	e := newExecutor(t, mcpGraph, r, engine.NewMemoryCheckpointer())
	if _, err := e.Start(context.Background(), threadID, nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	final, err := e.Run(context.Background(), threadID)
	return final, err, model
}

// The trial's failure (#128, finding 1). An MCP server answered a call
// with isError and text naming the exact fix, and the node died instead
// of the model reading it. Now the text is the call's result, the model
// makes the corrected call, and the node finishes.
func TestAnMCPToolErrorReachesTheModelAndItsCorrectionRuns(t *testing.T) {
	m := mountFake(t)
	fix := "File exists. Retry with an explicit mode: 'append' or 'rewrite'"
	final, err, model := runMCP(t, "mcp-iserror", m.Tools(), []string{
		asksFor(10, call("c1", mcptest.Fail, fmt.Sprintf(`{"text":%q}`, fix))),
		asksFor(10, call("c2", mcptest.Echo, `{"text":"rewrite"}`)),
		finishes("done", 10),
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}
	if got, _ := final.State.Get(mcptest.Echo); got != "echo: rewrite" {
		t.Errorf("%s = %v, want the corrected call's result", mcptest.Echo, got)
	}
	reqs := model.requests()
	if len(reqs) != 3 {
		t.Fatalf("the model was called %d times, want 3", len(reqs))
	}
	if told := reqs[1].toolResults()["c1"]; !strings.Contains(told, fix) {
		t.Errorf("the model was told %q, want the server's own text", told)
	}
}

// A transport failure is nothing the model can fix: the server is gone.
// The node fails on it rather than showing it to the model.
func TestAnMCPTransportFailureStillFailsTheNode(t *testing.T) {
	m := mountFake(t)
	mounted := m.Tools()
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	_, err, model := runMCP(t, "mcp-transport", mounted, []string{
		asksFor(10, call("c1", mcptest.Echo, `{"text":"hi"}`)),
		finishes("done", 10),
	})
	if err == nil {
		t.Fatal("Run succeeded, want the node failed by a server that is gone")
	}
	var capped *ErrorCapError
	var invalid *tools.ArgumentError
	if errors.As(err, &capped) || errors.As(err, &invalid) {
		t.Errorf("err = %v, want a plain failure, not one the model was offered", err)
	}
	if got := len(model.requests()); got != 1 {
		t.Errorf("the model was called %d times, want 1", got)
	}
}

// An abandoned call is not an invitation to make it again, so a timeout
// still fails the node rather than being shown to the model.
func TestATimedOutCallStillFailsTheNode(t *testing.T) {
	slow := picky()
	slow.Timeout = 10 * time.Millisecond
	slow.Handler = func(ctx context.Context, args map[string]any) (engine.Writes, error) {
		<-ctx.Done()
		time.Sleep(50 * time.Millisecond)
		return nil, nil
	}
	_, err, model, _ := runPicky(t, "timeout", []string{
		asksFor(10, call("c1", "picky", `{"word":"hello"}`)),
		finishes("done", 10),
	}, slow)
	var timedOut *tools.TimeoutError
	var capped *ErrorCapError
	if !errors.As(err, &timedOut) || errors.As(err, &capped) {
		t.Fatalf("Run err = %v, want the node failed by the timeout itself", err)
	}
	if got := len(model.requests()); got != 1 {
		t.Errorf("the model was called %d times, want 1", got)
	}
}

// A model that keeps failing is stopped by the cap, not the budget: the
// default allows three failures in a row to be shown to the model and
// fails the node on the fourth, naming the cap and that failure.
func TestTheConsecutiveErrorCapFailsTheNode(t *testing.T) {
	replies := make([]string, 0, 6)
	for i := 0; i < 6; i++ {
		replies = append(replies, asksFor(10, call(fmt.Sprintf("c%d", i), "picky", `{}`)))
	}
	_, err, model, _ := runPicky(t, "cap", replies)
	var capped *ErrorCapError
	if !errors.As(err, &capped) {
		t.Fatalf("Run err = %v, want an *ErrorCapError", err)
	}
	if capped.Cap != engine.DefaultMaxConsecutiveErrors || capped.Node != "work" {
		t.Errorf("ErrorCapError = %+v, want node work and the default cap", capped)
	}
	var invalid *tools.ArgumentError
	if !errors.As(err, &invalid) {
		t.Errorf("err = %v, want it to unwrap to the last failure", err)
	}
	for _, want := range []string{"max_consecutive_errors of 3", "picky needs a word"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("err = %q, want it to say %q", err, want)
		}
	}
	if got := len(model.requests()); got != 4 {
		t.Errorf("the model was called %d times, want 4: three corrections offered, the fourth failure fatal", got)
	}
}

// Consecutive, not total. A success between two runs of failures resets
// the count, so a model that recovers and later fails at something else
// is not penalised for the first run.
func TestASuccessResetsTheConsecutiveErrorCount(t *testing.T) {
	final, err, model, _ := runPicky(t, "reset", []string{
		asksFor(10, call("c1", "picky", `{}`)),
		asksFor(10, call("c2", "picky", `{}`)),
		asksFor(10, call("c3", "picky", `{}`)),
		asksFor(10, call("c4", "picky", `{"word":"hello"}`)),
		asksFor(10, call("c5", "picky", `{}`)),
		asksFor(10, call("c6", "picky", `{}`)),
		asksFor(10, call("c7", "picky", `{}`)),
		finishes("done", 10),
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}
	if got := len(model.requests()); got != 8 {
		t.Errorf("the model was called %d times, want 8", got)
	}
}

// The reset is per turn, not once per run: after a success, more failed
// turns in a row than the cap allows still fail the node.
func TestTheCapStillAppliesAfterASuccess(t *testing.T) {
	_, err, model, _ := runPicky(t, "reset-then-cap", []string{
		asksFor(10, call("c1", "picky", `{"word":"hello"}`)),
		asksFor(10, call("c2", "picky", `{}`)),
		asksFor(10, call("c3", "picky", `{}`)),
		asksFor(10, call("c4", "picky", `{}`)),
		asksFor(10, call("c5", "picky", `{}`)),
		finishes("never reached", 10),
	})
	var capped *ErrorCapError
	if !errors.As(err, &capped) {
		t.Fatalf("Run err = %v, want an *ErrorCapError: four failed turns after the success", err)
	}
	if got := len(model.requests()); got != 5 {
		t.Errorf("the model was called %d times, want 5", got)
	}
}

// A capped stop is said so in the transcript. The capping turn's failures
// were fed back like any other, and the turn_failed line after them is
// what says the cap ended the node and the model was not called again.
func TestTheTranscriptSaysTheCapEndedTheNode(t *testing.T) {
	dir := t.TempDir()
	replies := make([]string, 0, 5)
	for i := 0; i < 5; i++ {
		replies = append(replies, asksFor(10, call(fmt.Sprintf("c%d", i), "picky", `{}`)))
	}
	var capped *ErrorCapError
	if err := runPickyTranscribed(t, dir, "tx-cap", replies); !errors.As(err, &capped) {
		t.Fatalf("Run err = %v, want an *ErrorCapError", err)
	}
	lines := readLines(t, filepath.Join(dir, "tx-cap.jsonl"))
	last := lines[len(lines)-1]
	if last.Event != eventTurnFailed || last.Reprompted || !strings.Contains(last.Error, "max_consecutive_errors of 3") {
		t.Fatalf("last line = %+v, want a turn_failed naming the cap", last)
	}
	if prev := lines[len(lines)-2]; prev.Role != models.RoleTool || prev.ToolCallID != "c3" {
		t.Errorf("line before the cap = %+v, want c3's fed-back result", prev)
	}
}

// The node's own cap replaces the default.
func TestANodeSetsItsOwnErrorCap(t *testing.T) {
	_, err, model, _ := runPickyGraph(t, withCap(pickyGraph, 1), "own-cap", []string{
		asksFor(10, call("c1", "picky", `{}`)),
		asksFor(10, call("c2", "picky", `{}`)),
		finishes("done", 10),
	})
	var capped *ErrorCapError
	if !errors.As(err, &capped) || capped.Cap != 1 {
		t.Fatalf("Run err = %v, want an *ErrorCapError with cap 1", err)
	}
	if got := len(model.requests()); got != 2 {
		t.Errorf("the model was called %d times, want 2", got)
	}
}

// Denials and argument errors count toward the one counter.
func TestDenialsAndArgumentErrorsShareTheCount(t *testing.T) {
	model := &scriptedModel{replies: []string{
		asksFor(10, call("c1", "picky", `{"word":"nope"}`)),
		asksFor(10, call("c2", "picky", `{}`)),
		asksFor(10, call("c3", "picky", `{"word":"nope"}`)),
		asksFor(10, call("c4", "picky", `{}`)),
		finishes("done", 10),
	}}
	r := newRunnerWith(t, model.start(t), mustRuleSet(t, []string{"picky(nope)"}, nil, []string{"picky"}), &spyRecorder{}, picky())
	e := newExecutor(t, pickyGraph, r, engine.NewMemoryCheckpointer())
	if _, err := e.Start(context.Background(), "mixed", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	_, err := e.Run(context.Background(), "mixed")
	var capped *ErrorCapError
	if !errors.As(err, &capped) {
		t.Fatalf("Run err = %v, want an *ErrorCapError", err)
	}
	if got := len(model.requests()); got != 4 {
		t.Errorf("the model was called %d times, want 4", got)
	}
}

// parkThenResume runs loopGraph with cap 1 until it parks, then resumes it
// in a fresh process with the given route and the second model's replies.
// uppercase(bad) is denied, other uppercase calls run, and add asks.
func parkThenResume(t *testing.T, thread string, first, second []string, route string) (*engine.Checkpoint, error) {
	t.Helper()
	cp := engine.NewMemoryCheckpointer()
	rules := mustRuleSet(t, []string{"uppercase(bad)"}, nil, []string{"uppercase"})
	def := withCap(loopGraph, 1)

	m1 := &scriptedModel{replies: first}
	e := newExecutor(t, def, newRunner(t, m1.start(t), rules, &spyRecorder{}), cp)
	if _, err := e.Start(context.Background(), thread, nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	parked, err := e.Run(context.Background(), thread)
	if err != nil || parked.Status != engine.StatusAwaitingApproval {
		t.Fatalf("Run: %v (status %v), want a park on add", err, parked.Status)
	}

	m2 := &scriptedModel{replies: second}
	e2 := newExecutor(t, def, newRunner(t, m2.start(t), rules, &spyRecorder{}), cp)
	if _, err := e2.Approve(context.Background(), thread, parked.Seq, route, nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	return e2.Run(context.Background(), thread)
}

// The count survives a park. A turn that failed before the park and a
// turn the person's denial finished as failed are two in a row, so a run
// cannot reset its count by waiting for a person.
func TestTheErrorCountSurvivesAPark(t *testing.T) {
	_, err := parkThenResume(t, "park-count", []string{
		asksFor(10, call("c1", "uppercase", `{"text":"bad"}`)),
		asksFor(10, call("c2", "uppercase", `{"text":"bad"}`), call("c3", "add", `{"a":2,"b":3}`)),
	}, []string{finishes("never reached", 10)}, tools.RouteDeny)
	var capped *ErrorCapError
	if !errors.As(err, &capped) {
		t.Fatalf("Run err = %v, want an *ErrorCapError: one failed turn before the park, a second finished by the denial", err)
	}
}

// What a turn did before it parked survives the park too. A call that
// succeeded before the ask makes the turn a success however the person
// answers, so the count resets.
func TestACallThatSucceededBeforeAParkStillResetsTheCount(t *testing.T) {
	final, err := parkThenResume(t, "park-turn", []string{
		asksFor(10, call("c1", "uppercase", `{"text":"bad"}`)),
		asksFor(10, call("c2", "uppercase", `{"text":"hello"}`), call("c3", "add", `{"a":2,"b":3}`)),
	}, []string{
		asksFor(10, call("c4", "uppercase", `{"text":"bad"}`)),
		finishes("done", 10),
	}, tools.RouteDeny)
	if err != nil || final.Status != engine.StatusSucceeded {
		t.Fatalf("Run: %v, want success: the parked turn had a call succeed, so it reset the count", err)
	}
}

// The review's case. One turn of four parallel calls that all fail is one
// mistake: every error is shown to the model together, it is one failed
// turn, and the corrected call that follows runs. While the cap counted
// calls, this failed the node before the model saw any of the four.
func TestParallelFailuresInOneTurnAreOneStrike(t *testing.T) {
	final, err, model, _ := runPicky(t, "parallel", []string{
		asksFor(10, call("c1", "picky", `{}`), call("c2", "picky", `{}`), call("c3", "picky", `{}`), call("c4", "picky", `{}`)),
		asksFor(10, call("c5", "picky", `{"word":"hello"}`)),
		finishes("done", 10),
	})
	if err != nil || final.Status != engine.StatusSucceeded {
		t.Fatalf("Run: %v, want the corrected call to run", err)
	}
	reqs := model.requests()
	if len(reqs) != 3 {
		t.Fatalf("the model was called %d times, want 3", len(reqs))
	}
	told := reqs[1].toolResults()
	for _, id := range []string{"c1", "c2", "c3", "c4"} {
		if !strings.Contains(told[id], "picky needs a word") {
			t.Errorf("the model was told %q for %s, want every failure of the turn shown", told[id], id)
		}
	}
}

// A turn that mixes a success and a failure resets the count: the model
// got something done, and the failure beside it is shown but not held
// against it.
func TestATurnWithASuccessResetsTheCount(t *testing.T) {
	final, err, _, _ := runPickyGraph(t, withCap(pickyGraph, 1), "mixed-turn", []string{
		asksFor(10, call("c1", "picky", `{}`)),
		asksFor(10, call("c2", "picky", `{}`), call("c3", "picky", `{"word":"hello"}`)),
		asksFor(10, call("c4", "picky", `{}`)),
		finishes("done", 10),
	})
	if err != nil || final.Status != engine.StatusSucceeded {
		t.Fatalf("Run: %v, want success: the mixed turn reset the count", err)
	}
}

// Turns whose calls all fail reach the cap however many calls each makes:
// with a cap of 2 the third such turn fails the node.
func TestAllFailingTurnsHitTheCap(t *testing.T) {
	_, err, model, _ := runPickyGraph(t, withCap(pickyGraph, 2), "turns-cap", []string{
		asksFor(10, call("c1", "picky", `{}`), call("c2", "picky", `{}`)),
		asksFor(10, call("c3", "picky", `{}`), call("c4", "picky", `{}`)),
		asksFor(10, call("c5", "picky", `{}`), call("c6", "picky", `{}`)),
		finishes("never reached", 10),
	})
	var capped *ErrorCapError
	if !errors.As(err, &capped) || capped.Cap != 2 {
		t.Fatalf("Run err = %v, want an *ErrorCapError with cap 2", err)
	}
	if !strings.Contains(err.Error(), "3 turns in a row") {
		t.Errorf("err = %q, want it to count turns", err)
	}
	if got := len(model.requests()); got != 3 {
		t.Errorf("the model was called %d times, want 3", got)
	}
}

// A failure's text is bounded before the model sees it, and says it was
// cut.
func TestAFedBackErrorIsBounded(t *testing.T) {
	long := strings.Repeat("x", 3*maxFedBack)
	verbose := picky()
	verbose.Handler = func(ctx context.Context, args map[string]any) (engine.Writes, error) {
		if word, _ := args["word"].(string); word != "" {
			return engine.Writes{"result": word}, nil
		}
		return nil, tools.Invalidf("%s", long)
	}
	_, err, model, _ := runPicky(t, "bounded", []string{
		asksFor(10, call("c1", "picky", `{}`)),
		finishes("done", 10),
	}, verbose)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	told := model.requests()[1].toolResults()["c1"]
	if len(told) > maxFedBack+100 {
		t.Errorf("the model was told %d bytes, want at most about %d", len(told), maxFedBack)
	}
	if !strings.Contains(told, "[truncated: the first") {
		t.Errorf("the model was told %q..., want it to say the text was cut", told[:80])
	}
}

func TestBoundedCutsAtACharacterBoundary(t *testing.T) {
	// The leading byte puts the cut in the middle of a two-byte character.
	s := "a" + strings.Repeat("é", maxFedBack)
	got := bounded(s)
	if !utf8.ValidString(got) {
		t.Fatalf("bounded cut a character in half")
	}
	if !strings.Contains(got, fmt.Sprintf("of %d bytes", len(s))) {
		t.Errorf("bounded = ...%q, want the total named", got[len(got)-60:])
	}
	if short := "short"; bounded(short) != short {
		t.Errorf("bounded changed a short string")
	}
	// Exactly at the bound is within it, and comes back unchanged.
	if exact := strings.Repeat("x", maxFedBack); bounded(exact) != exact {
		t.Errorf("bounded changed a string of exactly %d bytes", maxFedBack)
	}
}

// Reasoning with no finish_reason at all is not re-prompted: E2 re-prompts
// only a normal stop, and a server that says nothing about why it stopped
// has not said that.
func TestReasoningWithNoFinishReasonIsNotReprompted(t *testing.T) {
	_, err, model, _ := runPicky(t, "thought-unreported", []string{
		fmt.Sprintf(`{"choices":[{"message":{"content":"","reasoning":"hmm"}}],%s}`, usage(10)),
		finishes("never reached", 10),
	})
	if err == nil || !strings.Contains(err.Error(), "finish_reason not reported, 0 content chars, 3 reasoning chars") {
		t.Fatalf("Run err = %v, want the node failed with the empty turn described", err)
	}
	if got := len(model.requests()); got != 1 {
		t.Errorf("the model was called %d times, want 1", got)
	}
}

// E1: an empty turn's failure names what the response held, here the
// length cutoff the trial's run 5 could not be told from anything else.
// E2: and a length cutoff is not re-prompted, since the same request would
// hit the same limit.
func TestALengthCutoffSaysSoAndIsNotReprompted(t *testing.T) {
	_, err, model, _ := runPicky(t, "length", []string{
		emptyReply("length", fmt.Sprintf(`"reasoning":%q`, strings.Repeat("a", 4120)), 10),
		finishes("never reached", 10),
	})
	if err == nil {
		t.Fatal("Run succeeded, want the node failed")
	}
	for _, want := range []string{"finish_reason=length, 0 content chars, 4120 reasoning chars", "length limit"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("err = %q, want it to say %q", err, want)
		}
	}
	if got := len(model.requests()); got != 1 {
		t.Errorf("the model was called %d times, want 1", got)
	}
}

// E2: a reasoning model that ended its turn having only thought is asked
// once more, and its next answer is used.
func TestAThoughtOnlyTurnIsRepromptedOnce(t *testing.T) {
	for _, field := range []string{"reasoning", "reasoning_content"} {
		t.Run(field, func(t *testing.T) {
			final, err, model, _ := runPicky(t, "thought-"+field, []string{
				emptyReply("stop", fmt.Sprintf(`%q:"let me think"`, field), 10),
				asksFor(10, call("c1", "picky", `{"word":"hello"}`)),
				finishes("done", 10),
			})
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if got, _ := final.State.Get("result"); got != "hello" {
				t.Errorf("result = %v, want the answer to the re-prompt", got)
			}
			reqs := model.requests()
			if len(reqs) != 3 {
				t.Fatalf("the model was called %d times, want 3", len(reqs))
			}
			// The re-prompt alternates: prompt, the empty turn as an
			// assistant message carrying none of its reasoning, then the
			// nudge.
			if got, want := strings.Join(reqs[1].roles(), " "), "user assistant user"; got != want {
				t.Fatalf("the re-prompt's roles = %q, want %q", got, want)
			}
			msgs := reqs[1].Messages
			if empty := msgs[1]; empty.Content != "" || len(empty.ToolCalls) != 0 {
				t.Errorf("the empty turn went back as %+v, want no content and no calls", empty)
			}
			if last := msgs[2]; last.Content != nudge {
				t.Errorf("the re-prompt ended with %+v, want the nudge", last)
			}
		})
	}
}

// At most one re-prompt per empty turn.
func TestAnEmptyAnswerToTheRepromptFailsTheNode(t *testing.T) {
	_, err, model, _ := runPicky(t, "thought-twice", []string{
		emptyReply("stop", `"reasoning":"hmm"`, 10),
		emptyReply("stop", `"reasoning":"hmm again"`, 10),
		finishes("never reached", 10),
	})
	if err == nil || !strings.Contains(err.Error(), "another empty turn") {
		t.Fatalf("Run err = %v, want the node failed on the second empty turn", err)
	}
	if got := len(model.requests()); got != 2 {
		t.Errorf("the model was called %d times, want 2", got)
	}
}

// The re-prompt counts toward the same cap a failed call does.
func TestTheRepromptCountsTowardTheCap(t *testing.T) {
	_, err, model, _ := runPickyGraph(t, withCap(pickyGraph, 1), "thought-cap", []string{
		asksFor(10, call("c1", "picky", `{}`)),
		emptyReply("stop", `"reasoning":"hmm"`, 10),
		finishes("never reached", 10),
	})
	var capped *ErrorCapError
	var empty *models.EmptyResponseError
	if !errors.As(err, &capped) || !errors.As(err, &empty) {
		t.Fatalf("Run err = %v, want an *ErrorCapError whose last failure is the empty turn", err)
	}
	if got := len(model.requests()); got != 2 {
		t.Errorf("the model was called %d times, want 2", got)
	}
}

// The empty turn's tokens count against the budget whether or not the
// model is asked again: it can be the most expensive turn the node makes.
func TestAnEmptyTurnIsCountedAgainstTheBudget(t *testing.T) {
	_, err, _, _ := runPicky(t, "thought-budget", []string{
		emptyReply("stop", `"reasoning":"a long think"`, 995),
		asksFor(10, call("c1", "picky", `{"word":"hello"}`)),
		finishes("done", 10),
	})
	var budget *BudgetError
	if !errors.As(err, &budget) || budget.Spent != 1005 {
		t.Fatalf("Run err = %v, want a *BudgetError having spent 1005", err)
	}
}

// E2: a response that signalled a tool call and carried none is a parsing
// failure, and is not re-prompted.
func TestAnUnparsedToolCallIsNotReprompted(t *testing.T) {
	for name, reply := range map[string]string{
		"signalled with none sent":   emptyReply("tool_calls", "", 10),
		"sent with broken arguments": asksFor(10, call("c1", "picky", `{"word":`)),
	} {
		t.Run(name, func(t *testing.T) {
			_, err, model, _ := runPicky(t, "unparsed", []string{reply, finishes("never reached", 10)})
			if err == nil || !strings.Contains(err.Error(), "could not be parsed") {
				t.Fatalf("Run err = %v, want it to say the tool call could not be parsed", err)
			}
			if got := len(model.requests()); got != 1 {
				t.Errorf("the model was called %d times, want 1", got)
			}
		})
	}
}

// An empty turn with no reasoning to explain it is not re-prompted
// either: nothing says asking again would help.
func TestAnEmptyTurnWithNoReasoningIsNotReprompted(t *testing.T) {
	_, err, model, _ := runPicky(t, "empty-plain", []string{
		emptyReply("stop", "", 10),
		finishes("never reached", 10),
	})
	if err == nil || !strings.Contains(err.Error(), "finish_reason=stop, 0 content chars, 0 reasoning chars") {
		t.Fatalf("Run err = %v, want the empty turn described", err)
	}
	if got := len(model.requests()); got != 1 {
		t.Errorf("the model was called %d times, want 1", got)
	}
}

// runPickyTranscribed is runPicky with a transcript directory.
func runPickyTranscribed(t *testing.T, dir, threadID string, replies []string) error {
	t.Helper()
	model := &scriptedModel{replies: replies}
	r := newRunnerWith(t, model.start(t), mustRuleSet(t, nil, nil, []string{"picky"}), &spyRecorder{}, picky())
	r.Transcripts = dir
	e := newExecutor(t, pickyGraph, r, engine.NewMemoryCheckpointer())
	if _, err := e.Start(context.Background(), threadID, nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	_, err := e.Run(context.Background(), threadID)
	return err
}

// D3: the transcript marks where the node's run starts, records every
// failed call with its error whether the model was shown it or not, a
// failed or re-prompted model turn, and each turn's usage and
// finish_reason.
func TestTheTranscriptRecordsFailuresUsageAndFinishReason(t *testing.T) {
	dir := t.TempDir()
	err := runPickyTranscribed(t, dir, "tx-ok", []string{
		asksFor(10, call("c1", "picky", `{}`)),
		emptyReply("stop", `"reasoning":"hmm"`, 7),
		asksFor(10, call("c2", "picky", `{"word":"hello"}`)),
		finishesWith("done", "stop", 12),
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	lines := readLines(t, filepath.Join(dir, "tx-ok.jsonl"))
	var shape []string
	for _, l := range lines {
		if l.Event != "" {
			shape = append(shape, l.Event)
		} else {
			shape = append(shape, l.Role)
		}
	}
	want := []string{"user", "assistant", "tool_failed", "tool", "turn_failed", "assistant", "user", "assistant", "tool", "assistant"}
	if strings.Join(shape, " ") != strings.Join(want, " ") {
		t.Fatalf("transcript = %v, want %v", shape, want)
	}
	if !lines[0].NodeStart || lines[0].Node != "work" {
		t.Errorf("line 1 = %+v, want the node's start marked on its prompt", lines[0])
	}
	for i, l := range lines[1:] {
		if l.NodeStart {
			t.Errorf("line %d is marked as a node start too", i+2)
		}
	}
	if l := lines[2]; !l.FedBack || l.Tool != "picky" || l.ToolCallID != "c1" || !strings.Contains(l.Error, "picky needs a word") {
		t.Errorf("failed call = %+v, want c1's error, fed back", l)
	}
	if l := lines[4]; !l.Reprompted || l.FinishReason != "stop" || l.Usage == nil || l.Usage.TotalTokens != 7 || !strings.Contains(l.Error, "3 reasoning chars") {
		t.Errorf("empty turn = %+v, want it recorded as re-prompted with its finish reason and usage", l)
	}
	if lines[6].Content != nudge {
		t.Errorf("line 7 = %q, want the nudge", lines[6].Content)
	}
	if l := lines[1]; l.Usage == nil || l.Usage.TotalTokens != 10 {
		t.Errorf("first turn = %+v, want its usage", l)
	}
	if l := lines[9]; l.Usage == nil || l.Usage.TotalTokens != 12 || l.FinishReason != "stop" {
		t.Errorf("last turn = %+v (usage %+v), want its usage and finish_reason", l, l.Usage)
	}

	// A call that fails the node is on disk too, not one line short.
	if err := runPickyTranscribed(t, dir, "tx-fatal", []string{
		asksFor(10, call("c1", "picky", `{"word":"boom"}`)),
	}); err == nil {
		t.Fatal("Run succeeded, want the node failed")
	}
	events := readEvents(t, filepath.Join(dir, "tx-fatal.jsonl"))
	if len(events) != 1 || events[0].Event != eventToolFailed || events[0].FedBack || !strings.Contains(events[0].Error, "the store is unreachable") {
		t.Errorf("events = %+v, want the fatal call and its error", events)
	}

	// So is a model turn that fails the node.
	if err := runPickyTranscribed(t, dir, "tx-turn", []string{
		emptyReply("length", "", 9),
	}); err == nil {
		t.Fatal("Run succeeded, want the node failed")
	}
	events = readEvents(t, filepath.Join(dir, "tx-turn.jsonl"))
	if len(events) != 1 || events[0].Event != eventTurnFailed || events[0].Reprompted || events[0].FinishReason != "length" || !strings.Contains(events[0].Error, "length limit") {
		t.Errorf("events = %+v, want the failed turn with its finish reason", events)
	}
}

// The cap field is read at load: a positive integer when set, the default
// when not, and refused on any other kind of node.
func TestMaxConsecutiveErrorsIsCheckedAtLoad(t *testing.T) {
	g, err := engine.Load([]byte(withCap(pickyGraph, 5)), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := g.Nodes[0].Agent.ErrorCap(); got != 5 {
		t.Errorf("ErrorCap = %d, want 5", got)
	}
	g, err = engine.Load([]byte(pickyGraph), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := g.Nodes[0].Agent.ErrorCap(); got != engine.DefaultMaxConsecutiveErrors {
		t.Errorf("ErrorCap = %d, want the default", got)
	}
	for _, bad := range []int{0, -1} {
		if _, err := engine.Load([]byte(withCap(pickyGraph, bad)), nil); err == nil || !strings.Contains(err.Error(), "max_consecutive_errors") {
			t.Errorf("Load with %d: err = %v, want it refused", bad, err)
		}
	}
	if _, err := engine.Load([]byte(strings.Replace(withCap(pickyGraph, 2), "max_consecutive_errors: 2", "max_consecutive_errors: lots", 1)), nil); err == nil {
		t.Error("Load accepted a cap that is not a number")
	}
	model := `
version: v1
name: wrong-kind
entry: ask
state:
  result: string
nodes:
  ask:
    kind: model
    model: smart
    prompt: hi
    max_consecutive_errors: 2
`
	if _, err := engine.Load([]byte(model), nil); err == nil || !strings.Contains(err.Error(), "not valid on a model node") {
		t.Errorf("Load on a model node: err = %v, want the field refused", err)
	}
	g, err = engine.Load([]byte(pickyGraph), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	g.Nodes[0].Agent.MaxConsecutiveErrors = -3
	if err := engine.Validate(g); err == nil || !strings.Contains(err.Error(), "max_consecutive_errors") {
		t.Errorf("Validate: err = %v, want a negative cap refused", err)
	}
}

// An approved call that succeeds on resume resets the count the same as
// one that succeeds in the loop.
func TestAnApprovedCallResetsTheErrorCount(t *testing.T) {
	cp := engine.NewMemoryCheckpointer()
	rules := mustRuleSet(t, []string{"uppercase(bad)"}, nil, []string{"uppercase"})
	def := withCap(loopGraph, 1)

	first := &scriptedModel{replies: []string{
		asksFor(10, call("c1", "uppercase", `{"text":"bad"}`), call("c2", "add", `{"a":2,"b":3}`)),
	}}
	e := newExecutor(t, def, newRunner(t, first.start(t), rules, &spyRecorder{}), cp)
	if _, err := e.Start(context.Background(), "park-reset", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	parked, err := e.Run(context.Background(), "park-reset")
	if err != nil || parked.Status != engine.StatusAwaitingApproval {
		t.Fatalf("Run: %v (status %v), want a park on add", err, parked.Status)
	}

	second := &scriptedModel{replies: []string{
		asksFor(10, call("c3", "uppercase", `{"text":"bad"}`)),
		finishes("done", 10),
	}}
	e2 := newExecutor(t, def, newRunner(t, second.start(t), rules, &spyRecorder{}), cp)
	if _, err := e2.Approve(context.Background(), "park-reset", parked.Seq, tools.RouteApprove, nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	final, err := e2.Run(context.Background(), "park-reset")
	if err != nil || final.Status != engine.StatusSucceeded {
		t.Fatalf("Run: %v, want success: the approved call reset the count before the next denial", err)
	}
}

// One re-prompt per empty turn, not one per node: a later thought-only
// turn, after the model has answered in between, gets its own.
func TestEachEmptyTurnGetsItsOwnReprompt(t *testing.T) {
	final, err, model, _ := runPicky(t, "thought-again", []string{
		emptyReply("stop", `"reasoning":"hmm"`, 10),
		asksFor(10, call("c1", "picky", `{"word":"hello"}`)),
		emptyReply("stop", `"reasoning":"hmm"`, 10),
		finishes("done", 10),
	})
	if err != nil || final.Status != engine.StatusSucceeded {
		t.Fatalf("Run: %v, want success", err)
	}
	if got := len(model.requests()); got != 4 {
		t.Errorf("the model was called %d times, want 4", got)
	}
}
