package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// readTranscript reads the conversation back out of one thread's
// transcript, skipping the event lines, the way the file promises to be
// readable. See readLines.
func readTranscript(t *testing.T, path string) []models.Message {
	t.Helper()
	var out []models.Message
	for _, l := range readLines(t, path) {
		if l.Event == "" {
			out = append(out, l.Message)
		}
	}
	return out
}

// readEvents reads only the event lines of one thread's transcript.
func readEvents(t *testing.T, path string) []transcriptLine {
	t.Helper()
	var out []transcriptLine
	for _, l := range readLines(t, path) {
		if l.Event != "" {
			out = append(out, l)
		}
	}
	return out
}

// transcriptLine is either kind of line, decoded into one value: a
// message line has a role and no event, an event line the reverse.
type transcriptLine struct {
	models.Message
	Node         string        `json:"node"`
	Attempt      *int          `json:"attempt"`
	Entry        *int          `json:"entry"`
	NodeStart    bool          `json:"node_start"`
	Event        string        `json:"event"`
	Tool         string        `json:"tool"`
	FedBack      bool          `json:"fed_back"`
	Reprompted   bool          `json:"reprompted"`
	Error        string        `json:"error"`
	FinishReason string        `json:"finish_reason"`
	Usage        *models.Usage `json:"usage"`
}

// readLines reads every line of one thread's transcript: each is one JSON
// object naming its node, carrying a role or an event and never both, and
// the file ends at a line boundary. A partial line fails here.
func readLines(t *testing.T, path string) []transcriptLine {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the transcript: %v", err)
	}
	if !bytes.HasSuffix(raw, []byte("\n")) {
		t.Fatalf("the transcript does not end at a line boundary:\n%s", raw)
	}
	var out []transcriptLine
	for i, line := range bytes.Split(bytes.TrimSuffix(raw, []byte("\n")), []byte("\n")) {
		var l transcriptLine
		if err := json.Unmarshal(line, &l); err != nil {
			t.Fatalf("line %d of the transcript is not one JSON object: %v\n%s", i+1, err, line)
		}
		if l.Node == "" {
			t.Errorf("line %d names no node:\n%s", i+1, line)
		}
		if (l.Role == "") == (l.Event == "") {
			t.Errorf("line %d has role %q and event %q, want exactly one:\n%s", i+1, l.Role, l.Event, line)
		}
		out = append(out, l)
	}
	return out
}

// The acceptance criterion. A run that parks mid-loop has, on disk, the
// transcript up to the park: the prompt, the turn that asked, and the
// result of the call that ran before the ask. Nothing waited for the run
// to end.
//
// The second half is the resume, in a fresh process with nothing but the
// checkpoint store and the transcript directory in common: it appends the
// answered call's result and the final turn after what the first process
// wrote, and writes nothing twice. That is what carrying Transcribed in
// the park buys.
func TestTranscriptIsCurrentToTheParkAndContinuedByTheResume(t *testing.T) {
	dir := t.TempDir()
	cp := engine.NewMemoryCheckpointer()

	model := &scriptedModel{replies: []string{
		asksFor(50, call("c1", "uppercase", `{"text":"hello"}`), call("c2", "add", `{"a":2,"b":3}`)),
	}}
	r := newRunner(t, model.start(t), askingRules(t), &spyRecorder{})
	r.Transcripts = dir
	e := newExecutor(t, loopGraph, r, cp)
	if _, err := e.Start(context.Background(), "tx-1", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	parked, err := e.Run(context.Background(), "tx-1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != engine.StatusAwaitingApproval {
		t.Fatalf("status = %v, want awaiting approval", parked.Status)
	}

	path := filepath.Join(dir, "tx-1.jsonl")
	got := readTranscript(t, path)
	if want := []string{models.RoleUser, models.RoleAssistant, models.RoleTool}; !reflect.DeepEqual(roles(got), want) {
		t.Fatalf("transcript at the park = %v, want %v", roles(got), want)
	}
	if !strings.Contains(got[0].Content, "Upper-case") {
		t.Errorf("line 1 = %q, want the node's prompt", got[0].Content)
	}
	if calls := got[1].ToolCalls; len(calls) != 2 || calls[0].ID != "c1" || calls[1].ID != "c2" {
		t.Errorf("line 2 carries calls %+v, want both the turn asked for", calls)
	}
	if got[2].ToolCallID != "c1" || !strings.Contains(got[2].Content, "HELLO") {
		t.Errorf("line 3 = %+v, want c1's result", got[2])
	}

	var p Park
	if err := json.Unmarshal(parked.ParkPayload, &p); err != nil {
		t.Fatalf("decoding the park payload: %v", err)
	}
	if p.Transcribed != 3 {
		t.Errorf("Transcribed = %d, want 3: the park must say how much of the conversation the file holds", p.Transcribed)
	}

	// The second process.
	second := &scriptedModel{replies: []string{finishes("Done: HELLO and 5.", 20)}}
	r2 := newRunner(t, second.start(t), askingRules(t), &spyRecorder{})
	r2.Transcripts = dir
	e2 := newExecutor(t, loopGraph, r2, cp)
	if _, err := e2.Approve(context.Background(), "tx-1", parked.Seq, tools.RouteApprove, nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	final, err := e2.Run(context.Background(), "tx-1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}

	got = readTranscript(t, path)
	want := []string{models.RoleUser, models.RoleAssistant, models.RoleTool, models.RoleTool, models.RoleAssistant}
	if !reflect.DeepEqual(roles(got), want) {
		t.Fatalf("transcript after the resume = %v, want %v: the resume must append what is new and only that", roles(got), want)
	}
	if got[3].ToolCallID != "c2" || !strings.Contains(got[3].Content, "5") {
		t.Errorf("line 4 = %+v, want the approved call's result", got[3])
	}
	if got[4].Content != "Done: HELLO and 5." {
		t.Errorf("line 5 = %q, want the final turn", got[4].Content)
	}
}

// A crash-shaped stop. The context is cancelled while the second model
// call is in flight, which is the shape of an interrupt or a killed
// process as far as the loop can tell: it never reaches a terminal state
// of its own. What is on disk is everything up to the call that died,
// whole lines only.
func TestCancelMidLoopLeavesWholeLines(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if calls.Add(1) == 1 {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, asksFor(50, call("c1", "uppercase", `{"text":"hello"}`)))
			return
		}
		// The second call is where the process dies: cancel the run and
		// hold the request until the client gives up on it. The body is
		// drained first, since the server only watches for the client
		// hanging up once it has nothing left to read.
		io.Copy(io.Discard, req.Body)
		cancel()
		<-req.Context().Done()
	}))
	t.Cleanup(srv.Close)

	r := newRunner(t, srv.URL, mustRuleSet(t, nil, nil, []string{"uppercase"}), &spyRecorder{})
	r.Transcripts = dir
	e := newExecutor(t, loopGraph, r, engine.NewMemoryCheckpointer())
	if _, err := e.Start(ctx, "tx-2", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	final, err := e.Run(ctx, "tx-2")
	if err == nil && final.Status != engine.StatusCancelled {
		t.Fatalf("Run ended %v with no error, want the cancelled run", final.Status)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("the model was called %d times, want 2: the loop must have died in the second call", got)
	}

	got := readTranscript(t, filepath.Join(dir, "tx-2.jsonl"))
	if want := []string{models.RoleUser, models.RoleAssistant, models.RoleTool}; !reflect.DeepEqual(roles(got), want) {
		t.Fatalf("transcript after the cancel = %v, want %v", roles(got), want)
	}
	if got[2].ToolCallID != "c1" || !strings.Contains(got[2].Content, "HELLO") {
		t.Errorf("line 3 = %+v, want c1's result: the last thing the loop did before it died", got[2])
	}
}

// The result of the call a person answered is on disk before the resumed
// loop asks the model anything, so a resume that dies in its first model
// call still leaves it. This is the one message the loop adds outside its
// own turn, and the flush on the way into the loop is what covers it.
func TestResumeThatDiesInItsFirstModelCallLeavesTheAnsweredResult(t *testing.T) {
	dir := t.TempDir()
	cp := engine.NewMemoryCheckpointer()
	model := &scriptedModel{replies: []string{
		asksFor(50, call("c1", "uppercase", `{"text":"hello"}`), call("c2", "add", `{"a":2,"b":3}`)),
	}}
	r := newRunner(t, model.start(t), askingRules(t), &spyRecorder{})
	r.Transcripts = dir
	e := newExecutor(t, loopGraph, r, cp)
	if _, err := e.Start(context.Background(), "tx-6", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	parked, err := e.Run(context.Background(), "tx-6")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != engine.StatusAwaitingApproval {
		t.Fatalf("status = %v, want awaiting approval", parked.Status)
	}

	// The second process dies in its only model call.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		io.Copy(io.Discard, req.Body)
		cancel()
		<-req.Context().Done()
	}))
	t.Cleanup(srv.Close)
	r2 := newRunner(t, srv.URL, askingRules(t), &spyRecorder{})
	r2.Transcripts = dir
	e2 := newExecutor(t, loopGraph, r2, cp)
	if _, err := e2.Approve(ctx, "tx-6", parked.Seq, tools.RouteApprove, nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	final, err := e2.Run(ctx, "tx-6")
	if err == nil && final.Status != engine.StatusCancelled {
		t.Fatalf("Run ended %v with no error, want the cancelled run", final.Status)
	}

	got := readTranscript(t, filepath.Join(dir, "tx-6.jsonl"))
	want := []string{models.RoleUser, models.RoleAssistant, models.RoleTool, models.RoleTool}
	if !reflect.DeepEqual(roles(got), want) {
		t.Fatalf("transcript after the resume died = %v, want %v", roles(got), want)
	}
	if got[3].ToolCallID != "c2" || !strings.Contains(got[3].Content, "5") {
		t.Errorf("line 4 = %+v, want the approved call's result", got[3])
	}
}

// A Runner with no transcript directory keeps no transcript, rather than
// writing one wherever the process happens to be running. The path a
// missing directory would produce is the thread's file name alone, in the
// working directory, so that is where this looks.
func TestNoTranscriptDirectoryKeepsNone(t *testing.T) {
	stray := "loop-none.jsonl"
	t.Cleanup(func() { os.Remove(stray) })
	final, err, _, _ := runLoop(t, "loop-none", mustRuleSet(t, nil, nil, []string{"uppercase"}), []string{
		asksFor(50, call("c1", "uppercase", `{"text":"hello"}`)),
		finishes("Done.", 20),
	})
	if err != nil || final.Status != engine.StatusSucceeded {
		t.Fatalf("Run: %v (status %v), want a plain success", err, final.Status)
	}
	if _, err := os.Stat(stray); err == nil {
		t.Fatalf("%s was written to the working directory by a Runner with no transcript directory", stray)
	}
}

// A denied call's refusal is a tool result like any other and reaches the
// transcript the same way, before the next call in the turn runs. The
// turn here is a denial followed by an ask, so the park is the first
// chance to look.
func TestDeniedCallReachesTheTranscriptBeforeThePark(t *testing.T) {
	dir := t.TempDir()
	model := &scriptedModel{replies: []string{
		asksFor(50, call("c1", "add", `{"a":2,"b":3}`), call("c2", "add", `{"a":3,"b":4}`)),
	}}
	r := newRunner(t, model.start(t), mustRuleSet(t, []string{"add(2*)"}, nil, nil), &spyRecorder{})
	r.Transcripts = dir
	e := newExecutor(t, loopGraph, r, engine.NewMemoryCheckpointer())
	if _, err := e.Start(context.Background(), "tx-3", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	parked, err := e.Run(context.Background(), "tx-3")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != engine.StatusAwaitingApproval {
		t.Fatalf("status = %v, want awaiting approval on the second call", parked.Status)
	}

	got := readTranscript(t, filepath.Join(dir, "tx-3.jsonl"))
	if want := []string{models.RoleUser, models.RoleAssistant, models.RoleTool}; !reflect.DeepEqual(roles(got), want) {
		t.Fatalf("transcript at the park = %v, want %v", roles(got), want)
	}
	if got[2].ToolCallID != "c1" || !strings.Contains(got[2].Content, "denied") {
		t.Errorf("line 3 = %+v, want c1's denial", got[2])
	}
}

// The transcript is named by the thread, and the thread id comes from the
// context the executor runs the node under. A loop run with no thread id
// has nowhere to write and refuses before the model is called, rather than
// running unrecorded.
func TestTranscriptRefusesToRunWithoutAThreadID(t *testing.T) {
	model := &scriptedModel{}
	r := newRunner(t, model.start(t), askingRules(t), &spyRecorder{})
	r.Transcripts = t.TempDir()
	n := &engine.Node{ID: "work", Kind: engine.KindAgent, Agent: &engine.AgentNode{
		Model: "smart", Prompt: "go", Tools: []string{"uppercase"}, Budget: engine.Budget{Tokens: 100},
	}}

	_, err := r.Run(context.Background(), n, nil)
	if err == nil || !strings.Contains(err.Error(), "no thread id") {
		t.Fatalf("error = %v, want the missing thread id named", err)
	}
	if got := len(model.requests()); got != 0 {
		t.Errorf("the model was called %d times, want 0: the refusal comes before anything is paid for", got)
	}
	if entries, _ := os.ReadDir(r.Transcripts); len(entries) != 0 {
		t.Errorf("the transcript directory holds %v, want nothing", entries)
	}
}

// A thread id is free text off the command line, and the transcript is
// the one place it becomes a path. One that would resolve outside the
// transcript directory is refused rather than written.
func TestTranscriptRefusesAThreadIDThatIsNotAFileName(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "transcripts")
	model := &scriptedModel{}
	r := newRunner(t, model.start(t), askingRules(t), &spyRecorder{})
	r.Transcripts = dir
	e := newExecutor(t, loopGraph, r, engine.NewMemoryCheckpointer())
	if _, err := e.Start(context.Background(), "../escape", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}

	_, err := e.Run(context.Background(), "../escape")
	if err == nil || !strings.Contains(err.Error(), "not a plain file name") {
		t.Fatalf("error = %v, want the thread id refused as a file name", err)
	}
	if got := len(model.requests()); got != 0 {
		t.Errorf("the model was called %d times, want 0", got)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "..", "escape.jsonl")); statErr == nil {
		t.Error("a transcript was written outside the transcript directory")
	}
}

// A transcript that cannot be written fails the node before the model is
// paid, the same standard a span that cannot be recorded is held to. The
// directory here is a file, so nothing under it can be created.
func TestUnwritableTranscriptFailsTheNodeBeforeTheModelIsPaid(t *testing.T) {
	blocker := filepath.Join(t.TempDir(), "blocker")
	if err := os.WriteFile(blocker, nil, 0o600); err != nil {
		t.Fatalf("writing the blocker: %v", err)
	}
	model := &scriptedModel{replies: []string{finishes("never reached", 10)}}
	r := newRunner(t, model.start(t), askingRules(t), &spyRecorder{})
	r.Transcripts = blocker
	e := newExecutor(t, loopGraph, r, engine.NewMemoryCheckpointer())
	if _, err := e.Start(context.Background(), "tx-4", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}

	_, err := e.Run(context.Background(), "tx-4")
	if err == nil || !strings.Contains(err.Error(), "transcript") {
		t.Fatalf("error = %v, want the transcript failure", err)
	}
	if got := len(model.requests()); got != 0 {
		t.Errorf("the model was called %d times, want 0: the loop must not carry on unrecorded", got)
	}
}

// tamperingCheckpointer hands back what the store holds with the park
// payload rewritten, which is how a test gets a park the loop never wrote
// in front of Resume: a store somebody edited by hand.
type tamperingCheckpointer struct {
	engine.Checkpointer
	tamper func(*engine.Checkpoint)
}

func (c tamperingCheckpointer) Latest(ctx context.Context, threadID string) (*engine.Checkpoint, error) {
	cp, err := c.Checkpointer.Latest(ctx, threadID)
	if cp != nil {
		c.tamper(cp)
	}
	return cp, err
}

// A park claiming more of its conversation is transcribed than the
// conversation holds cannot be continued: the count says where the file
// ends and the conversation says the file is longer than that, and no
// guess between the two is the transcript. Refused, with the numbers.
func TestResumeRefusesAParkThatClaimsMoreWasTranscribedThanItHolds(t *testing.T) {
	dir := t.TempDir()
	cp := engine.NewMemoryCheckpointer()
	parked, _ := parkMidLoop(t, "tx-5", cp)

	tampered := tamperingCheckpointer{Checkpointer: cp, tamper: func(c *engine.Checkpoint) {
		if len(c.ParkPayload) == 0 {
			return
		}
		var p Park
		if err := json.Unmarshal(c.ParkPayload, &p); err != nil {
			t.Fatalf("decoding the park payload: %v", err)
		}
		p.Transcribed = len(p.Conversation) + 5
		c.ParkPayload, _ = json.Marshal(p)
	}}
	model := &scriptedModel{replies: []string{finishes("never reached", 10)}}
	r := newRunner(t, model.start(t), askingRules(t), &spyRecorder{})
	r.Transcripts = dir
	e := newExecutor(t, loopGraph, r, tampered)
	if _, err := e.Approve(context.Background(), "tx-5", parked.Seq, tools.RouteApprove, nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}

	_, err := e.Run(context.Background(), "tx-5")
	if err == nil || !strings.Contains(err.Error(), "cannot be continued") {
		t.Fatalf("error = %v, want the park refused over its transcribed count", err)
	}
	if got := len(model.requests()); got != 0 {
		t.Errorf("the model was called %d times, want 0", got)
	}
}

// A transcript line names the same attempt and entry as the spans of the
// calls it describes, which is what lets the two be matched.
func TestEveryTranscriptLineNamesTheAttemptItsSpansName(t *testing.T) {
	dir := t.TempDir()
	model := &scriptedModel{replies: []string{
		asksFor(50, call("c1", "uppercase", `{"text":"hello"}`), call("c2", "add", `{"a":2,"b":3}`)),
	}}
	rec := &spyRecorder{}
	r := newRunner(t, model.start(t), askingRules(t), rec)
	r.Transcripts = dir
	e := newExecutor(t, loopGraph, r, engine.NewMemoryCheckpointer())
	if _, err := e.Start(context.Background(), "tx-where", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if _, err := e.Run(context.Background(), "tx-where"); err != nil {
		t.Fatalf("Run: %v", err)
	}

	var placed *observability.Span
	rec.mu.Lock()
	for i := range rec.spans {
		if rec.spans[i].Node != "" {
			s := rec.spans[i]
			placed = &s
			break
		}
	}
	rec.mu.Unlock()
	if placed == nil {
		t.Fatal("no span was placed in a node attempt")
	}
	if placed.Attempt != 1 {
		t.Errorf("the span is at attempt %d, want 1 on a first attempt", placed.Attempt)
	}

	lines := readLines(t, filepath.Join(dir, "tx-where.jsonl"))
	if len(lines) == 0 {
		t.Fatal("the transcript is empty")
	}
	for i, l := range lines {
		if l.Attempt == nil || l.Entry == nil {
			t.Fatalf("line %d names no attempt or entry", i+1)
		}
		if *l.Attempt != placed.Attempt || *l.Entry != placed.Entry {
			t.Errorf("line %d is at attempt %d entry %d, but the span its call recorded is at attempt %d entry %d", i+1, *l.Attempt, *l.Entry, placed.Attempt, placed.Entry)
		}
	}
}
