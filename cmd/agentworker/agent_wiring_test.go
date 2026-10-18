package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
)

// agentWiringGraph is the smallest graph that needs the agent backend: one
// agent node, one tool, one budget. Nothing downstream can pass by
// accident, since "HELLO" only exists if the model was asked, its tool call
// was dispatched through the permission chokepoint, the tool ran, and its
// write merged.
const agentWiringGraph = `
version: v1
name: agent-wiring-check
entry: work

state:
  result: string

nodes:
  work:
    kind: agent
    model: smart
    prompt: Upper-case the word hello.
    tools: [uppercase]
    outputs:
      result: result
    budget:
      tokens: 1000
`

// scriptedModel is an OpenAI-compatible chat completions server that answers
// each request with the next scripted reply. No live model is reachable
// from a test, and the point here is the loop's shape rather than any
// model's judgement, so the replies are written down instead of generated.
type scriptedModel struct {
	mu      sync.Mutex
	replies []string
	seen    []map[string]any
}

func (f *scriptedModel) start(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		f.seen = append(f.seen, body)
		if len(f.replies) == 0 {
			f.mu.Unlock()
			http.Error(w, "the scripted model ran out of scripted replies", http.StatusInternalServerError)
			return
		}
		reply := f.replies[0]
		f.replies = f.replies[1:]
		f.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, reply)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func (f *scriptedModel) requests() []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]map[string]any(nil), f.seen...)
}

// toolCallReply is a response asking for one tool call, in the shape an
// OpenAI-compatible server sends: arguments as a JSON string holding JSON.
func toolCallReply(id, name, args string, prompt, completion int) string {
	return fmt.Sprintf(`{"choices":[{"message":{"content":"","tool_calls":[{"id":%q,"type":"function","function":{"name":%q,"arguments":%q}}]}}],"usage":{"prompt_tokens":%d,"completion_tokens":%d,"total_tokens":%d}}`,
		id, name, args, prompt, completion, prompt+completion)
}

// textReply is a response with no tool calls: the model saying it is done.
func textReply(content string, prompt, completion int) string {
	return fmt.Sprintf(`{"choices":[{"message":{"content":%q}}],"usage":{"prompt_tokens":%d,"completion_tokens":%d,"total_tokens":%d}}`,
		content, prompt, completion, prompt+completion)
}

// TestRegistryRunsAnAgentNode is the cross-package wiring proof for the
// agent backend, and the acceptance criterion the CLI has to meet: a graph
// containing an agent node runs its loop to completion through the same
// registry "agent run" builds, and the tool call the loop made is traced
// like any other.
//
// Nothing here is a double except the model server itself, which no test
// can reach for real. The registry is the one the CLI composes, the tool
// backend is tools.ToolRunner over a shipped tool, permissions are a parsed
// RuleSet, and the span store is the SQLite implementation.
func TestRegistryRunsAnAgentNode(t *testing.T) {
	ctx := context.Background()
	const threadID = "agent-wiring-1"

	g, err := engine.Load([]byte(agentWiringGraph), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if err := engine.Validate(g); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	model := &scriptedModel{replies: []string{
		toolCallReply("call_1", "uppercase", `{"text":"hello"}`, 40, 10),
		textReply("Done: HELLO.", 60, 8),
	}}
	url := model.start(t)

	rules, err := permissions.ParseRuleSet(nil, nil, []string{"uppercase(hel*)"})
	if err != nil {
		t.Fatalf("ParseRuleSet: %v", err)
	}

	spans, err := observability.OpenSQLiteRecorder(filepath.Join(t.TempDir(), "spans.db"))
	if err != nil {
		t.Fatalf("OpenSQLiteRecorder: %v", err)
	}
	t.Cleanup(func() { spans.Close() })
	rec := &spanLog{inner: spans}

	registry, err := newRegistry(rules, rec, url, nil)
	if err != nil {
		t.Fatalf("newRegistry: %v", err)
	}

	checkpoints, err := engine.OpenSQLite(filepath.Join(t.TempDir(), "checkpoints.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	t.Cleanup(func() { checkpoints.Close() })

	executor := &engine.Executor{Graph: g, Runner: registry, Checkpointer: checkpoints}
	if _, err := executor.Start(ctx, threadID, nil); err != nil {
		t.Fatalf("Start: %v", err)
	}

	final, err := executor.Run(ctx, threadID)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded (stopped at node %q)", final.Status, final.Node)
	}
	if result, _ := final.State.Get("result"); result != "HELLO" {
		t.Errorf("result = %#v, want %q: the loop's tool write did not land", result, "HELLO")
	}

	if got := len(model.requests()); got != 2 {
		t.Errorf("the model was called %d times, want 2 (one that chose a tool, one that finished)", got)
	}

	recorded := rec.all()
	if len(recorded) != 1 {
		t.Fatalf("recorded %d spans, want exactly 1 (one tool call): %+v", len(recorded), recorded)
	}
	span := recorded[0]
	if span.SessionID != threadID {
		t.Errorf("span.SessionID = %q, want %q", span.SessionID, threadID)
	}
	if span.Tool != "uppercase" || span.Surface != "hello" {
		t.Errorf("span = %q(%q), want uppercase(hello)", span.Tool, span.Surface)
	}
	if span.Verdict != permissions.VerdictAllow {
		t.Errorf("span.Verdict = %v, want allow", span.Verdict)
	}
	if span.Rule == nil || span.Rule.String() != "uppercase(hel*)" {
		t.Errorf("span.Rule = %v, want uppercase(hel*)", span.Rule)
	}
}
