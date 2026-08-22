package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"

	"github.com/ishanphadke/agentworker/internal/memory"
)

// promptModelDef is a bare model node: nothing in the definition
// mentions memory or a system prompt, which is the point. The prompt
// reaches the model because the runner puts it there, not because the
// graph asked.
const promptModelDef = `
version: v1
name: summarize_release
entry: think

state:
  summary: string

nodes:
  think:
    kind: model
    model: fast
    prompt: Summarize the release.
    output_schema:
      type: object
      properties:
        summary: { type: string }
      required: [summary]
    outputs:
      summary: summary
`

// capturedMessages is the model server's view of one request, decoded
// loosely so the test asserts on the wire shape rather than on this
// repo's own request struct.
type capturedMessages struct {
	mu       sync.Mutex
	messages []struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	}
}

func (c *capturedMessages) roles() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, len(c.messages))
	for i, m := range c.messages {
		out[i] = m.Role
	}
	return out
}

// fakeModelServer answers one chat completion and keeps the messages it
// was sent. It is httptest, not a model: what is under test is what the
// CLI puts on the wire.
func fakeModelServer(t *testing.T) (*httptest.Server, *capturedMessages) {
	t.Helper()
	captured := &capturedMessages{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decoding the model request: %v", err)
		}
		captured.mu.Lock()
		captured.messages = body.Messages
		captured.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"choices":[{"message":{"content":"{\"summary\":\"shipped\"}"}}]}`))
	}))
	t.Cleanup(srv.Close)
	return srv, captured
}

// seedSystemPrompt sets the app-wide prompt and closes the store, since
// embedded Dolt holds an exclusive lock the CLI under test has to take.
func seedSystemPrompt(t *testing.T, dir, prompt string) {
	t.Helper()
	ctx := context.Background()
	s, err := memory.Open(ctx, dir, memory.Options{})
	if err != nil {
		t.Fatalf("opening the memory store to seed it: %v", err)
	}
	if _, err := s.SetSystemPrompt(ctx, prompt); err != nil {
		s.Close()
		t.Fatalf("SetSystemPrompt: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("closing the seeded store: %v", err)
	}
}

// The whole contract end to end: with memory configured, a plain model
// node's request carries the app-wide prompt in the system role, and the
// run's span store holds the read.
func TestAgentRunPutsTheAppWidePromptInTheSystemRole(t *testing.T) {
	const prompt = "You are agentworker. Say what you did."
	home := t.TempDir()
	memDir := t.TempDir()
	seedSystemPrompt(t, memDir, prompt)
	srv, captured := fakeModelServer(t)
	path := write(t, "summarize.yaml", promptModelDef)

	code, stdout, stderr := runCLI(t, home,
		"--memory-dir", memDir,
		"--memory-group", "notes",
		"--model-url", srv.URL,
		"--thread", "prompt-1",
		path)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	captured.mu.Lock()
	msgs := captured.messages
	captured.mu.Unlock()
	if len(msgs) == 0 {
		t.Fatal("the model server saw no messages")
	}
	if msgs[0].Role != "system" {
		t.Fatalf("first message role = %q, want system: roles were %v", msgs[0].Role, captured.roles())
	}
	if msgs[0].Content != prompt {
		t.Errorf("system message = %q, want the stored app-wide prompt", msgs[0].Content)
	}
	if tools := spanTools(t, home, "prompt-1"); !slices.Contains(tools, "system_prompt") {
		t.Errorf("spans for the run = %v, want a system_prompt span for the runner's read", tools)
	}
}

// The common installation configures no memory, and it must send exactly
// what it sent before this existed: no system message and no span.
func TestAgentRunWithoutMemorySendsNoSystemMessage(t *testing.T) {
	home := t.TempDir()
	srv, captured := fakeModelServer(t)
	path := write(t, "summarize.yaml", promptModelDef)

	code, stdout, stderr := runCLI(t, home,
		"--model-url", srv.URL,
		"--thread", "prompt-none",
		path)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if roles := captured.roles(); slices.Contains(roles, "system") {
		t.Errorf("message roles = %v, want no system message with memory unconfigured", roles)
	}
	if tools := spanTools(t, home, "prompt-none"); len(tools) != 0 {
		t.Errorf("spans for the run = %v, want none", tools)
	}
}
