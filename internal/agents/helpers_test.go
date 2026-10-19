package agents

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// No live model is reachable from a test, and none should be: what these
// tests are about is the shape of the loop, not any model's judgement. So
// the model is a real OpenAI-compatible HTTP server answering scripted
// replies, which exercises the whole of internal/models' request building
// and response parsing rather than stubbing it out behind an interface.
type scriptedModel struct {
	mu      sync.Mutex
	replies []string
	seen    []request
}

// request is one call the loop made, decoded far enough to assert on what
// the model was told.
type request struct {
	Model    string `json:"model"`
	Messages []struct {
		Role       string `json:"role"`
		Content    string `json:"content"`
		ToolCallID string `json:"tool_call_id"`
		ToolCalls  []struct {
			ID       string `json:"id"`
			Function struct {
				Name      string `json:"name"`
				Arguments string `json:"arguments"`
			} `json:"function"`
		} `json:"tool_calls"`
	} `json:"messages"`
	Tools []struct {
		Function struct {
			Name       string          `json:"name"`
			Parameters json.RawMessage `json:"parameters"`
		} `json:"function"`
	} `json:"tools"`
}

func (m *scriptedModel) start(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		m.mu.Lock()
		m.seen = append(m.seen, req)
		if len(m.replies) == 0 {
			m.mu.Unlock()
			http.Error(w, "the scripted model ran out of replies", http.StatusInternalServerError)
			return
		}
		reply := m.replies[0]
		m.replies = m.replies[1:]
		m.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, reply)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func (m *scriptedModel) requests() []request {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]request(nil), m.seen...)
}

// call renders one tool call the way an OpenAI-compatible server sends it:
// arguments as a JSON string holding JSON.
func call(id, name, args string) string {
	return fmt.Sprintf(`{"id":%q,"type":"function","function":{"name":%q,"arguments":%q}}`, id, name, args)
}

// asksFor is a reply choosing tools, usage is what the server says it
// cost, and both are spelled out rather than defaulted because the budget
// is what stops the loop.
func asksFor(cost int, calls ...string) string {
	body := ""
	for i, c := range calls {
		if i > 0 {
			body += ","
		}
		body += c
	}
	return fmt.Sprintf(`{"choices":[{"message":{"content":"","tool_calls":[%s]}}],%s}`, body, usage(cost))
}

// finishes is a reply with no tool calls, which is the only way a model
// has of saying it is done.
func finishes(content string, cost int) string {
	return fmt.Sprintf(`{"choices":[{"message":{"content":%q}}],%s}`, content, usage(cost))
}

// finishesUncounted is a reply from a server that reports no usage at all,
// which is what a budget cannot be counted against.
func finishesUncounted(content string) string {
	return fmt.Sprintf(`{"choices":[{"message":{"content":%q}}]}`, content)
}

func usage(total int) string {
	return fmt.Sprintf(`"usage":{"prompt_tokens":%d,"completion_tokens":%d,"total_tokens":%d}`, total-1, 1, total)
}

// spyRecorder keeps every span in memory so a test can inspect exactly
// what dispatch traced, and holds each one to the same Validate the real
// recorders do so a malformed span fails here rather than being counted.
type spyRecorder struct {
	mu    sync.Mutex
	spans []observability.Span
}

var _ observability.Recorder = (*spyRecorder)(nil)

func (s *spyRecorder) Record(ctx context.Context, span observability.Span) (observability.Span, error) {
	if err := span.Validate(); err != nil {
		return observability.Span{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	span.Seq = len(s.spans)
	if span.Time.IsZero() {
		span.Time = time.Now()
	}
	s.spans = append(s.spans, span)
	return span, nil
}

func (s *spyRecorder) all() []observability.Span {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]observability.Span(nil), s.spans...)
}

func mustRuleSet(t *testing.T, deny, ask, allow []string) permissions.RuleSet {
	t.Helper()
	rs, err := permissions.ParseRuleSet(deny, ask, allow)
	if err != nil {
		t.Fatalf("ParseRuleSet: %v", err)
	}
	return rs
}

// loopGraph is the graph every loop test runs: one agent node with two
// tools whose results it maps into two channels, so what the loop did is
// readable off the final state.
const loopGraph = `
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
    prompt: Upper-case the word hello, then add two and three.
    tools: [uppercase, add]
    outputs:
      result: result
      sum: sum
    budget:
      tokens: 1000
`

// newRunner builds an agent Runner over the two real backends it composes:
// tools.ToolRunner over the shipped sample tools, and models.Runner
// pointed at the scripted server. Nothing between them is a double.
func newRunner(t *testing.T, url string, rules permissions.RuleSet, rec observability.Recorder) *Runner {
	t.Helper()
	return newRunnerWith(t, url, rules, rec, tools.Uppercase, tools.Add)
}

// newRunnerWith is newRunner over a chosen set of tools, for the tests
// that need one the shipped samples do not provide.
func newRunnerWith(t *testing.T, url string, rules permissions.RuleSet, rec observability.Recorder, registered ...tools.Tool) *Runner {
	t.Helper()
	reg := tools.NewRegistry()
	for _, tool := range registered {
		if err := reg.Register(tool); err != nil {
			t.Fatalf("registering %s: %v", tool.Name, err)
		}
	}
	toolRunner, err := tools.NewToolRunner(reg, rules, rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}
	r, err := NewRunner(&models.Runner{BaseURL: url}, toolRunner)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	return r
}

// newExecutor puts the Runner behind a real Executor over a real graph, so
// every test goes through the same entry the engine uses: the thread id a
// span needs comes from the executor, and a park is a real checkpoint.
func newExecutor(t *testing.T, def string, r *Runner, cp engine.Checkpointer) *engine.Executor {
	t.Helper()
	g, err := engine.Load([]byte(def), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if err := engine.Validate(g); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	return &engine.Executor{Graph: g, Runner: r, Checkpointer: cp}
}

// runLoop is the whole arrangement for one test: a scripted model, a
// runner over it, an executor, and the run itself.
func runLoop(t *testing.T, threadID string, rules permissions.RuleSet, replies []string) (*engine.Checkpoint, error, *scriptedModel, *spyRecorder) {
	t.Helper()
	model := &scriptedModel{replies: replies}
	rec := &spyRecorder{}
	e := newExecutor(t, loopGraph, newRunner(t, model.start(t), rules, rec), engine.NewMemoryCheckpointer())
	if _, err := e.Start(context.Background(), threadID, nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	final, err := e.Run(context.Background(), threadID)
	return final, err, model, rec
}

// toolResults pulls the tool-role messages out of one request, keyed by
// the call id they answer, which is how a test says "the model was told
// what this call produced".
func (r request) toolResults() map[string]string {
	out := map[string]string{}
	for _, m := range r.Messages {
		if m.Role == models.RoleTool {
			out[m.ToolCallID] = m.Content
		}
	}
	return out
}

func (r request) roles() []string {
	out := make([]string, 0, len(r.Messages))
	for _, m := range r.Messages {
		out = append(out, m.Role)
	}
	return out
}

func (r request) toolNames() []string {
	out := make([]string, 0, len(r.Tools))
	for _, t := range r.Tools {
		out = append(out, t.Function.Name)
	}
	return out
}
