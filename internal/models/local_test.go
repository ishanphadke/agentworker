package models

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/ishanphadke/agentworker/internal/permissions"
)

// fakeOllama serves the endpoints a Local profile asks beside the chat one.
type fakeOllama struct {
	mu     sync.Mutex
	window int
	loads  int
	chats  []map[string]any
	answer func(n int, w http.ResponseWriter)
}

func (f *fakeOllama) start(t *testing.T) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/tags", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"models":[{"name":"small:latest"},{"name":"big:27b"}]}`)
	})
	mux.HandleFunc("POST /api/generate", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.loads++
		fmt.Fprint(w, `{"done":true}`)
	})
	mux.HandleFunc("GET /api/ps", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"models":[{"name":"small:latest","context_length":%d}]}`, f.window)
	})
	mux.HandleFunc("POST /v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		raw, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Errorf("request body: %v", err)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		f.chats = append(f.chats, body)
		f.answer(len(f.chats), w)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv.URL + "/v1"
}

func says(content string, prompt int) string {
	return fmt.Sprintf(`{"choices":[{"message":{"content":%q},"finish_reason":"stop"}],"usage":{"prompt_tokens":%d,"completion_tokens":1,"total_tokens":%d}}`, content, prompt, prompt+1)
}

func ask(r *Runner, model, text string) (Turn, error) {
	return r.Converse(context.Background(), model, []Message{{Role: RoleUser, Content: text}}, permissions.RuleSet{}, nil)
}

func TestALocalRequestIsPinnedAndCheckedOnce(t *testing.T) {
	f := &fakeOllama{window: 4096, answer: func(_ int, w http.ResponseWriter) { fmt.Fprint(w, says("hi", 5)) }}
	r := &Runner{BaseURL: f.start(t), Local: &Local{}}
	for range 2 {
		if _, err := ask(r, "small", "hello"); err != nil {
			t.Fatalf("Converse: %v", err)
		}
	}
	if f.loads != 1 {
		t.Errorf("the model was loaded %d times, want 1", f.loads)
	}
	got := f.chats[0]
	if got["temperature"] != 0.0 || got["seed"] != 1.0 || got["max_tokens"] != 2048.0 {
		t.Errorf("temperature, seed, max_tokens = %v, %v, %v, want 0, 1 and half the 4096 context", got["temperature"], got["seed"], got["max_tokens"])
	}
}

// The fields a profile adds must not leak into any other endpoint's
// request, where some models refuse them.
func TestARequestWithNoProfileCarriesNoneOfIt(t *testing.T) {
	f := &fakeOllama{answer: func(_ int, w http.ResponseWriter) { fmt.Fprint(w, says("hi", 5)) }}
	if _, err := ask(&Runner{BaseURL: f.start(t)}, "small", "hello"); err != nil {
		t.Fatalf("Converse: %v", err)
	}
	for _, field := range []string{"temperature", "seed", "max_tokens"} {
		if _, sent := f.chats[0][field]; sent {
			t.Errorf("the request carries %s", field)
		}
	}
	if f.loads != 0 {
		t.Error("the model was preloaded without a profile")
	}
}

func TestALocalMachineThatIsNotReadySaysWhatToDo(t *testing.T) {
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	f := &fakeOllama{answer: func(int, http.ResponseWriter) { t.Error("a chat request was sent") }}
	for name, tt := range map[string]struct{ url, model, want string }{
		"not running":   {gone.URL + "/v1", "small", "ollama serve"},
		"not installed": {f.start(t), "missing:7b", "big:27b, small:latest"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ask(&Runner{BaseURL: tt.url, Local: &Local{}}, tt.model, "hello")
			var setup *LocalSetupError
			if !errors.As(err, &setup) || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("err = %v, want a *LocalSetupError naming %q", err, tt.want)
			}
		})
	}
}

func TestAConversationOverTheContextIsAnErrorAndNotTruncated(t *testing.T) {
	f := &fakeOllama{window: 100, answer: func(_ int, w http.ResponseWriter) { fmt.Fprint(w, says("hi", 100)) }}
	r := &Runner{BaseURL: f.start(t), Local: &Local{}}

	_, err := ask(r, "small", strings.Repeat("x", 400))
	var over *ContextOverflowError
	if !errors.As(err, &over) || !over.Estimated || len(f.chats) != 0 {
		t.Errorf("err = %v after %d requests, want an estimated overflow before any", err, len(f.chats))
	}
	_, err = ask(r, "small", "short, but the server counted a full context")
	if !errors.As(err, &over) || over.Estimated {
		t.Errorf("err = %v, want an overflow from the server's own count", err)
	}
}

func TestABusyLocalServerIsAskedAgainAndABadRequestIsNot(t *testing.T) {
	busy := &fakeOllama{answer: func(n int, w http.ResponseWriter) {
		if n == 1 {
			http.Error(w, `{"error":{"message":"server busy, please try again"}}`, http.StatusServiceUnavailable)
			return
		}
		fmt.Fprint(w, says("hi", 5))
	}}
	if _, err := ask(&Runner{BaseURL: busy.start(t), Local: &Local{}}, "small", "hello"); err != nil || len(busy.chats) != 2 {
		t.Errorf("err = %v after %d requests, want an answer on the second", err, len(busy.chats))
	}
	bad := &fakeOllama{answer: func(_ int, w http.ResponseWriter) { http.Error(w, "no", http.StatusBadRequest) }}
	if _, err := ask(&Runner{BaseURL: bad.start(t), Local: &Local{}}, "small", "hello"); err == nil || len(bad.chats) != 1 {
		t.Errorf("err = %v after %d requests, want one failure", err, len(bad.chats))
	}
}

func TestOllamaFailingToParseACallIsAToolCallError(t *testing.T) {
	f := &fakeOllama{answer: func(_ int, w http.ResponseWriter) {
		http.Error(w, `{"error":{"message":"error parsing tool call: raw='{'"}}`, http.StatusInternalServerError)
	}}
	_, err := ask(&Runner{BaseURL: f.start(t), Local: &Local{}}, "small", "hello")
	var call *ToolCallError
	if !errors.As(err, &call) {
		t.Errorf("err = %v, want a *ToolCallError", err)
	}
}

func TestAnAnswerInAFenceOrAfterThinkingIsRead(t *testing.T) {
	for _, content := range []string{
		"```json\n{\"route\":\"a\"}\n```",
		"```\n{\"route\":\"a\"}\n```",
		"<think>is it a?</think>\n{\"route\":\"a\"}",
	} {
		if got, err := decodeOutput(content); err != nil || got["route"] != "a" {
			t.Errorf("decodeOutput(%q) = %v, %v", content, got, err)
		}
	}
	for _, content := range []string{"", "a", "```json\n{\"route\":", "sure: {\"route\":\"a\"}"} {
		if got, err := decodeOutput(content); err == nil {
			t.Errorf("decodeOutput(%q) = %v, want an error", content, got)
		}
	}
}

func TestToolCallInText(t *testing.T) {
	specs := []ToolSpec{{Name: "set_light"}}
	for content, want := range map[string]bool{
		`{"name":"set_light","arguments":{"on":true}}`:                true,
		`[{"name":"set_light","parameters":{"on":true}}]`:             true,
		"<tool_call>\n{\"name\":\"set_light\"}\n</tool_call>":         true,
		`{"name":"other","arguments":{}}`:                             false,
		`{"name":"set_light"}`:                                        false,
		`I used set_light with arguments on=true, so the lamp is on.`: false,
		`{"price": 379}`: false,
	} {
		if got := ToolCallInText(content, permissions.RuleSet{}, specs); got != want {
			t.Errorf("ToolCallInText(%q) = %v, want %v", content, got, want)
		}
	}
}

func TestAModelNodeAsksAgainAfterAnEmptyLocalAnswer(t *testing.T) {
	f := &fakeOllama{answer: func(n int, w http.ResponseWriter) {
		if n == 1 {
			fmt.Fprint(w, `{"choices":[{"message":{"content":"","reasoning":"hm"},"finish_reason":"stop"}]}`)
			return
		}
		fmt.Fprint(w, says(`{"route":"a"}`, 5))
	}}
	r := &Runner{BaseURL: f.start(t), Local: &Local{}}
	schema := map[string]any{"type": "object", "required": []any{"route"}, "properties": map[string]any{"route": map[string]any{"type": "string", "enum": []any{"a", "b"}}}}
	_, route, err := resolve(context.Background(), r.send, "small", schema, nil, "route", []string{"a", "b"}, initialMessages("pick", ""), 1)
	if err != nil || route != "a" {
		t.Errorf("route = %q, err = %v, want a", route, err)
	}
}

func TestTextArgumentsTakeTheDeclaredType(t *testing.T) {
	specs := []ToolSpec{{Name: "set", Parameters: map[string]any{"properties": map[string]any{
		"level": map[string]any{"type": "number"}, "count": map[string]any{"type": "integer"},
		"on": map[string]any{"type": "boolean"}, "room": map[string]any{"type": "string"},
	}}}}
	for _, tt := range []struct {
		arg       string
		sent, got any
	}{
		{"level", "30", 30.0}, {"level", "30.5", 30.5}, {"count", "4", 4.0}, {"on", "true", true},
		// Anything not exactly a value of the declared type is the tool's to refuse.
		{"count", "4.5", "4.5"}, {"level", "30%", "30%"}, {"level", "NaN", "NaN"}, {"level", "true", "true"},
		{"on", "1", "1"}, {"room", "30", "30"}, {"other", "30", "30"},
	} {
		calls := []ToolCall{{Name: "set", Arguments: map[string]any{tt.arg: tt.sent}}}
		typeArguments(calls, specs)
		if got := calls[0].Arguments[tt.arg]; got != tt.got {
			t.Errorf("%s = %v became %v (%T), want %v", tt.arg, tt.sent, got, got, tt.got)
		}
	}
}
