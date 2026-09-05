package models

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

// No live model is reachable from this sandbox, so everything here runs
// against an httptest server standing in for an OpenAI-compatible
// endpoint, the same honesty constraint runner_test.go states.

// A tool call goes back out in the shape it came in: a function-typed
// entry whose arguments are a JSON string holding JSON. Anything else and
// the provider rejects the assistant turn a resumed loop replays.
func TestToolCallMarshalsInTheWireShape(t *testing.T) {
	encoded, err := json.Marshal(ToolCall{ID: "c1", Name: "add", Arguments: map[string]any{"a": 2, "b": 3}})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	var got struct {
		ID       string `json:"id"`
		Type     string `json:"type"`
		Function struct {
			Name      string `json:"name"`
			Arguments string `json:"arguments"`
		} `json:"function"`
	}
	if err := json.Unmarshal(encoded, &got); err != nil {
		t.Fatalf("the encoding is not the wire shape: %v (%s)", err, encoded)
	}
	if got.ID != "c1" || got.Type != "function" || got.Function.Name != "add" {
		t.Errorf("encoded call = %+v, want the function-typed entry for add", got)
	}
	if got.Function.Arguments != `{"a":2,"b":3}` {
		t.Errorf("arguments = %q, want the JSON string holding JSON the protocol defines", got.Function.Arguments)
	}
}

// A call with no arguments sends an empty object rather than null, so a
// replayed turn never claims the model passed nothing where it passed an
// empty set.
func TestToolCallWithNoArgumentsMarshalsAnEmptyObject(t *testing.T) {
	encoded, err := json.Marshal(ToolCall{ID: "c1", Name: "ping"})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if !strings.Contains(string(encoded), `"arguments":"{}"`) {
		t.Errorf("encoded call = %s, want empty-object arguments", encoded)
	}
}

// The round trip is what a park depends on: a conversation stored between
// two processes has to come back as the one the provider already accepted.
func TestToolCallRoundTripsThroughJSON(t *testing.T) {
	want := ToolCall{ID: "c1", Name: "add", Arguments: map[string]any{"a": float64(2), "b": float64(3)}}
	encoded, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var got ToolCall
	if err := json.Unmarshal(encoded, &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("round trip gave %#v, want %#v", got, want)
	}
}

// A message carries the two tool fields only when it has them, so an
// ordinary user turn goes out exactly as it did before they existed.
func TestMessageOmitsTheToolFieldsWhenUnused(t *testing.T) {
	encoded, err := json.Marshal(Message{Role: RoleUser, Content: "hello"})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if got, want := string(encoded), `{"role":"user","content":"hello"}`; got != want {
		t.Errorf("encoded message = %s, want %s", got, want)
	}
}

func TestToolResultQuotesTheCallItAnswers(t *testing.T) {
	m := ToolResult(ToolCall{ID: "c7", Name: "add"}, `{"sum":5}`)
	if m.Role != RoleTool || m.ToolCallID != "c7" || m.Content != `{"sum":5}` {
		t.Errorf("ToolResult = %+v, want a tool turn answering c7", m)
	}
	encoded, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if !strings.Contains(string(encoded), `"tool_call_id":"c7"`) {
		t.Errorf("encoded tool result = %s, want it to quote the call id", encoded)
	}
}

func TestAssistantTurnCarriesTheCallsItAskedFor(t *testing.T) {
	turn := Turn{Content: "", ToolCalls: []ToolCall{{ID: "c1", Name: "add"}}}
	m := turn.Assistant()
	if m.Role != RoleAssistant || len(m.ToolCalls) != 1 || m.ToolCalls[0].ID != "c1" {
		t.Errorf("Assistant() = %+v, want the assistant turn with its calls", m)
	}
}

// Converse is the only exported way to reach a tools array, and it builds
// one through permissions.VisibleTools. A bare deny hides its tool from
// the bytes on the wire; a scoped deny leaves it there to be blocked at
// evaluation instead.
func TestConverseNeverSendsABareDeniedTool(t *testing.T) {
	r, ts := newToolServer(t, `{"choices":[{"message":{"content":"ok"}}],"usage":{"total_tokens":3}}`)

	if _, err := r.Converse(context.Background(), "llama", []Message{{Role: RoleUser, Content: "hi"}},
		rules(t, "send_email", "shell(rm*)"), sampleTools()); err != nil {
		t.Fatalf("Converse: %v", err)
	}

	if got, want := ts.sentTools(t), []string{"get_weather", "shell"}; !reflect.DeepEqual(got, want) {
		t.Errorf("tools on the wire = %v, want %v: a bare deny hides its tool and a scoped one does not", got, want)
	}
}

// What comes back is what the loop iterates on: the calls, the text, and
// what the server said the call cost.
func TestConverseReturnsCallsAndUsage(t *testing.T) {
	r, _ := newToolServer(t, `{"choices":[{"message":{"content":"","tool_calls":[{"id":"c1","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Paris\"}"}}]}}],"usage":{"prompt_tokens":11,"completion_tokens":4,"total_tokens":15}}`)

	turn, err := r.Converse(context.Background(), "llama", []Message{{Role: RoleUser, Content: "hi"}}, rules(t), sampleTools())
	if err != nil {
		t.Fatalf("Converse: %v", err)
	}
	if len(turn.ToolCalls) != 1 || turn.ToolCalls[0].Name != "get_weather" {
		t.Fatalf("ToolCalls = %+v, want the one call the server asked for", turn.ToolCalls)
	}
	if got, want := turn.ToolCalls[0].Arguments, map[string]any{"city": "Paris"}; !reflect.DeepEqual(got, want) {
		t.Errorf("arguments = %#v, want %#v", got, want)
	}
	if turn.Usage == nil || turn.Usage.TotalTokens != 15 {
		t.Errorf("Usage = %+v, want the 15 tokens the server reported", turn.Usage)
	}
}

// A server that counted nothing reports nothing, so a budgeted caller can
// tell "free" from "unmeasured" and refuse to count zero.
func TestConverseReportsNoUsageWhenTheServerCountedNothing(t *testing.T) {
	r, _ := newToolServer(t, `{"choices":[{"message":{"content":"ok"}}]}`)

	turn, err := r.Converse(context.Background(), "llama", []Message{{Role: RoleUser, Content: "hi"}}, rules(t), sampleTools())
	if err != nil {
		t.Fatalf("Converse: %v", err)
	}
	if turn.Usage != nil {
		t.Errorf("Usage = %+v, want nil", turn.Usage)
	}
}

// A definition names an alias and each machine says what it means, the
// same resolution a model node gets, so an agent node is portable the same
// way.
func TestConverseResolvesTheModelAlias(t *testing.T) {
	r, ts := newToolServer(t, `{"choices":[{"message":{"content":"ok"}}],"usage":{"total_tokens":3}}`)
	r.Aliases = Aliases{"smart": "qwen2.5:14b"}

	if _, err := r.Converse(context.Background(), "smart", []Message{{Role: RoleUser, Content: "hi"}}, rules(t), sampleTools()); err != nil {
		t.Fatalf("Converse: %v", err)
	}

	ts.mu.Lock()
	body := string(ts.body)
	ts.mu.Unlock()
	if !strings.Contains(body, `"model":"qwen2.5:14b"`) {
		t.Errorf("request = %s, want the alias resolved to the installed model", body)
	}
}

func TestConverseRejectsAnEmptyConversation(t *testing.T) {
	r, _ := newToolServer(t, `{"choices":[{"message":{"content":"ok"}}]}`)
	if _, err := r.Converse(context.Background(), "llama", nil, rules(t), sampleTools()); err == nil {
		t.Error("want an error: a conversation with no messages has nothing to answer")
	}
}
