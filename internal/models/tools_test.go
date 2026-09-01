package models

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/ishanphadke/agentworker/internal/permissions"
)

// The corpus is the spike's (internal/models/spike-tool-calling.md), plus
// a shell tool, because a scoped deny is what a shell tool is usually
// gated by and the two deny forms have to be told apart here.
func sampleTools() []ToolSpec {
	return []ToolSpec{
		{
			Name:        "get_weather",
			Description: "Get the current weather for a city.",
			Parameters: map[string]any{
				"type":                 "object",
				"properties":           map[string]any{"city": map[string]any{"type": "string"}},
				"required":             []any{"city"},
				"additionalProperties": false,
			},
		},
		{
			Name:        "send_email",
			Description: "Send an email to a recipient.",
			Parameters: map[string]any{
				"type":                 "object",
				"properties":           map[string]any{"to": map[string]any{"type": "string"}},
				"required":             []any{"to"},
				"additionalProperties": false,
			},
		},
		{
			Name:        "shell",
			Description: "Run a shell command.",
			Parameters: map[string]any{
				"type":                 "object",
				"properties":           map[string]any{"command": map[string]any{"type": "string"}},
				"required":             []any{"command"},
				"additionalProperties": false,
			},
		},
	}
}

func rules(t *testing.T, deny ...string) permissions.RuleSet {
	t.Helper()
	rs, err := permissions.ParseRuleSet(deny, nil, nil)
	if err != nil {
		t.Fatalf("parsing rules %v: %v", deny, err)
	}
	return rs
}

func toolNames(defs []toolDefinition) []string {
	names := make([]string, 0, len(defs))
	for _, def := range defs {
		names = append(names, def.Function.Name)
	}
	return names
}

// toolServer is an OpenAI-compatible endpoint that answers with one canned
// body and keeps the raw request bytes. Tests assert against those bytes
// rather than against a chatRequest value, because what a denied tool must
// stay out of is the body on the wire.
type toolServer struct {
	mu   sync.Mutex
	body []byte
}

func newToolServer(t *testing.T, response string) (*Runner, *toolServer) {
	t.Helper()
	ts := &toolServer{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("reading request body: %v", err)
		}
		ts.mu.Lock()
		ts.body = raw
		ts.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write([]byte(response)); err != nil {
			t.Errorf("writing response: %v", err)
		}
	}))
	t.Cleanup(srv.Close)
	return &Runner{BaseURL: srv.URL}, ts
}

// sentTools reads the tool names back out of the raw request, so a field
// that never marshalled reads as absent here rather than as present in a
// struct nobody sent.
func (ts *toolServer) sentTools(t *testing.T) []string {
	t.Helper()
	ts.mu.Lock()
	defer ts.mu.Unlock()

	var body struct {
		Tools []struct {
			Type     string `json:"type"`
			Function struct {
				Name string `json:"name"`
			} `json:"function"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(ts.body, &body); err != nil {
		t.Fatalf("decoding the request the client sent: %v", err)
	}
	names := make([]string, 0, len(body.Tools))
	for _, tool := range body.Tools {
		if tool.Type != "function" {
			t.Errorf("tool %q sent with type %q, want function", tool.Function.Name, tool.Type)
		}
		names = append(names, tool.Function.Name)
	}
	return names
}

func call(t *testing.T, r *Runner, req chatRequest) completion {
	t.Helper()
	c, err := r.complete(context.Background(), req)
	if err != nil {
		t.Fatalf("complete: %v", err)
	}
	return c
}

// 1. Every tool is offered as an OpenAI-style function, carrying its own
// parameters schema. That per-tool schema is the reason the spike chose
// this mechanism, so it is the thing worth asserting.
func TestBuildToolRequestOffersEachToolAsAFunction(t *testing.T) {
	specs := sampleTools()
	req := buildToolRequest("smart", initialMessages("what is the weather in Paris?", nil), permissions.RuleSet{}, specs)

	if got, want := toolNames(req.Tools), []string{"get_weather", "send_email", "shell"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("tools = %v, want %v", got, want)
	}
	for i, def := range req.Tools {
		if def.Type != "function" {
			t.Errorf("tools[%d].type = %q, want function", i, def.Type)
		}
		if def.Function.Description != specs[i].Description {
			t.Errorf("tools[%d].function.description = %q, want %q", i, def.Function.Description, specs[i].Description)
		}
		if !reflect.DeepEqual(def.Function.Parameters, specs[i].Parameters) {
			t.Errorf("tools[%d].function.parameters = %v, want %v", i, def.Function.Parameters, specs[i].Parameters)
		}
	}
	if req.ResponseFormat != nil {
		t.Errorf("ResponseFormat = %+v, want nil: a tools request asks for a call, not a schema-constrained answer", req.ResponseFormat)
	}
}

// 2. A tool with no arguments still carries a schema, because a provider
// with none to constrain against may invent arguments for it.
func TestBuildToolRequestSendsASchemaForAToolWithNoArguments(t *testing.T) {
	req := buildToolRequest("smart", initialMessages("what time is it?", nil), permissions.RuleSet{}, []ToolSpec{{Name: "now"}})

	if len(req.Tools) != 1 {
		t.Fatalf("tools = %v, want one entry", toolNames(req.Tools))
	}
	params := req.Tools[0].Function.Parameters
	if params == nil {
		t.Fatalf("tools[0].function.parameters is nil, want an empty object schema")
	}
	if params["type"] != "object" {
		t.Errorf("parameters[type] = %v, want object", params["type"])
	}

	body, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshalling: %v", err)
	}
	if !strings.Contains(string(body), `"parameters":{`) {
		t.Errorf("request body omits the parameters schema: %s", body)
	}
}

// 3. No tools means no tools array at all. An empty one is a thing some
// servers reject, and it says something different from saying nothing.
func TestBuildToolRequestOmitsTheArrayWhenThereAreNoTools(t *testing.T) {
	body, err := json.Marshal(buildToolRequest("smart", initialMessages("hello", nil), permissions.RuleSet{}, nil))
	if err != nil {
		t.Fatalf("marshalling: %v", err)
	}
	if strings.Contains(string(body), `"tools"`) {
		t.Errorf("request body carries a tools array with no tools to offer: %s", body)
	}
}

// 4. agentworker-2je: a bare deny hides its tool from the model, and a
// scoped deny hides nothing.
func TestBuildToolRequestHidesABareDeniedToolAndKeepsAScopedOne(t *testing.T) {
	req := buildToolRequest("smart", initialMessages("email alice about the outage", nil),
		rules(t, "send_email", "shell(rm *)"), sampleTools())

	got := toolNames(req.Tools)
	if want := []string{"get_weather", "shell"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("tools = %v, want %v: a bare deny hides its tool and a scoped deny does not", got, want)
	}
}

// 5. Every tool hidden is the same as no tools: the array is omitted
// rather than sent empty.
func TestBuildToolRequestOmitsTheArrayWhenEveryToolIsHidden(t *testing.T) {
	req := buildToolRequest("smart", initialMessages("do something", nil),
		rules(t, "get_weather", "send_email", "shell"), sampleTools())

	if req.Tools != nil {
		t.Fatalf("tools = %v, want none: every tool is bare-denied", toolNames(req.Tools))
	}
}

// 6. agentworker-2je's acceptance, on the wire: the body the client
// actually sends never names a bare-denied tool.
func TestCompleteNeverSendsABareDeniedTool(t *testing.T) {
	r, ts := newToolServer(t, `{"choices":[{"message":{"content":"I cannot do that."}}]}`)
	req := buildToolRequest("smart", initialMessages("email alice about the outage", nil),
		rules(t, "send_email"), sampleTools())
	call(t, r, req)

	sent := ts.sentTools(t)
	for _, name := range sent {
		if name == "send_email" {
			t.Fatalf("the request advertised send_email, which a bare deny rule hides: tools = %v", sent)
		}
	}
	if want := []string{"get_weather", "shell"}; !reflect.DeepEqual(sent, want) {
		t.Fatalf("tools on the wire = %v, want %v", sent, want)
	}
}

// 7. The other half of the round trip: a tool call comes back parsed,
// with its arguments decoded into the values a dispatcher takes.
func TestCompleteParsesAToolCall(t *testing.T) {
	r, _ := newToolServer(t, `{"choices":[{"message":{"content":"","tool_calls":[
		{"id":"call_1","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Paris\"}"}}
	]}}]}`)
	c := call(t, r, buildToolRequest("smart", initialMessages("weather in Paris?", nil), permissions.RuleSet{}, sampleTools()))

	if len(c.toolCalls) != 1 {
		t.Fatalf("toolCalls = %+v, want one", c.toolCalls)
	}
	got := c.toolCalls[0]
	want := ToolCall{ID: "call_1", Name: "get_weather", Arguments: map[string]any{"city": "Paris"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("toolCalls[0] = %+v, want %+v", got, want)
	}
	if c.content != "" {
		t.Errorf("content = %q, want empty: this answer was a call", c.content)
	}
}

// 8. Some servers send the arguments object directly rather than as a
// JSON string holding JSON. Both are the same call.
func TestCompleteParsesArgumentsSentAsAnObject(t *testing.T) {
	r, _ := newToolServer(t, `{"choices":[{"message":{"tool_calls":[
		{"id":"call_9","function":{"name":"get_weather","arguments":{"city":"Tokyo"}}}
	]}}]}`)
	c := call(t, r, buildToolRequest("smart", initialMessages("is it raining in Tokyo?", nil), permissions.RuleSet{}, sampleTools()))

	if len(c.toolCalls) != 1 {
		t.Fatalf("toolCalls = %+v, want one", c.toolCalls)
	}
	if got, want := c.toolCalls[0].Arguments, (map[string]any{"city": "Tokyo"}); !reflect.DeepEqual(got, want) {
		t.Errorf("Arguments = %v, want %v", got, want)
	}
}

// 9. A turn may carry several calls. Dropping the rest here would hide
// them from whoever has to decide what to do about them.
func TestCompleteReadsEveryToolCallInATurn(t *testing.T) {
	r, _ := newToolServer(t, `{"choices":[{"message":{"tool_calls":[
		{"id":"a","function":{"name":"get_weather","arguments":"{\"city\":\"Paris\"}"}},
		{"id":"b","function":{"name":"get_weather","arguments":"{\"city\":\"Denver\"}"}}
	]}}]}`)
	c := call(t, r, buildToolRequest("smart", initialMessages("weather in Paris and Denver?", nil), permissions.RuleSet{}, sampleTools()))

	if len(c.toolCalls) != 2 {
		t.Fatalf("toolCalls = %+v, want two", c.toolCalls)
	}
	if c.toolCalls[0].Arguments["city"] != "Paris" || c.toolCalls[1].Arguments["city"] != "Denver" {
		t.Errorf("toolCalls = %+v, want Paris then Denver in order", c.toolCalls)
	}
}

// 10. A call nothing can be made of fails the round trip rather than
// reaching a dispatcher half-read.
func TestCompleteRejectsUnreadableToolCalls(t *testing.T) {
	for _, tc := range []struct {
		name     string
		response string
		want     string
	}{
		{
			name:     "arguments are not JSON",
			response: `{"choices":[{"message":{"tool_calls":[{"function":{"name":"get_weather","arguments":"city=Paris"}}]}}]}`,
			want:     "arguments are not a JSON object",
		},
		{
			name:     "arguments are a JSON value that is not an object",
			response: `{"choices":[{"message":{"tool_calls":[{"function":{"name":"get_weather","arguments":"[\"Paris\"]"}}]}}]}`,
			want:     "arguments are not a JSON object",
		},
		{
			name:     "the call names no tool",
			response: `{"choices":[{"message":{"tool_calls":[{"id":"call_1","function":{"arguments":"{}"}}]}}]}`,
			want:     "names no tool",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := newToolServer(t, tc.response)
			_, err := r.complete(context.Background(), buildToolRequest("smart", initialMessages("go", nil), permissions.RuleSet{}, sampleTools()))
			if err == nil {
				t.Fatalf("complete succeeded on %s", tc.name)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %v, want it to mention %q", err, tc.want)
			}
		})
	}
}

// 11. A call with nothing to pass is a call, not a failure, and its
// arguments are an empty map rather than nil.
func TestCompleteParsesACallWithNoArguments(t *testing.T) {
	for _, arguments := range []string{`""`, `"{}"`, `{}`, `null`} {
		t.Run(arguments, func(t *testing.T) {
			r, _ := newToolServer(t, `{"choices":[{"message":{"tool_calls":[{"id":"call_1","function":{"name":"now","arguments":`+arguments+`}}]}}]}`)
			c := call(t, r, buildToolRequest("smart", initialMessages("what time is it?", nil), permissions.RuleSet{}, []ToolSpec{{Name: "now"}}))

			if len(c.toolCalls) != 1 {
				t.Fatalf("toolCalls = %+v, want one", c.toolCalls)
			}
			args := c.toolCalls[0].Arguments
			if args == nil || len(args) != 0 {
				t.Errorf("Arguments = %v, want an empty map", args)
			}
		})
	}
}

// 12. Relaxing the empty-content rule for tool calls must not relax it
// for anything else: an answer with neither text nor a call is still the
// protocol failure it was.
func TestCompleteStillRejectsAnAnswerWithNeitherTextNorACall(t *testing.T) {
	r, _ := newToolServer(t, `{"choices":[{"message":{"content":""}}]}`)
	_, err := r.complete(context.Background(), buildToolRequest("smart", initialMessages("go", nil), permissions.RuleSet{}, sampleTools()))
	if err == nil {
		t.Fatal("complete succeeded on a response with no content and no tool calls")
	}
	if !strings.Contains(err.Error(), "empty content") {
		t.Errorf("error = %v, want it to mention empty content", err)
	}
}
