package models

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/permissions"
)

// emptyAnswer is one empty response written both ways, with the
// EmptyResponseError each transport must report for it.
type emptyAnswer struct {
	name   string
	whole  string
	chunks []string
	want   EmptyResponseError
	says   string
}

func emptyAnswers() []emptyAnswer {
	return []emptyAnswer{
		{
			name:  "reasoning only, under Ollama's name",
			whole: `{"choices":[{"message":{"content":"","reasoning":"think think"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":40,"total_tokens":45}}`,
			chunks: []string{
				`{"choices":[{"delta":{"role":"assistant","reasoning":"think "}}]}`,
				`{"choices":[{"delta":{"reasoning":"think"}}]}`,
				`{"choices":[{"delta":{},"finish_reason":"stop"}]}`,
				`{"choices":[],"usage":{"prompt_tokens":5,"completion_tokens":40,"total_tokens":45}}`,
			},
			want: EmptyResponseError{FinishReason: "stop", ReasoningChars: 11, Usage: &Usage{PromptTokens: 5, CompletionTokens: 40, TotalTokens: 45}},
			says: "finish_reason=stop, 0 content chars, 11 reasoning chars",
		},
		{
			name:  "reasoning only, under vLLM's name",
			whole: `{"choices":[{"message":{"content":"","reasoning_content":"héllo"},"finish_reason":"stop"}]}`,
			chunks: []string{
				`{"choices":[{"delta":{"reasoning_content":"hé"}}]}`,
				`{"choices":[{"delta":{"reasoning_content":"llo"},"finish_reason":"stop"}]}`,
			},
			want: EmptyResponseError{FinishReason: "stop", ReasoningChars: 5},
			says: "finish_reason=stop, 0 content chars, 5 reasoning chars",
		},
		{
			name:  "cut off at the length limit",
			whole: `{"choices":[{"message":{"content":"","reasoning":"abcd"},"finish_reason":"length"}]}`,
			chunks: []string{
				`{"choices":[{"delta":{"reasoning":"abcd"}}]}`,
				`{"choices":[{"delta":{},"finish_reason":"length"}]}`,
			},
			want: EmptyResponseError{FinishReason: "length", ReasoningChars: 4},
			says: "finish_reason=length, 0 content chars, 4 reasoning chars",
		},
		{
			name:  "a tool call signalled and none sent",
			whole: `{"choices":[{"message":{"content":""},"finish_reason":"tool_calls"}]}`,
			chunks: []string{
				`{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}`,
			},
			want: EmptyResponseError{FinishReason: "tool_calls"},
			says: "finish_reason=tool_calls, 0 content chars, 0 reasoning chars",
		},
		{
			// Some servers send the same thinking under both names. It is
			// counted once, under "reasoning", on both transports.
			name:  "reasoning under both names",
			whole: `{"choices":[{"message":{"content":"","reasoning":"abc","reasoning_content":"abc"},"finish_reason":"stop"}]}`,
			chunks: []string{
				`{"choices":[{"delta":{"reasoning":"ab","reasoning_content":"ab"}}]}`,
				`{"choices":[{"delta":{"reasoning":"c","reasoning_content":"c"},"finish_reason":"stop"}]}`,
			},
			want: EmptyResponseError{FinishReason: "stop", ReasoningChars: 3},
			says: "finish_reason=stop, 0 content chars, 3 reasoning chars",
		},
		{
			name:   "nothing said about why",
			whole:  `{"choices":[{"message":{"content":""}}]}`,
			chunks: []string{`{"choices":[{"delta":{"content":""}}]}`},
			want:   EmptyResponseError{},
			says:   "finish_reason not reported, 0 content chars, 0 reasoning chars",
		},
	}
}

// E1: an empty answer says what the response held instead, the same on
// both transports and on both readers, so a failure names a length
// cutoff, a reasoning-only turn or an unparsed tool call rather than
// just "empty content".
func TestAnEmptyAnswerSaysWhatItHeld(t *testing.T) {
	spec := []ToolSpec{{Name: "get_weather", Parameters: map[string]any{"type": "object"}}}
	for _, fx := range emptyAnswers() {
		for _, offer := range []struct {
			name  string
			tools []ToolSpec
		}{{"structured", nil}, {"tools", spec}} {
			t.Run(fx.name+"/"+offer.name, func(t *testing.T) {
				a := answer{tools: offer.tools}
				runners := map[string]*Runner{
					"whole":    {BaseURL: wholeServer(t, fx.whole).URL},
					"streamed": {BaseURL: sseServer(t, fx.chunks...).URL, Stream: func(Delta) {}},
				}
				for transport, r := range runners {
					_, err := r.complete(context.Background(), a.request("m"))
					var empty *EmptyResponseError
					if !errors.As(err, &empty) {
						t.Fatalf("%s: err = %v, want an *EmptyResponseError", transport, err)
					}
					if !reflect.DeepEqual(*empty, fx.want) {
						t.Errorf("%s: got %+v (usage %+v), want %+v (usage %+v)", transport, *empty, empty.Usage, fx.want, fx.want.Usage)
					}
					if !strings.Contains(err.Error(), "response has empty content") || !strings.Contains(err.Error(), fx.says) {
						t.Errorf("%s: err = %q, want it to say %q", transport, err, fx.says)
					}
				}
			})
		}
	}
}

func TestEmptyResponseErrorClassifiesItsShape(t *testing.T) {
	tests := []struct {
		err                           EmptyResponseError
		length, unparsed, thoughtOnly bool
	}{
		{err: EmptyResponseError{FinishReason: "stop", ReasoningChars: 3}, thoughtOnly: true},
		{err: EmptyResponseError{FinishReason: "stop"}},
		{err: EmptyResponseError{FinishReason: "length", ReasoningChars: 3}, length: true},
		{err: EmptyResponseError{FinishReason: "tool_calls"}, unparsed: true},
		{err: EmptyResponseError{FinishReason: "function_call"}, unparsed: true},
		{err: EmptyResponseError{ReasoningChars: 3}},
	}
	for _, tt := range tests {
		if got := tt.err.LengthCutoff(); got != tt.length {
			t.Errorf("%+v: LengthCutoff = %v, want %v", tt.err, got, tt.length)
		}
		if got := tt.err.UnparsedToolCall(); got != tt.unparsed {
			t.Errorf("%+v: UnparsedToolCall = %v, want %v", tt.err, got, tt.unparsed)
		}
		if got := tt.err.ThoughtOnly(); got != tt.thoughtOnly {
			t.Errorf("%+v: ThoughtOnly = %v, want %v", tt.err, got, tt.thoughtOnly)
		}
	}
}

// A turn that answered carries the server's reason for stopping, read off
// either transport, for the agent loop's transcript.
func TestATurnCarriesItsFinishReason(t *testing.T) {
	spec := []ToolSpec{{Name: "get_weather", Parameters: map[string]any{"type": "object"}}}
	whole := `{"choices":[{"message":{"content":"","tool_calls":[{"id":"a","type":"function","function":{"name":"get_weather","arguments":"{}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`
	chunks := []string{
		`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"a","function":{"name":"get_weather","arguments":"{}"}}]}}]}`,
		`{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}`,
		`{"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`,
	}
	runners := map[string]*Runner{
		"whole":    {BaseURL: wholeServer(t, whole).URL},
		"streamed": {BaseURL: sseServer(t, chunks...).URL, Stream: func(Delta) {}},
	}
	for transport, r := range runners {
		turn, err := r.Converse(context.Background(), "m", initialMessages("go", ""), permissions.RuleSet{}, spec)
		if err != nil {
			t.Fatalf("%s: Converse: %v", transport, err)
		}
		if turn.FinishReason != "tool_calls" {
			t.Errorf("%s: FinishReason = %q, want tool_calls", transport, turn.FinishReason)
		}
	}
}

// A tool call the server sent but nobody can read is reported as one
// that could not be parsed, which is what the agent loop fails on rather
// than asking again.
func TestAnUnreadableToolCallSaysItCouldNotBeParsed(t *testing.T) {
	spec := []ToolSpec{{Name: "get_weather", Parameters: map[string]any{"type": "object"}}}
	whole := `{"choices":[{"message":{"content":"","tool_calls":[{"id":"a","type":"function","function":{"name":"get_weather","arguments":"{not json"}}]},"finish_reason":"tool_calls"}]}`
	r := &Runner{BaseURL: wholeServer(t, whole).URL}
	_, err := r.Converse(context.Background(), "m", initialMessages("go", ""), permissions.RuleSet{}, spec)
	if err == nil || !strings.Contains(err.Error(), "tool call could not be parsed") {
		t.Fatalf("err = %v, want it to say the tool call could not be parsed", err)
	}
}
