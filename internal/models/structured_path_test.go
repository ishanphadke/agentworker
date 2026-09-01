package models

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// The structured-output path must not change because tool calling exists.
//
// complete serves both paths, and a request that offered no tools is the
// structured-output one. There an answer carrying no content is a protocol
// failure whatever else the server volunteered, and a tool_calls array is
// not that call's business to read or to fail on. A server is free to send
// one unasked, and several do.
//
// Reading every response with the tools reader would cost three things,
// each verified against origin/main before this test was written: a node
// with no output_schema would report success while writing nothing, a node
// with one would spend its repair attempts re-prompting for something no
// re-prompt can fix, and an answer whose content was perfectly good would
// fail outright because the array beside it was malformed.
func TestCompleteKeepsTheStructuredPathWhenNoToolsWereOffered(t *testing.T) {
	const callWithNoName = `{"choices":[{"message":{"content":%q,"tool_calls":[{"id":"c1","type":"function","function":{"name":"","arguments":"{}"}}]}}]}`
	const goodCall = `{"choices":[{"message":{"content":%q,"tool_calls":[{"id":"c1","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Paris\"}"}}]}}]}`

	cases := []struct {
		name    string
		body    string
		schema  bool
		wantErr string
		wantN   int
	}{
		{
			name:    "no schema, empty content beside a tool call",
			body:    `{"choices":[{"message":{"content":"","tool_calls":[{"id":"c1","type":"function","function":{"name":"get_weather","arguments":"{}"}}]}}]}`,
			wantErr: "response has empty content",
			wantN:   1,
		},
		{
			name:    "schema, empty content beside a tool call",
			body:    `{"choices":[{"message":{"content":"","tool_calls":[{"id":"c1","type":"function","function":{"name":"get_weather","arguments":"{}"}}]}}]}`,
			schema:  true,
			wantErr: "response has empty content",
			wantN:   1,
		},
		{
			name:  "good content beside an unreadable tool call",
			body:  strings.Replace(callWithNoName, "%q", `"a summary"`, 1),
			wantN: 1,
		},
		{
			name:  "good content beside a readable tool call",
			body:  strings.Replace(goodCall, "%q", `"a summary"`, 1),
			wantN: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				w.Header().Set("Content-Type", "application/json")
				w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			n := &engine.Node{ID: "summarize", Kind: engine.KindModel, Model: &engine.ModelNode{Model: "smart", Prompt: "Summarize."}}
			if tc.schema {
				n.Model.OutputSchema = map[string]any{
					"type":       "object",
					"properties": map[string]any{"summary": map[string]any{"type": "string"}},
					"required":   []any{"summary"},
				}
				n.Model.Outputs = map[string]string{"summary": "out"}
			}

			_, err := (&Runner{BaseURL: srv.URL}).Run(context.Background(), n, nil)
			switch {
			case tc.wantErr == "" && err != nil:
				t.Errorf("Run: %v, want it to succeed: the tool_calls array beside good content is not this path's to read", err)
			case tc.wantErr != "" && err == nil:
				t.Errorf("Run succeeded, want %q: an answer with no content is a protocol failure whatever else came with it", tc.wantErr)
			case tc.wantErr != "" && !strings.Contains(err.Error(), tc.wantErr):
				t.Errorf("Run: %v, want it to mention %q", err, tc.wantErr)
			}
			if calls != tc.wantN {
				t.Errorf("server saw %d calls, want %d: a failure no re-prompt can fix must not be repaired", calls, tc.wantN)
			}
		})
	}
}
