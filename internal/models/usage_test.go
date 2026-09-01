package models

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

// bodyServer answers every chat completion with body verbatim, so a test
// can say exactly what envelope complete is reading.
func bodyServer(t *testing.T, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// The usage object the OpenAI-compatible surface returns was decoded and
// dropped: chatResponse read choices and error and nothing else, so a
// budget had nothing to count. Ollama fills it on every non-streaming
// completion, which is the shape here.
func TestCompleteReportsTheUsageTheServerSent(t *testing.T) {
	srv := bodyServer(t, `{"choices":[{"message":{"content":"ok"}}],"usage":{"prompt_tokens":12,"completion_tokens":5,"total_tokens":17}}`)
	r := &Runner{BaseURL: srv.URL}

	c, err := r.complete(context.Background(), buildRequest("m", initialMessages("hi", nil), nil))
	if err != nil {
		t.Fatalf("complete: %v", err)
	}
	if c.content != "ok" {
		t.Errorf("content = %q, want ok", c.content)
	}
	if c.usage == nil {
		t.Fatal("usage = nil, want the counts the server sent")
	}
	if *c.usage != (Usage{PromptTokens: 12, CompletionTokens: 5, TotalTokens: 17}) {
		t.Errorf("usage = %+v, want {12 5 17}", *c.usage)
	}
}

// A server is not required to send usage, and a count that is absent must
// not look like a count of zero: a budget fed zeros never decrements, which
// DESIGN.md's "exhausting the budget is a failure" cannot survive. Absent
// is reported as nil, and so is a usage object with every count at zero,
// since a server that does not count says so either way.
func TestCompleteReportsNilUsageWhenTheServerCountsNothing(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{name: "no usage object", body: `{"choices":[{"message":{"content":"ok"}}]}`},
		{name: "usage of all zeros", body: `{"choices":[{"message":{"content":"ok"}}],"usage":{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0}}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := bodyServer(t, tt.body)
			r := &Runner{BaseURL: srv.URL}

			c, err := r.complete(context.Background(), buildRequest("m", initialMessages("hi", nil), nil))
			if err != nil {
				t.Fatalf("complete: %v", err)
			}
			if c.usage != nil {
				t.Errorf("usage = %+v, want nil: nothing here is a measurement a budget may subtract", *c.usage)
			}
		})
	}
}

// A count that is partly zero is still a count. Ollama's prompt_tokens can
// legitimately be small against a warm cache, and only a response with
// every field at zero is a server that did not count at all.
func TestCompleteKeepsAUsageWithSomeZeros(t *testing.T) {
	srv := bodyServer(t, `{"choices":[{"message":{"content":"ok"}}],"usage":{"prompt_tokens":0,"completion_tokens":3,"total_tokens":3}}`)
	r := &Runner{BaseURL: srv.URL}

	c, err := r.complete(context.Background(), buildRequest("m", initialMessages("hi", nil), nil))
	if err != nil {
		t.Fatalf("complete: %v", err)
	}
	if c.usage == nil || c.usage.CompletionTokens != 3 {
		t.Errorf("usage = %+v, want the three completion tokens kept", c.usage)
	}
}

// The repair loop is untouched by usage: send still hands resolve the
// content alone, and a model node's Run still lands the same writes.
func TestRunStillResolvesWhenTheServerSendsUsage(t *testing.T) {
	srv := bodyServer(t, `{"choices":[{"message":{"content":"{\"risk_level\":\"low\",\"risks\":[]}"}}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)
	r := &Runner{BaseURL: srv.URL}

	res, err := r.Run(context.Background(), assessNode(), nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Route != "low" {
		t.Errorf("Route = %q, want low", res.Route)
	}
}
