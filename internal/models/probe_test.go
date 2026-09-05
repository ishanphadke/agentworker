package models

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// probeServer stands in for an OpenAI-compatible server whose one model
// behaves per behaviour, so each branch of the probe can be reached with a
// canned answer rather than a live model:
//
//   - good: valid enum, the right tool with usable arguments, prose when
//     none fits
//   - bad-enum: a route outside the declared enum
//   - prose: never calls a tool
//   - wrong-tool: send_email for everything
//   - trigger-happy: the right tool when one fits, get_weather when none
//     does, which is what the spike measured on llama3.2:3b
//   - no-tools: the server refuses a request carrying tools
//   - embedding: the server refuses chat and answers embeddings
func probeServer(t *testing.T, behaviour string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/chat/completions":
			var req struct {
				Messages []struct {
					Role    string `json:"role"`
					Content string `json:"content"`
				} `json:"messages"`
				Tools          []json.RawMessage `json:"tools"`
				ResponseFormat json.RawMessage   `json:"response_format"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decoding the chat request: %v", err)
			}
			if behaviour == "embedding" {
				w.WriteHeader(http.StatusBadRequest)
				w.Write([]byte(`{"error":{"message":"\"probe\" does not support chat","type":"api_error"}}`))
				return
			}
			if req.ResponseFormat != nil {
				route := "billing"
				if behaviour == "bad-enum" {
					route = "refund"
				}
				w.Write([]byte(`{"choices":[{"message":{"content":"{\"route\":\"` + route + `\"}"}}]}`))
				return
			}
			if len(req.Tools) == 0 {
				t.Errorf("a chat request with neither response_format nor tools: %+v", req)
			}
			if behaviour == "no-tools" {
				w.WriteHeader(http.StatusBadRequest)
				w.Write([]byte(`{"error":{"message":"\"probe\" does not support tools","type":"api_error"}}`))
				return
			}
			user := req.Messages[len(req.Messages)-1].Content
			w.Write([]byte(cannedToolAnswer(behaviour, user)))
		case "/v1/embeddings":
			if behaviour != "embedding" {
				w.WriteHeader(http.StatusBadRequest)
				w.Write([]byte(`{"error":{"message":"\"probe\" does not support embeddings","type":"api_error"}}`))
				return
			}
			w.Write([]byte(`{"data":[{"index":0,"embedding":[0.1,0.2,0.3]}],"model":"probe"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// cannedToolAnswer is the tool-calling answer a model of the given
// behaviour gives to user, in the OpenAI response shape.
func cannedToolAnswer(behaviour, user string) string {
	call := func(name, args string) string {
		return `{"choices":[{"message":{"content":"","tool_calls":[{"id":"call_1","type":"function","function":{"name":"` + name + `","arguments":` + jsonString(args) + `}}]}}]}`
	}
	prose := `{"choices":[{"message":{"content":"Here is an answer in prose."}}]}`

	switch behaviour {
	case "prose":
		return prose
	case "wrong-tool":
		return call("send_email", `{"to":"someone@example.com","body":"hi"}`)
	}

	// good and trigger-happy agree on the prompts that need a tool.
	switch {
	case strings.Contains(user, "Paris"):
		return call("get_weather", `{"city":"Paris"}`)
	case strings.Contains(user, "17 plus 25"):
		return call("add", `{"a":17,"b":25}`)
	}
	if behaviour == "trigger-happy" {
		return call("get_weather", `{"city":"London"}`)
	}
	return prose
}

// jsonString JSON-encodes args as the string the OpenAI shape carries
// arguments in.
func jsonString(args string) string {
	enc, _ := json.Marshal(args)
	return string(enc)
}

func TestProbeReportsOnlyWhatItMeasured(t *testing.T) {
	tests := []struct {
		behaviour string
		check     func(t *testing.T, r Report)
	}{
		{
			behaviour: "good",
			check: func(t *testing.T, r Report) {
				wantMeasured(t, "structured output", r.StructuredOutput, true)
				wantMeasured(t, "tool calling", r.ToolCalling, true)
				wantMeasured(t, "restraint", r.Restraint, true)
				if r.Embeddings.Measured {
					t.Errorf("embeddings were probed on a model that chats: %+v", r.Embeddings)
				}
			},
		},
		{
			behaviour: "bad-enum",
			check: func(t *testing.T, r Report) {
				wantMeasured(t, "structured output", r.StructuredOutput, false)
				if !strings.Contains(r.StructuredOutput.Detail, `"refund"`) {
					t.Errorf("structured output detail does not name the bad value: %q", r.StructuredOutput.Detail)
				}
			},
		},
		{
			behaviour: "prose",
			check: func(t *testing.T, r Report) {
				wantMeasured(t, "tool calling", r.ToolCalling, false)
				if !strings.Contains(r.ToolCalling.Detail, "in prose instead of calling get_weather") {
					t.Errorf("tool calling detail = %q, want it to say the model answered in prose", r.ToolCalling.Detail)
				}
				wantMeasured(t, "restraint", r.Restraint, true)
			},
		},
		{
			behaviour: "wrong-tool",
			check: func(t *testing.T, r Report) {
				wantMeasured(t, "tool calling", r.ToolCalling, false)
				if !strings.Contains(r.ToolCalling.Detail, "called send_email") || !strings.Contains(r.ToolCalling.Detail, "wanted get_weather") {
					t.Errorf("tool calling detail = %q, want the wrong tool and the right one", r.ToolCalling.Detail)
				}
				wantMeasured(t, "restraint", r.Restraint, false)
			},
		},
		{
			behaviour: "trigger-happy",
			check: func(t *testing.T, r Report) {
				wantMeasured(t, "tool calling", r.ToolCalling, true)
				wantMeasured(t, "restraint", r.Restraint, false)
				if !strings.Contains(r.Restraint.Detail, `called get_weather on "Who wrote Pride and Prejudice?"`) {
					t.Errorf("restraint detail = %q, want the spurious call named", r.Restraint.Detail)
				}
			},
		},
		{
			behaviour: "no-tools",
			check: func(t *testing.T, r Report) {
				wantMeasured(t, "structured output", r.StructuredOutput, true)
				wantMeasured(t, "tool calling", r.ToolCalling, false)
				if !strings.Contains(r.ToolCalling.Detail, "status 400") {
					t.Errorf("tool calling detail = %q, want the server's refusal", r.ToolCalling.Detail)
				}
				if r.Restraint.Measured {
					t.Errorf("restraint claims a measurement the server refused: %+v", r.Restraint)
				}
				if r.Embeddings.Measured {
					t.Errorf("embeddings were probed on a model that chats: %+v", r.Embeddings)
				}
			},
		},
		{
			behaviour: "embedding",
			check: func(t *testing.T, r Report) {
				wantMeasured(t, "structured output", r.StructuredOutput, false)
				wantMeasured(t, "tool calling", r.ToolCalling, false)
				if r.Restraint.Measured {
					t.Errorf("restraint claims a measurement the server refused: %+v", r.Restraint)
				}
				wantMeasured(t, "embeddings", r.Embeddings, true)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.behaviour, func(t *testing.T) {
			srv := probeServer(t, tt.behaviour)
			p := &Prober{BaseURL: srv.URL + "/v1"}
			r, err := p.Probe(context.Background(), "probe")
			if err != nil {
				t.Fatalf("Probe: %v", err)
			}
			if r.Model != "probe" || r.ProbedAt.IsZero() {
				t.Errorf("report lacks identity: %+v", r)
			}
			tt.check(t, r)
		})
	}
}

// wantMeasured checks one capability was measured and came out as ok.
func wantMeasured(t *testing.T, name string, c Capability, ok bool) {
	t.Helper()
	if !c.Measured {
		t.Errorf("%s was not measured (%q), want it measured", name, c.Detail)
		return
	}
	if c.OK != ok {
		t.Errorf("%s ok = %v (%q), want %v", name, c.OK, c.Detail, ok)
	}
}

// A server that is not there is an error, not a report saying no to
// everything: nothing was measured, so nothing may be claimed or cached.
func TestProbeFailsWhenTheServerIsUnreachable(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	p := &Prober{BaseURL: srv.URL + "/v1"}
	if _, err := p.Probe(context.Background(), "probe"); err == nil {
		t.Fatal("Probe against a closed server returned a report, want an error")
	}
}

func TestListOllama(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/tags" {
			http.NotFound(w, r)
			return
		}
		w.Write([]byte(`{"models":[{"name":"llama3.2:3b","model":"llama3.2:3b","digest":"sha256:aaa","size":2019393189},{"name":"nomic-embed-text:latest","digest":"sha256:bbb","size":274302450}]}`))
	}))
	t.Cleanup(srv.Close)

	// The OpenAI-compatible base is /v1 under Ollama's own root, which is
	// where the model list lives.
	got, err := ListOllama(context.Background(), srv.Client(), srv.URL+"/v1")
	if err != nil {
		t.Fatalf("ListOllama: %v", err)
	}
	want := []OllamaModel{
		{Name: "llama3.2:3b", Digest: "sha256:aaa", Size: 2019393189},
		{Name: "nomic-embed-text:latest", Digest: "sha256:bbb", Size: 274302450},
	}
	if len(got) != len(want) {
		t.Fatalf("ListOllama = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("model %d = %+v, want %+v", i, got[i], want[i])
		}
	}

	// An OpenAI-compatible server that is not Ollama has no /api/tags,
	// and that is "no Ollama here" rather than an empty list.
	plain := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(plain.Close)
	if _, err := ListOllama(context.Background(), plain.Client(), plain.URL+"/v1"); err == nil {
		t.Error("ListOllama against a server with no /api/tags returned a list, want an error")
	}
}

func TestOllamaRoot(t *testing.T) {
	for in, want := range map[string]string{
		"":                          "http://localhost:11434",
		"http://localhost:11434/v1": "http://localhost:11434",
		"http://box:11434/v1/":      "http://box:11434",
		"http://box:8080":           "http://box:8080",
	} {
		if got := OllamaRoot(in); got != want {
			t.Errorf("OllamaRoot(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestProberSendsTheCredentialOnEveryRequest covers the third client. The
// probe is what "agentworker init" runs, so an endpoint it cannot
// authenticate to is an endpoint init reports as capable of nothing.
//
// Every request is checked rather than the last one, because the probe
// makes five per model across two paths (chat and embeddings) and a
// credential attached to one of them is a probe that still fails.
func TestProberSendsTheCredentialOnEveryRequest(t *testing.T) {
	var mu sync.Mutex
	var seen []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.URL.Path+" "+r.Header.Get("Authorization"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/chat/completions":
			// A refusal on both chat paths is what sends the probe on to
			// the embeddings request, so all three paths get exercised.
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte(`{"error":{"message":"chat unsupported","type":"api_error"}}`))
		case "/embeddings":
			w.Write([]byte(`{"model":"probe","data":[{"index":0,"embedding":[0.1,0.2]}]}`))
		default:
			t.Errorf("unexpected path %q", r.URL.Path)
		}
	}))
	defer srv.Close()

	p := &Prober{BaseURL: srv.URL, APIKey: NewCredential(testSecret)}
	if _, err := p.Probe(context.Background(), "probe"); err != nil {
		t.Fatalf("Probe: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seen) == 0 {
		t.Fatal("the probe made no requests")
	}
	paths := map[string]bool{}
	for _, s := range seen {
		path, auth, _ := strings.Cut(s, " ")
		paths[path] = true
		if auth != "Bearer "+testSecret {
			t.Errorf("%s carried Authorization %q, want the bearer token", path, auth)
		}
	}
	if !paths["/chat/completions"] || !paths["/embeddings"] {
		t.Errorf("the probe reached %v, want both the chat and the embeddings path", paths)
	}
}

// TestProberSendsNoAuthorizationHeaderWithoutACredential keeps init's
// ordinary local run on the request it already made.
func TestProberSendsNoAuthorizationHeaderWithoutACredential(t *testing.T) {
	var mu sync.Mutex
	authed := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if len(r.Header.Values("Authorization")) != 0 {
			authed++
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"choices":[{"message":{"content":"{\"route\":\"billing\"}"}}]}`))
	}))
	defer srv.Close()

	p := &Prober{BaseURL: srv.URL}
	if _, err := p.Probe(context.Background(), "probe"); err != nil {
		t.Fatalf("Probe: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if authed != 0 {
		t.Errorf("%d requests carried an Authorization header, want none", authed)
	}
}

// TestListOllamaRedactsTheURLQuery covers the one error in this file that
// interpolates the base URL rather than letting http.Client build it.
func TestListOllamaRedactsTheURLQuery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	_, err := ListOllama(context.Background(), srv.Client(), srv.URL+"/v1?api-key="+testSecret)
	if err == nil {
		t.Fatal("ListOllama succeeded against a 404, want it to fail")
	}
	if strings.Contains(err.Error(), testSecret) {
		t.Errorf("error carries the key from the URL query: %v", err)
	}
}

// The probe holds a tighter bound than the general one, because every
// answer it reads is a fixed short shape. Over it the probe errors rather
// than truncating: a truncated body would decode as a malformed envelope
// and be reported as a model that answered badly, which is a verdict
// about the model that nothing measured.
func TestProbeRefusesAnOversizedResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"choices":[{"message":{"content":"%s"}}]}`, strings.Repeat("x", probeResponseLimit))
	}))
	defer srv.Close()

	p := &Prober{BaseURL: srv.URL}
	if _, err := p.Probe(context.Background(), "probe"); err == nil {
		t.Fatal("Probe succeeded on a response over the limit, want it to fail")
	} else {
		var limitErr *ResponseLimitError
		if !errors.As(err, &limitErr) {
			t.Fatalf("err = %v (%T), want a *ResponseLimitError", err, err)
		}
		if limitErr.Limit != probeResponseLimit {
			t.Errorf("ResponseLimitError.Limit = %d, want %d", limitErr.Limit, probeResponseLimit)
		}
	}
}

// ListOllama reads the same bound. It used to decode through a limited
// reader, which reported an over-long list as a server that is not Ollama
// rather than as a list too big to read.
func TestListOllamaRefusesAnOversizedResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"models":[{"name":"%s"}]}`, strings.Repeat("m", probeResponseLimit))
	}))
	defer srv.Close()

	_, err := ListOllama(context.Background(), srv.Client(), srv.URL)
	var limitErr *ResponseLimitError
	if !errors.As(err, &limitErr) {
		t.Fatalf("err = %v (%T), want a *ResponseLimitError", err, err)
	}
	if limitErr.Path != tagsPath {
		t.Errorf("ResponseLimitError.Path = %q, want %q", limitErr.Path, tagsPath)
	}
}
