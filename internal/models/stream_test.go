package models

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/permissions"
)

// No live model is reachable from a test, so everything here runs
// against an httptest server standing in for an OpenAI-compatible
// endpoint, the same honesty constraint runner_test.go states. The
// chunks the fixtures below send are the shapes the protocol defines:
// an opening chunk carrying the role and no text, text a fragment at a
// time, tool call arguments split mid-JSON, a usage chunk with no
// choices, and the [DONE] that closes the stream.

// answer is one logical response written both ways: the body a server
// sends whole, and the data: payloads a server streaming the same answer
// sends instead. Everything a caller gets back has to match across the
// two, which is what TestTheTwoTransportsAgreeOnTheSameAnswer asserts.
type answer struct {
	name string
	// tools is what the request offers, and it decides which reader
	// complete applies: nil is the structured-output path a model node
	// takes, non-nil the agent loop's.
	tools  []ToolSpec
	whole  string
	chunks []string
	// deltas is the text a consumer should see, in order.
	deltas []string
}

func sharedAnswers() []answer {
	return []answer{
		{
			name:  "prose",
			whole: `{"choices":[{"message":{"content":"Hello, world."}}],"usage":{"prompt_tokens":7,"completion_tokens":4,"total_tokens":11}}`,
			chunks: []string{
				`{"choices":[{"delta":{"role":"assistant","content":""}}]}`,
				`{"choices":[{"delta":{"content":"Hello,"}}]}`,
				`{"choices":[{"delta":{"content":" world."}}]}`,
				`{"choices":[{"delta":{},"finish_reason":"stop"}]}`,
				`{"choices":[],"usage":{"prompt_tokens":7,"completion_tokens":4,"total_tokens":11}}`,
			},
			deltas: []string{"Hello,", " world."},
		},
		{
			name:  "one tool call, arguments split mid-JSON",
			tools: sampleTools(),
			whole: `{"choices":[{"message":{"content":"","tool_calls":[{"id":"call_a","type":"function","function":{"name":"get_weather","arguments":"{\"city\": \"Paris\"}"}}]}}],"usage":{"prompt_tokens":31,"completion_tokens":9,"total_tokens":40}}`,
			chunks: []string{
				`{"choices":[{"delta":{"role":"assistant","content":""}}]}`,
				`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_a","type":"function","function":{"name":"get_weather","arguments":""}}]}}]}`,
				`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"ci"}}]}}]}`,
				`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"ty\": \"Pa"}}]}}]}`,
				`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"ris\"}"}}]}}]}`,
				`{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}`,
				`{"choices":[],"usage":{"prompt_tokens":31,"completion_tokens":9,"total_tokens":40}}`,
			},
		},
		{
			name:  "two tool calls in one turn",
			tools: sampleTools(),
			whole: `{"choices":[{"message":{"content":"","tool_calls":[` +
				`{"id":"call_a","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Paris\"}"}},` +
				`{"id":"call_b","type":"function","function":{"name":"send_email","arguments":"{\"to\":\"a@b.c\"}"}}` +
				`]}}],"usage":{"prompt_tokens":31,"completion_tokens":18,"total_tokens":49}}`,
			chunks: []string{
				`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_a","type":"function","function":{"name":"get_weather","arguments":""}}]}}]}`,
				`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"city\":"}}]}}]}`,
				`{"choices":[{"delta":{"tool_calls":[{"index":1,"id":"call_b","type":"function","function":{"name":"send_email","arguments":""}}]}}]}`,
				`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"Paris\"}"}}]}}]}`,
				`{"choices":[{"delta":{"tool_calls":[{"index":1,"function":{"arguments":"{\"to\":\"a@b.c\"}"}}]}}]}`,
				`{"choices":[],"usage":{"prompt_tokens":31,"completion_tokens":18,"total_tokens":49}}`,
			},
		},
		{
			name:  "a tool call that takes no arguments",
			tools: []ToolSpec{{Name: "ping"}},
			whole: `{"choices":[{"message":{"content":"","tool_calls":[{"id":"call_p","type":"function","function":{"name":"ping","arguments":""}}]}}]}`,
			chunks: []string{
				`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_p","type":"function","function":{"name":"ping"}}]}}]}`,
				`{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}`,
			},
		},
		{
			name:  "text and a tool call in the same turn",
			tools: sampleTools(),
			whole: `{"choices":[{"message":{"content":"Looking it up.","tool_calls":[{"id":"call_a","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Oslo\"}"}}]}}],"usage":{"prompt_tokens":12,"completion_tokens":6,"total_tokens":18}}`,
			chunks: []string{
				`{"choices":[{"delta":{"content":"Looking"}}]}`,
				`{"choices":[{"delta":{"content":" it up."}}]}`,
				`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_a","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Oslo\"}"}}]}}]}`,
				`{"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":6,"total_tokens":18}}`,
			},
			deltas: []string{"Looking", " it up."},
		},
		{
			name: "a server that counts on every chunk",
			// vLLM's continuous usage stats put a count on each chunk
			// and none on the last, so the count has to be kept rather
			// than replaced by whatever the newest chunk carried.
			whole: `{"choices":[{"message":{"content":"ab"}}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`,
			chunks: []string{
				`{"choices":[{"delta":{"content":"a"}}],"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}`,
				`{"choices":[{"delta":{"content":"b"}}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`,
				`{"choices":[{"delta":{},"finish_reason":"stop"}]}`,
			},
			deltas: []string{"a", "b"},
		},
		{
			name: "a server that counts nothing",
			// No usage object at all, which completion reads as a server
			// that does not count rather than a call that cost zero. The
			// streaming path asks for usage; not getting it has to land
			// the same way.
			whole: `{"choices":[{"message":{"content":"ok"}}]}`,
			chunks: []string{
				`{"choices":[{"delta":{"content":"ok"}}]}`,
				`{"choices":[{"delta":{},"finish_reason":"stop"}]}`,
			},
			deltas: []string{"ok"},
		},
	}
}

// sseServer answers every chat completion with the given payloads as an
// SSE body, closed by [DONE].
func sseServer(t *testing.T, chunks ...string) *httptest.Server {
	t.Helper()
	return sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {
		writeChunks(w, chunks...)
		fmt.Fprintf(w, "data: %s\n\n", sseDone)
	})
}

// sseServerFunc is sseServer with the body left to the caller, for the
// streams that end badly.
func sseServerFunc(t *testing.T, write func(w http.ResponseWriter, r *http.Request)) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		write(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// recorder keeps the last request body a handler saw, under a lock for
// the reason fakeServer keeps its own under one: the handler writes it
// on the server's goroutine and the test reads it on its own.
type recorder struct {
	mu   sync.Mutex
	body []byte
}

func (rec *recorder) take(t *testing.T, r *http.Request) {
	t.Helper()
	raw, err := readCapped(r.Body, 1<<20, chatPath)
	if err != nil {
		t.Errorf("server could not read the request body: %v", err)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	rec.body = raw
}

func (rec *recorder) last() string {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return string(rec.body)
}

func writeChunks(w http.ResponseWriter, chunks ...string) {
	for _, c := range chunks {
		fmt.Fprintf(w, "data: %s\n\n", c)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
	}
}

// wholeServer answers every chat completion with one body, whole.
func wholeServer(t *testing.T, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func (a answer) request(model string) chatRequest {
	if a.tools == nil {
		return buildRequest(model, initialMessages("go", ""), nil)
	}
	return buildToolRequest(model, initialMessages("go", ""), permissions.RuleSet{}, a.tools)
}

// The load-bearing claim of the whole change: the same logical answer
// read off a stream and read out of one body produces the same
// completion -- the same content, the same ToolCall values assembled out
// of fragments that arrive split mid-JSON, and the same Usage.
func TestTheTwoTransportsAgreeOnTheSameAnswer(t *testing.T) {
	for _, fx := range sharedAnswers() {
		t.Run(fx.name, func(t *testing.T) {
			whole := &Runner{BaseURL: wholeServer(t, fx.whole).URL}
			got, err := whole.complete(context.Background(), fx.request("m"))
			if err != nil {
				t.Fatalf("the whole response failed: %v", err)
			}

			var deltas []string
			streamed := &Runner{
				BaseURL: sseServer(t, fx.chunks...).URL,
				Stream:  func(d Delta) { deltas = append(deltas, d.Text) },
			}
			gotStream, err := streamed.complete(context.Background(), fx.request("m"))
			if err != nil {
				t.Fatalf("the streamed response failed: %v", err)
			}

			if got.content != gotStream.content {
				t.Errorf("content differs:\n whole    %q\n streamed %q", got.content, gotStream.content)
			}
			if !reflect.DeepEqual(got.toolCalls, gotStream.toolCalls) {
				t.Errorf("tool calls differ:\n whole    %#v\n streamed %#v", got.toolCalls, gotStream.toolCalls)
			}
			if !reflect.DeepEqual(got.usage, gotStream.usage) {
				t.Errorf("usage differs:\n whole    %+v\n streamed %+v", got.usage, gotStream.usage)
			}
			if !reflect.DeepEqual(deltas, fx.deltas) {
				t.Errorf("deltas = %q, want %q", deltas, fx.deltas)
			}
		})
	}
}

// A consumer watches: it sees a fragment while the rest is still being
// generated, not all of them at the end. The server holds the stream
// open until the first fragment has been seen, so a path that buffered
// the body and called the consumer afterwards would never be signalled.
func TestAConsumerSeesTextBeforeTheCallReturns(t *testing.T) {
	seen := make(chan struct{})
	var early atomic.Bool
	srv := sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {
		writeChunks(w, `{"choices":[{"delta":{"content":"first"}}]}`)
		select {
		case <-seen:
			early.Store(true)
		case <-time.After(5 * time.Second):
		}
		writeChunks(w, `{"choices":[{"delta":{"content":" and second"}}]}`)
		fmt.Fprintf(w, "data: %s\n\n", sseDone)
	})

	var once sync.Once
	r := &Runner{BaseURL: srv.URL, Stream: func(d Delta) {
		if d.Text == "first" {
			once.Do(func() { close(seen) })
		}
	}}
	c, err := r.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))
	if err != nil {
		t.Fatalf("complete: %v", err)
	}
	if !early.Load() {
		t.Error("the first fragment did not reach the consumer while the server was still sending: the stream was buffered, not streamed")
	}
	if c.content != "first and second" {
		t.Errorf("content = %q, want the fragments joined", c.content)
	}
}

// A stream cut mid-way is not an answer. The node fails and nothing
// part-said is written, so no checkpoint can record a completion that
// never finished.
func TestAStreamCutMidWayFailsTheNodeAndWritesNothing(t *testing.T) {
	srv := sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {
		writeChunks(w, `{"choices":[{"delta":{"content":"{\"risk_level\":\"low\",\"ri"}}]}`)
		// The connection dies here: no [DONE], no further body.
		panic(http.ErrAbortHandler)
	})

	var seen []string
	r := &Runner{BaseURL: srv.URL, Stream: func(d Delta) { seen = append(seen, d.Text) }}
	res, err := r.Run(context.Background(), assessNode(), nil)
	if err == nil {
		t.Fatalf("a cut stream produced a result: %+v", res)
	}
	if res.Route != "" || len(res.Writes) != 0 {
		t.Errorf("a failed node came back with a route or writes: %+v", res)
	}
	if len(seen) == 0 {
		t.Error("the consumer saw nothing at all, so this test did not exercise a stream that had begun")
	}
	if strings.Contains(err.Error(), "risk_level") {
		t.Errorf("the error carries the partial answer back to the caller: %v", err)
	}
	// The transport failure, not the missing sentinel. A connection that
	// died and a server that closed cleanly without saying it had
	// finished both fail the node, and a person reading the failure
	// wants to be told which one happened.
	if !strings.Contains(err.Error(), "unexpected EOF") {
		t.Errorf("err = %v, want the read failure that cut the stream", err)
	}
	if strings.Contains(err.Error(), sseDone) {
		t.Errorf("a cut connection was reported as a stream that merely forgot %s: %v", sseDone, err)
	}
}

// A stream that stops cleanly without [DONE] fails too. It is
// indistinguishable from one that was cut, and reading it as a finished
// answer is what would let a truncated completion be written as a whole
// one.
func TestAStreamWithoutTheDoneSentinelFails(t *testing.T) {
	srv := sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {
		writeChunks(w, `{"choices":[{"delta":{"content":"half an ans"}}]}`)
	})
	r := &Runner{BaseURL: srv.URL, Stream: func(Delta) {}}
	_, err := r.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))
	if err == nil || !strings.Contains(err.Error(), sseDone) {
		t.Fatalf("err = %v, want a refusal naming the missing %s", err, sseDone)
	}
	if strings.Contains(err.Error(), "half an ans") {
		t.Errorf("the refusal carries the partial answer: %v", err)
	}
}

// A model node's answer arrives over a stream and still goes through
// the schema decode, the required-field check and the route extraction:
// the transport changed and nothing below it did.
func TestAModelNodeResolvesAStreamedAnswer(t *testing.T) {
	srv := sseServer(t,
		`{"choices":[{"delta":{"content":"{\"risk_level\":"}}]}`,
		`{"choices":[{"delta":{"content":"\"high\",\"risks\":"}}]}`,
		`{"choices":[{"delta":{"content":"[\"auto-renews\"]}"}}]}`,
	)
	var seen strings.Builder
	r := &Runner{BaseURL: srv.URL, Stream: func(d Delta) { seen.WriteString(d.Text) }}

	res, err := r.Run(context.Background(), assessNode(), nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Route != "high" {
		t.Errorf("Route = %q, want high", res.Route)
	}
	if res.Writes["risk_level"] != "high" {
		t.Errorf("Writes[risk_level] = %v, want high", res.Writes["risk_level"])
	}
	if seen.String() != `{"risk_level":"high","risks":["auto-renews"]}` {
		t.Errorf("the consumer saw %q, want the whole answer as it arrived", seen.String())
	}
}

// The tools array a streamed request advertises is the filtered one: a
// bare deny hides its tool from a streamed call exactly as it hides it
// from a whole one, because both paths build the request through
// buildToolRequest.
func TestAStreamedRequestAdvertisesOnlyVisibleTools(t *testing.T) {
	var rec recorder
	srv := sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {
		rec.take(t, r)
		writeChunks(w, `{"choices":[{"delta":{"content":"ok"}}]}`)
		fmt.Fprintf(w, "data: %s\n\n", sseDone)
	})

	r := &Runner{BaseURL: srv.URL, Stream: func(Delta) {}}
	if _, err := r.Converse(context.Background(), "m", initialMessages("go", ""), rules(t, "send_email"), sampleTools()); err != nil {
		t.Fatalf("Converse: %v", err)
	}
	var body chatRequest
	if err := json.Unmarshal([]byte(rec.last()), &body); err != nil {
		t.Fatalf("the request the server saw is not a chat request: %v", err)
	}
	for _, def := range body.Tools {
		if def.Function.Name == "send_email" {
			t.Fatalf("a bare-denied tool was advertised to a streamed call: %+v", body.Tools)
		}
	}
	if len(body.Tools) != 2 {
		t.Errorf("the streamed request advertised %d tools, want the 2 left visible", len(body.Tools))
	}
}

// An error arriving as a chunk reads as the error arriving in a body:
// the same words, from the same reader.
func TestAnErrorChunkFailsLikeAnErrorBody(t *testing.T) {
	const body = `{"error":{"message":"context length exceeded","type":"invalid_request_error"}}`
	whole := &Runner{BaseURL: wholeServer(t, body).URL}
	_, wholeErr := whole.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))

	streamed := &Runner{BaseURL: sseServer(t, body).URL, Stream: func(Delta) {}}
	_, streamErr := streamed.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))

	if wholeErr == nil || streamErr == nil {
		t.Fatalf("an error was not reported: whole %v, streamed %v", wholeErr, streamErr)
	}
	if wholeErr.Error() != streamErr.Error() {
		t.Errorf("the two transports report the same error differently:\n whole    %v\n streamed %v", wholeErr, streamErr)
	}
}

// A stream that carried no choice at all reports having no choices,
// which is what the same emptiness arriving whole reports.
func TestAStreamOfNothingReportsNoChoices(t *testing.T) {
	whole := &Runner{BaseURL: wholeServer(t, `{"choices":[]}`).URL}
	_, wholeErr := whole.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))

	streamed := &Runner{BaseURL: sseServer(t, `{"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":0,"total_tokens":1}}`).URL, Stream: func(Delta) {}}
	_, streamErr := streamed.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))

	if wholeErr == nil || streamErr == nil {
		t.Fatalf("emptiness was not reported: whole %v, streamed %v", wholeErr, streamErr)
	}
	if wholeErr.Error() != streamErr.Error() {
		t.Errorf("the two transports report emptiness differently:\n whole    %v\n streamed %v", wholeErr, streamErr)
	}
}

// A refusal arriving in fragments is still a refusal, with the reason
// joined rather than the first piece of it.
func TestAStreamedRefusalIsReportedWhole(t *testing.T) {
	srv := sseServer(t,
		`{"choices":[{"delta":{"refusal":"I cannot "}}]}`,
		`{"choices":[{"delta":{"refusal":"help with that."}}]}`,
	)
	r := &Runner{BaseURL: srv.URL, Stream: func(Delta) {}}
	_, err := r.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))
	if err == nil || !strings.Contains(err.Error(), "I cannot help with that.") {
		t.Fatalf("err = %v, want the whole refusal", err)
	}
}

// A tool call fragment indexed past the next call cannot be assembled
// into the calls the model asked for, and is refused rather than
// guessed at.
func TestAStreamThatSkipsAToolCallIsRefused(t *testing.T) {
	srv := sseServer(t,
		`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"a","function":{"name":"get_weather","arguments":"{}"}}]}}]}`,
		`{"choices":[{"delta":{"tool_calls":[{"index":2,"id":"c","function":{"name":"send_email","arguments":"{}"}}]}}]}`,
	)
	r := &Runner{BaseURL: srv.URL, Stream: func(Delta) {}}
	_, err := r.Converse(context.Background(), "m", initialMessages("go", ""), permissions.RuleSet{}, sampleTools())
	if err == nil || !strings.Contains(err.Error(), "indexed 2") {
		t.Fatalf("err = %v, want a refusal naming the index that skipped", err)
	}
}

// A negative index is not a position a call can have.
func TestAStreamWithANegativeToolCallIndexIsRefused(t *testing.T) {
	srv := sseServer(t, `{"choices":[{"delta":{"tool_calls":[{"index":-1,"id":"a","function":{"name":"get_weather","arguments":"{}"}}]}}]}`)
	r := &Runner{BaseURL: srv.URL, Stream: func(Delta) {}}
	_, err := r.Converse(context.Background(), "m", initialMessages("go", ""), permissions.RuleSet{}, sampleTools())
	if err == nil || !strings.Contains(err.Error(), "indexed -1") {
		t.Fatalf("err = %v, want a refusal naming the negative index", err)
	}
}

// A server that omits the index sends one call at a time, and its
// fragments belong to the call already open rather than starting a new
// one each time.
func TestFragmentsWithNoIndexContinueTheOpenCall(t *testing.T) {
	srv := sseServer(t,
		`{"choices":[{"delta":{"tool_calls":[{"id":"a","function":{"name":"get_weather","arguments":"{\"city\""}}]}}]}`,
		`{"choices":[{"delta":{"tool_calls":[{"function":{"arguments":":\"Rome\"}"}}]}}]}`,
	)
	r := &Runner{BaseURL: srv.URL, Stream: func(Delta) {}}
	turn, err := r.Converse(context.Background(), "m", initialMessages("go", ""), permissions.RuleSet{}, sampleTools())
	if err != nil {
		t.Fatalf("Converse: %v", err)
	}
	want := []ToolCall{{ID: "a", Name: "get_weather", Arguments: map[string]any{"city": "Rome"}}}
	if !reflect.DeepEqual(turn.ToolCalls, want) {
		t.Errorf("tool calls = %#v, want %#v", turn.ToolCalls, want)
	}
}

// The id and the name are sent once, with the fragment that opens a
// call. Every fragment after it leaves them empty, and an empty one must
// not overwrite what the opening fragment established.
func TestALaterFragmentDoesNotBlankTheIdOrName(t *testing.T) {
	srv := sseServer(t,
		`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_a","function":{"name":"get_weather","arguments":""}}]}}]}`,
		`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"","function":{"name":"","arguments":"{\"city\":\"Bern\"}"}}]}}]}`,
	)
	r := &Runner{BaseURL: srv.URL, Stream: func(Delta) {}}
	turn, err := r.Converse(context.Background(), "m", initialMessages("go", ""), permissions.RuleSet{}, sampleTools())
	if err != nil {
		t.Fatalf("Converse: %v", err)
	}
	want := []ToolCall{{ID: "call_a", Name: "get_weather", Arguments: map[string]any{"city": "Bern"}}}
	if !reflect.DeepEqual(turn.ToolCalls, want) {
		t.Errorf("tool calls = %#v, want %#v", turn.ToolCalls, want)
	}
}

// A chunk that is not JSON is a stream this package cannot read, and it
// fails rather than being skipped: a skipped chunk is a silently
// incomplete answer.
func TestAMalformedChunkFailsTheCall(t *testing.T) {
	srv := sseServer(t, `{"choices":[{"delta":{"content":"ok"}}]}`, `not json`)
	r := &Runner{BaseURL: srv.URL, Stream: func(Delta) {}}
	_, err := r.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))
	if err == nil || !strings.Contains(err.Error(), "decoding a stream chunk") {
		t.Fatalf("err = %v, want a refusal naming the chunk it could not decode", err)
	}
}

// Comments, other SSE fields and the blank lines between events carry
// no payload and are skipped rather than parsed.
func TestNonDataLinesAreSkipped(t *testing.T) {
	srv := sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, ": a keepalive comment\n\n")
		fmt.Fprint(w, "event: message\nid: 7\nretry: 100\n")
		fmt.Fprintf(w, "data: %s\n\n", `{"choices":[{"delta":{"content":"ok"}}]}`)
		fmt.Fprint(w, "\n\n")
		fmt.Fprintf(w, "data:%s\n\n", sseDone) // no space after the colon
	})
	r := &Runner{BaseURL: srv.URL, Stream: func(Delta) {}}
	c, err := r.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))
	if err != nil {
		t.Fatalf("complete: %v", err)
	}
	if c.content != "ok" {
		t.Errorf("content = %q, want ok", c.content)
	}
}

// The response cap bounds a stream as it bounds a body. An endless
// stream is the same unbounded allocation arriving more slowly, and it
// fails with the error a body over the cap fails with.
func TestAnEndlessStreamIsRefusedAtTheCap(t *testing.T) {
	srv := sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {
		chunk := fmt.Sprintf(`{"choices":[{"delta":{"content":%q}}]}`, strings.Repeat("x", 256))
		for i := 0; i < 64; i++ {
			writeChunks(w, chunk)
		}
		fmt.Fprintf(w, "data: %s\n\n", sseDone)
	})
	r := &Runner{BaseURL: srv.URL, MaxResponseBytes: 1024, Stream: func(Delta) {}}
	_, err := r.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))

	var limitErr *ResponseLimitError
	if !errors.As(err, &limitErr) {
		t.Fatalf("err = %v (%T), want a *ResponseLimitError", err, err)
	}
	if limitErr.Limit != 1024 || limitErr.Path != chatPath {
		t.Errorf("limit error = %+v, want the chat path at 1024", limitErr)
	}
}

// A refusal arrives as a body whatever the request asked for, so a
// streaming caller reads a non-200 exactly as a whole-response caller
// does.
func TestAStreamingCallReadsARefusalAsABody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		fmt.Fprint(w, `{"error":{"message":"slow down"}}`)
	}))
	t.Cleanup(srv.Close)

	r := &Runner{BaseURL: srv.URL, Stream: func(Delta) {}}
	_, err := r.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))
	if err == nil || !strings.Contains(err.Error(), "server returned status 429") || !strings.Contains(err.Error(), "slow down") {
		t.Fatalf("err = %v, want the status and the body the server sent", err)
	}
}

// A streamed request asks for the stream and for the usage that a
// streamed answer otherwise leaves out, and changes nothing else about
// the body the builders produced.
func TestAStreamedRequestAsksForTheStreamAndTheUsage(t *testing.T) {
	var rec recorder
	srv := sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {
		rec.take(t, r)
		writeChunks(w, `{"choices":[{"delta":{"content":"ok"}}]}`)
		fmt.Fprintf(w, "data: %s\n\n", sseDone)
	})
	r := &Runner{BaseURL: srv.URL, Stream: func(Delta) {}}
	if _, err := r.complete(context.Background(), buildRequest("m", initialMessages("hi", ""), nil)); err != nil {
		t.Fatalf("complete: %v", err)
	}
	const want = `{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true,"stream_options":{"include_usage":true}}`
	if got := rec.last(); got != want {
		t.Errorf("streamed request body:\n got  %s\n want %s", got, want)
	}
}

// baseRequestBodies is what this package sent before streaming existed,
// recorded off the base commit (oneshot/daemon) by marshalling the same
// three requests and printing the bytes. A change to chatRequest, to a
// builder, or to how a body is encoded shows up here as a diff.
func baseRequestBodies() map[string]string {
	return map[string]string{
		"plain":  `{"model":"m","messages":[{"role":"user","content":"hi"}]}`,
		"schema": `{"model":"smart","messages":[{"role":"system","content":"be brief"},{"role":"user","content":"values"},{"role":"user","content":"summarise"}],"response_format":{"type":"json_schema","json_schema":{"name":"output","strict":true,"schema":{"properties":{"risk_level":{"enum":["high","low"],"type":"string"}},"required":["risk_level"],"type":"object"}}}}`,
		"tools":  `{"model":"smart","messages":[{"role":"system","content":"be brief"},{"role":"user","content":"values"},{"role":"user","content":"summarise"}],"tools":[{"type":"function","function":{"name":"add","description":"add two numbers","parameters":{"properties":{"a":{"type":"number"}},"type":"object"}}},{"type":"function","function":{"name":"ping","parameters":{"additionalProperties":false,"properties":{},"type":"object"}}}]}`,
	}
}

// baseRequests builds the three, in the shapes the base recorded.
func baseRequests(t *testing.T) map[string]chatRequest {
	t.Helper()
	schema := map[string]any{
		"type":       "object",
		"properties": map[string]any{"risk_level": map[string]any{"type": "string", "enum": []any{"high", "low"}}},
		"required":   []any{"risk_level"},
	}
	specs := []ToolSpec{
		{Name: "add", Description: "add two numbers", Parameters: map[string]any{"type": "object", "properties": map[string]any{"a": map[string]any{"type": "number"}}}},
		{Name: "ping"},
		{Name: "secret", Description: "hidden"},
	}
	msgs := withSystemPrompt("be brief", initialMessages("summarise", "values"))
	return map[string]chatRequest{
		"plain":  buildRequest("m", initialMessages("hi", ""), nil),
		"schema": buildRequest("smart", msgs, schema),
		"tools":  buildToolRequest("smart", msgs, rules(t, "secret"), specs),
	}
}

// Without a consumer the request body is the one the base commit sent,
// byte for byte. The two fields streaming added are omitted rather than
// sent as false and null, and nothing was reordered around them.
func TestARequestWithNoConsumerIsByteIdenticalToTheBase(t *testing.T) {
	want := baseRequestBodies()
	for name, req := range baseRequests(t) {
		got, err := json.Marshal(req)
		if err != nil {
			t.Fatalf("%s: Marshal: %v", name, err)
		}
		if string(got) != want[name] {
			t.Errorf("%s request body changed:\n got  %s\n base %s", name, got, want[name])
		}
	}
}

// And the same bytes come off the wire, not only out of the encoder: a
// Runner with no consumer sends what the base sent.
func TestARunnerWithNoConsumerSendsTheBaseBytes(t *testing.T) {
	var rec recorder
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.take(t, r)
		fmt.Fprint(w, `{"choices":[{"message":{"content":"ok"}}]}`)
	}))
	t.Cleanup(srv.Close)

	r := &Runner{BaseURL: srv.URL}
	for name, req := range baseRequests(t) {
		if _, err := r.complete(context.Background(), req); err != nil {
			t.Fatalf("%s: complete: %v", name, err)
		}
		if got, want := rec.last(), baseRequestBodies()[name]; got != want {
			t.Errorf("%s sent:\n got  %s\n base %s", name, got, want)
		}
	}
}

// A consumer that is slow is not a failed completion. It is called on
// the reading goroutine, so it holds the read up, and the answer still
// comes back whole.
func TestASlowConsumerStillGetsTheWholeAnswer(t *testing.T) {
	srv := sseServer(t,
		`{"choices":[{"delta":{"content":"a"}}]}`,
		`{"choices":[{"delta":{"content":"b"}}]}`,
	)
	r := &Runner{BaseURL: srv.URL, Stream: func(Delta) { time.Sleep(time.Millisecond) }}
	c, err := r.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))
	if err != nil {
		t.Fatalf("complete: %v", err)
	}
	if c.content != "ab" {
		t.Errorf("content = %q, want ab", c.content)
	}
}

// A cancelled context ends a stream that would otherwise run on, which
// is how a caller stops watching.
func TestACancelledContextEndsAStream(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv := sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {
		writeChunks(w, `{"choices":[{"delta":{"content":"one"}}]}`)
		<-r.Context().Done()
	})
	r := &Runner{BaseURL: srv.URL, Stream: func(Delta) { cancel() }}
	_, err := r.complete(ctx, buildRequest("m", initialMessages("go", ""), nil))
	if err == nil {
		t.Fatal("a cancelled stream came back as an answer")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want it to carry the cancellation", err)
	}
}

// The engine.Runner contract is unchanged by streaming: a Runner with a
// consumer is still the backend for a model node.
func TestAStreamingRunnerIsStillAnEngineRunner(t *testing.T) {
	var _ engine.Runner = &Runner{Stream: func(Delta) {}}
}

// A server that fails part-way sends its reason and stops. It does not
// send [DONE] afterwards, because there is nothing left to close, so the
// reason has to survive a stream that ends without one: the alternative
// is that the common failure is reported as a missing sentinel and the
// reason the server gave is thrown away.
func TestAnErrorChunkIsReportedWithoutTheDoneSentinel(t *testing.T) {
	const body = `{"error":{"message":"the model is overloaded","type":"server_error"}}`
	whole := &Runner{BaseURL: wholeServer(t, body).URL}
	_, wholeErr := whole.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))

	srv := sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {
		writeChunks(w, body)
		// No [DONE]. The server has failed, so it closes the body.
	})
	streamed := &Runner{BaseURL: srv.URL, Stream: func(Delta) {}}
	_, streamErr := streamed.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))

	if wholeErr == nil || streamErr == nil {
		t.Fatalf("an error was not reported: whole %v, streamed %v", wholeErr, streamErr)
	}
	if wholeErr.Error() != streamErr.Error() {
		t.Errorf("the two transports report the same failure differently:\n whole    %v\n streamed %v", wholeErr, streamErr)
	}
}

// Text that arrived before the failure is still not an answer, and the
// failure is still what the caller is told, exactly as it is when the
// same answer arrives whole.
func TestTextBeforeAnErrorChunkIsNotAnAnswer(t *testing.T) {
	srv := sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {
		writeChunks(w,
			`{"choices":[{"delta":{"content":"Here is the "}}]}`,
			`{"error":{"message":"the model is overloaded","type":"server_error"}}`,
		)
	})
	var seen []string
	r := &Runner{BaseURL: srv.URL, Stream: func(d Delta) { seen = append(seen, d.Text) }}
	c, err := r.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))
	if err == nil {
		t.Fatalf("a failed stream came back as an answer: %+v", c)
	}
	if !strings.Contains(err.Error(), "the model is overloaded") {
		t.Errorf("err = %v, want the reason the server gave", err)
	}
	if strings.Contains(err.Error(), "Here is the ") {
		t.Errorf("the failure carries the partial answer back to the caller: %v", err)
	}
	if len(seen) != 1 {
		t.Errorf("the consumer saw %q, want the one fragment that arrived before the failure", seen)
	}
}

// SSE allows CRLF as a line terminator, and a server using it sends
// "data: [DONE]\r\n". Trimming only "\n" would leave the carriage
// return on the payload and reject the sentinel that closed the stream,
// which would fail every answer such a server ever gave.
func TestAStreamTerminatedWithCRLFIsRead(t *testing.T) {
	srv := sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, ": a keepalive comment\r\n\r\n")
		fmt.Fprintf(w, "data: %s\r\n\r\n", `{"choices":[{"delta":{"content":"ok"}}]}`)
		fmt.Fprintf(w, "data: %s\r\n\r\n", sseDone)
	})
	r := &Runner{BaseURL: srv.URL, Stream: func(Delta) {}}
	c, err := r.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))
	if err != nil {
		t.Fatalf("complete: %v", err)
	}
	if c.content != "ok" {
		t.Errorf("content = %q, want ok", c.content)
	}
}

// The cap accepts a stream exactly at it and refuses the byte after,
// which is the same boundary readCapped draws for a whole body: a
// stream at the limit is a stream that fitted.
func TestAStreamExactlyAtTheCapIsAnAnswer(t *testing.T) {
	body := fmt.Sprintf("data: %s\n\ndata: %s\n\n",
		`{"choices":[{"delta":{"content":"ok"}}]}`, sseDone)
	srv := sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, body)
	})
	// What the reader counts is every line up to and including the one
	// carrying [DONE]. The blank line after it is never read, because
	// nothing follows the sentinel, so it is not part of the stream the
	// cap is measured against.
	counted := int64(strings.Index(body, sseDone) + len(sseDone) + len("\n"))

	at := &Runner{BaseURL: srv.URL, MaxResponseBytes: counted, Stream: func(Delta) {}}
	c, err := at.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))
	if err != nil {
		t.Fatalf("a stream of exactly %d bytes was refused at a %d byte cap: %v", counted, counted, err)
	}
	if c.content != "ok" {
		t.Errorf("content = %q, want ok", c.content)
	}

	under := &Runner{BaseURL: srv.URL, MaxResponseBytes: counted - 1, Stream: func(Delta) {}}
	_, err = under.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))
	var limitErr *ResponseLimitError
	if !errors.As(err, &limitErr) {
		t.Fatalf("err = %v (%T), want a *ResponseLimitError one byte under the stream", err, err)
	}
	if limitErr.Limit != counted-1 {
		t.Errorf("limit error = %+v, want the cap it was given", limitErr)
	}
}

// An indexless fragment belongs to the call already open, which is the
// last one, not the first. A server that omits the index sends one call
// at a time, so this only shows itself once two are open: folding the
// fragment into call zero would concatenate one call's arguments onto
// another's.
func TestAnIndexlessFragmentContinuesTheLastCallNotTheFirst(t *testing.T) {
	srv := sseServer(t,
		`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"a","function":{"name":"get_weather","arguments":"{\"city\":\"Oslo\"}"}}]}}]}`,
		`{"choices":[{"delta":{"tool_calls":[{"index":1,"id":"b","function":{"name":"send_email","arguments":"{\"to\":"}}]}}]}`,
		`{"choices":[{"delta":{"tool_calls":[{"function":{"arguments":"\"a@b.c\"}"}}]}}]}`,
	)
	r := &Runner{BaseURL: srv.URL, Stream: func(Delta) {}}
	turn, err := r.Converse(context.Background(), "m", initialMessages("go", ""), permissions.RuleSet{}, sampleTools())
	if err != nil {
		t.Fatalf("Converse: %v", err)
	}
	want := []ToolCall{
		{ID: "a", Name: "get_weather", Arguments: map[string]any{"city": "Oslo"}},
		{ID: "b", Name: "send_email", Arguments: map[string]any{"to": "a@b.c"}},
	}
	if !reflect.DeepEqual(turn.ToolCalls, want) {
		t.Errorf("tool calls = %#v, want %#v", turn.ToolCalls, want)
	}
}

// A server that accepts stream:true and answers with the whole
// completion anyway is a server that does not stream, not a stream that
// was cut. Both end as a body that stopped arriving, and only one of
// them is fixed by looking at the connection.
func TestAWholeBodyAnsweringAStreamedRequestIsDiagnosedAsOne(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"choices":[{"message":{"content":"ok"}}]}`)
	}))
	t.Cleanup(srv.Close)

	r := &Runner{BaseURL: srv.URL, Stream: func(Delta) {}}
	_, err := r.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))
	if err == nil {
		t.Fatal("a whole body answering a streamed request came back as a stream")
	}
	if !strings.Contains(err.Error(), "ignored") || !strings.Contains(err.Error(), "whole") {
		t.Errorf("err = %v, want it to name the server that ignored the request", err)
	}
	if strings.Contains(err.Error(), sseDone) {
		t.Errorf("a server that never streamed was reported as one that forgot %s: %v", sseDone, err)
	}
}

// A 200 with nothing in it is not a whole body either, and saying it
// forgot a sentinel would describe a stream that never began.
func TestAnEmptyBodyAnsweringAStreamedRequestIsDiagnosedAsOne(t *testing.T) {
	srv := sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {})
	r := &Runner{BaseURL: srv.URL, Stream: func(Delta) {}}
	_, err := r.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))
	if err == nil {
		t.Fatal("an empty body came back as an answer")
	}
	if !strings.Contains(err.Error(), "no SSE") {
		t.Errorf("err = %v, want it to say the body was not a stream", err)
	}
	if strings.Contains(err.Error(), sseDone) {
		t.Errorf("a body that was never a stream was reported as one that forgot %s: %v", sseDone, err)
	}
}

// With more than one choice asked for, a whole response is read as its
// first choice and the rest are ignored. A stream has to be read the
// same way: the choice carries its own index, and a chunk belonging to
// another choice is not part of this answer.
//
// The package sends no "n", so nothing here asks for this. It is the
// two transports agreeing on the same body that is load-bearing, and a
// server volunteering a second choice must not make them disagree.
func TestASecondChoiceIsNotFoldedIntoTheFirst(t *testing.T) {
	const whole = `{"choices":[` +
		`{"index":0,"message":{"content":"first answer"}},` +
		`{"index":1,"message":{"content":"second answer"}}` +
		`]}`
	w := &Runner{BaseURL: wholeServer(t, whole).URL}
	wholeGot, err := w.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))
	if err != nil {
		t.Fatalf("the whole response failed: %v", err)
	}

	var deltas []string
	srv := sseServer(t,
		`{"choices":[{"index":0,"delta":{"content":"first "}}]}`,
		`{"choices":[{"index":1,"delta":{"content":"second "}}]}`,
		`{"choices":[{"index":0,"delta":{"content":"answer"}}]}`,
		`{"choices":[{"index":1,"delta":{"content":"answer"}}]}`,
	)
	s := &Runner{BaseURL: srv.URL, Stream: func(d Delta) { deltas = append(deltas, d.Text) }}
	streamGot, err := s.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))
	if err != nil {
		t.Fatalf("the streamed response failed: %v", err)
	}

	if streamGot.content != wholeGot.content {
		t.Errorf("content differs:\n whole    %q\n streamed %q", wholeGot.content, streamGot.content)
	}
	if want := []string{"first ", "answer"}; !reflect.DeepEqual(deltas, want) {
		t.Errorf("deltas = %q, want only the first choice's %q", deltas, want)
	}
}

// A server sending one choice and leaving the index off is sending the
// only choice there is, which is choice zero.
func TestAChunkWithNoChoiceIndexIsTheOnlyChoice(t *testing.T) {
	srv := sseServer(t, `{"choices":[{"delta":{"content":"ok"}}]}`)
	r := &Runner{BaseURL: srv.URL, Stream: func(Delta) {}}
	c, err := r.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))
	if err != nil {
		t.Fatalf("complete: %v", err)
	}
	if c.content != "ok" {
		t.Errorf("content = %q, want ok", c.content)
	}
}

// The cap counts the bytes off the wire and not the content they
// decode to, which is the decision DefaultMaxResponseBytes' doc comment
// argues: it is the only thing that ends a server streaming for ever,
// and an endless stream of near-empty chunks decodes to almost nothing.
//
// The consequence is that the same answer is bounded differently by
// transport, and that is what the comment now says rather than what it
// used to claim.
func TestTheCapCountsWireBytesAndNotContent(t *testing.T) {
	// Sixty chunks of one character each: 60 bytes of content, and far
	// more than 1 KB of SSE around them.
	srv := sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {
		for i := 0; i < 60; i++ {
			writeChunks(w, `{"choices":[{"index":0,"delta":{"content":"x"}}]}`)
		}
		fmt.Fprintf(w, "data: %s\n\n", sseDone)
	})
	r := &Runner{BaseURL: srv.URL, MaxResponseBytes: 1024, Stream: func(Delta) {}}
	_, err := r.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))

	var limitErr *ResponseLimitError
	if !errors.As(err, &limitErr) {
		t.Fatalf("err = %v (%T), want a *ResponseLimitError: 60 bytes of content arrived as more than 1 KB of stream", err, err)
	}
}

// contentChunk is a stream chunk carrying body as the raw text between
// the quotes of its content string, so a test can put half a character
// on the wire exactly as a server would.
func contentChunk(body string) string {
	return `{"choices":[{"delta":{"content":"` + body + `"}}]}`
}

// A character split across two chunks survives (agentworker-m0e). Each
// chunk's content is kept as the raw body of its JSON string and the
// bodies are decoded once, joined, so neither shape of split loses the
// character: a surrogate pair split as two \u escapes, which is valid
// JSON on its own, and raw UTF-8 cut mid-sequence. A consumer watching
// live is never handed half a character either: the dangling half is
// held back until the chunk that completes it, so the fragments it sees
// join to exactly the content.
func TestACharacterSplitAcrossChunksSurvives(t *testing.T) {
	for _, tc := range []struct {
		name   string
		bodies []string
		want   string
		deltas []string
	}{
		{
			name:   "a surrogate pair split as two escapes",
			bodies: []string{"hi ", `\ud83d`, `\ude00`, "!"},
			want:   "hi \U0001F600!",
			deltas: []string{"hi ", "\U0001F600", "!"},
		},
		{
			name:   "the high half at the end of a chunk with text before it",
			bodies: []string{`hi \uD83D`, `\uDE00!`},
			want:   "hi \U0001F600!",
			deltas: []string{"hi ", "\U0001F600!"},
		},
		{
			name:   "raw UTF-8 cut after three of four bytes",
			bodies: []string{"hi ", "\xf0\x9f\x98", "\x80", "!"},
			want:   "hi \U0001F600!",
			deltas: []string{"hi ", "\U0001F600", "!"},
		},
		{
			name:   "raw UTF-8 cut after the first byte, with text either side",
			bodies: []string{"caf\xc3", "\xa9 ok"},
			want:   "café ok",
			deltas: []string{"caf", "é ok"},
		},
		{
			name:   "raw UTF-8 split over three chunks",
			bodies: []string{"\xe2", "\x82", "\xac5"},
			want:   "€5",
			deltas: []string{"€5"},
		},
		{
			name: "an escaped backslash before u is text, not a half to hold",
			// \\ud83d is a backslash and the letters ud83d.
			bodies: []string{`a\\ud83d`, "b"},
			want:   `a\ud83db`,
			deltas: []string{`a\ud83d`, "b"},
		},
		{
			name: "a high half the stream never completes",
			// The lone half is what the server sent, and it decodes as
			// a lone half does, in the content and on the stream alike.
			bodies: []string{"end", `\ud83d`},
			want:   "end�",
			deltas: []string{"end", "�"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chunks := make([]string, len(tc.bodies))
			for i, b := range tc.bodies {
				chunks[i] = contentChunk(b)
			}
			var deltas []string
			r := &Runner{BaseURL: sseServer(t, chunks...).URL, Stream: func(d Delta) { deltas = append(deltas, d.Text) }}
			c, err := r.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))
			if err != nil {
				t.Fatalf("complete: %v", err)
			}
			if c.content != tc.want {
				t.Errorf("content = %q, want %q", c.content, tc.want)
			}
			if !reflect.DeepEqual(deltas, tc.deltas) {
				t.Errorf("deltas = %q, want %q", deltas, tc.deltas)
			}
			if joined := strings.Join(deltas, ""); joined != c.content {
				t.Errorf("the consumer saw %q, which is not the content %q", joined, c.content)
			}

			// The same body sent whole decodes to the same thing, which
			// is the agreement between transports the rest of this file
			// holds.
			var whole string
			if err := json.Unmarshal([]byte(`"`+strings.Join(tc.bodies, "")+`"`), &whole); err != nil {
				t.Fatalf("the joined body is not a JSON string: %v", err)
			}
			if whole != c.content {
				t.Errorf("streamed content %q, whole %q", c.content, whole)
			}
		})
	}
}

// An agent turn streams with nobody watching, and its content is what
// goes into state and memory, so the split has to survive there too.
func TestACharacterSplitAcrossChunksSurvivesAnAgentTurn(t *testing.T) {
	srv := sseServer(t, contentChunk(`saved \ud83d`), contentChunk("\\ude00 and caf\xc3"), contentChunk("\xa9"))
	turn, err := (&Runner{BaseURL: srv.URL}).Converse(context.Background(), "m", []Message{{Role: RoleUser, Content: "go"}}, permissions.RuleSet{}, nil)
	if err != nil {
		t.Fatalf("Converse: %v", err)
	}
	if turn.Content != "saved \U0001F600 and café" {
		t.Errorf("content = %q, want both split characters whole", turn.Content)
	}
}

// Content that is present and not a string is refused, as decoding it
// into a string always refused it, and null is no content.
func TestStreamedContentMustBeAStringOrNull(t *testing.T) {
	r := &Runner{BaseURL: sseServer(t, `{"choices":[{"delta":{"content":null}}]}`, contentChunk("ok")).URL, Stream: func(Delta) {}}
	if c, err := r.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil)); err != nil || c.content != "ok" {
		t.Errorf("complete = %q, %v, want null read as no content", c.content, err)
	}

	r = &Runner{BaseURL: sseServer(t, `{"choices":[{"delta":{"content":["x"]}}]}`).URL, Stream: func(Delta) {}}
	if _, err := r.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil)); err == nil || !strings.Contains(err.Error(), "not a string") {
		t.Errorf("err = %v, want non-string content refused", err)
	}
}

// block is what a consumer that groups by Delta.Start reconstructs: one
// model call's output, in order. It is the smallest consumer that can
// tell a discarded attempt from the answer that replaced it.
func blocks(deltas []Delta) []string {
	var out []string
	for _, d := range deltas {
		if d.Start || len(out) == 0 {
			out = append(out, "")
		}
		out[len(out)-1] += d.Text
	}
	return out
}

// A model node whose first answer will not parse is re-prompted inside
// one call to Run, and both attempts stream into the same consumer with
// nothing else between them. Without a boundary a watcher shows the
// rejected prose and the JSON that replaced it as one run of text.
func TestARepairAttemptIsItsOwnBlockOnTheStream(t *testing.T) {
	var n atomic.Int32
	srv := sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 1 {
			writeChunks(w,
				`{"choices":[{"delta":{"content":"Sure! Here is "}}]}`,
				`{"choices":[{"delta":{"content":"my assessment."}}]}`,
			)
		} else {
			writeChunks(w,
				`{"choices":[{"delta":{"content":"{\"risk_level\":\"high\","}}]}`,
				`{"choices":[{"delta":{"content":"\"risks\":[\"auto-renews\"]}"}}]}`,
			)
		}
		fmt.Fprintf(w, "data: %s\n\n", sseDone)
	})

	var seen []Delta
	r := &Runner{BaseURL: srv.URL, Stream: func(d Delta) { seen = append(seen, d) }}
	res, err := r.Run(context.Background(), assessNode(), nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Route != "high" {
		t.Errorf("Route = %q, want the route the second attempt gave", res.Route)
	}

	want := []string{
		"Sure! Here is my assessment.",
		`{"risk_level":"high","risks":["auto-renews"]}`,
	}
	if got := blocks(seen); !reflect.DeepEqual(got, want) {
		t.Errorf("a consumer grouping by Start saw:\n got  %q\n want %q", got, want)
	}
	// And the boundary is exactly where the calls are, not one per
	// fragment and not one for the whole node.
	starts := 0
	for _, d := range seen {
		if d.Start {
			starts++
		}
	}
	if starts != 2 {
		t.Errorf("%d fragments marked Start over 2 model calls carrying 4 fragments", starts)
	}
}

// Successive turns of a conversation are indistinguishable the same
// way: Converse makes one call per turn into one consumer.
func TestEachTurnOfAConversationIsItsOwnBlockOnTheStream(t *testing.T) {
	var n atomic.Int32
	srv := sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 1 {
			writeChunks(w, `{"choices":[{"delta":{"content":"Let me "}}]}`, `{"choices":[{"delta":{"content":"check."}}]}`)
		} else {
			writeChunks(w, `{"choices":[{"delta":{"content":"It is "}}]}`, `{"choices":[{"delta":{"content":"raining."}}]}`)
		}
		fmt.Fprintf(w, "data: %s\n\n", sseDone)
	})

	var seen []Delta
	r := &Runner{BaseURL: srv.URL, Stream: func(d Delta) { seen = append(seen, d) }}
	conversation := initialMessages("what is the weather", "")
	for i := 0; i < 2; i++ {
		turn, err := r.Converse(context.Background(), "m", conversation, permissions.RuleSet{}, nil)
		if err != nil {
			t.Fatalf("Converse %d: %v", i, err)
		}
		conversation = append(conversation, turn.Assistant(), Message{Role: RoleUser, Content: "and?"})
	}

	want := []string{"Let me check.", "It is raining."}
	if got := blocks(seen); !reflect.DeepEqual(got, want) {
		t.Errorf("a consumer grouping by Start saw:\n got  %q\n want %q", got, want)
	}
}

// One call is one block, so a consumer does not see a boundary where
// the model merely paused.
func TestOneCallIsOneBlock(t *testing.T) {
	srv := sseServer(t,
		`{"choices":[{"delta":{"content":"a"}}]}`,
		`{"choices":[{"delta":{"content":"b"}}]}`,
		`{"choices":[{"delta":{"content":"c"}}]}`,
	)
	var seen []Delta
	r := &Runner{BaseURL: srv.URL, Stream: func(d Delta) { seen = append(seen, d) }}
	if _, err := r.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil)); err != nil {
		t.Fatalf("complete: %v", err)
	}
	if want := []string{"abc"}; !reflect.DeepEqual(blocks(seen), want) {
		t.Errorf("blocks = %q, want %q", blocks(seen), want)
	}
	if !seen[0].Start {
		t.Error("the first fragment of a call is not marked Start")
	}
	for _, d := range seen[1:] {
		if d.Start {
			t.Errorf("a fragment inside one call is marked Start: %+v", d)
		}
	}
}
