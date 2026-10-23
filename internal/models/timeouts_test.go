package models

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/permissions"
)

// The bounds below are milliseconds standing in for minutes. What each
// test holds is the ordering between a server's delays and the bounds,
// which is the same at either scale.

func converseOnce(r *Runner, specs []ToolSpec) (Turn, error) {
	return r.Converse(context.Background(), "m", []Message{{Role: RoleUser, Content: "go"}}, permissions.RuleSet{}, specs)
}

// pause waits d or until the client goes away. It drains the request
// body first, because the server only notices a closed connection, and
// cancels r's context, once the body has been read.
func pause(r *http.Request, d time.Duration) {
	_, _ = io.Copy(io.Discard, r.Body)
	select {
	case <-time.After(d):
	case <-r.Context().Done():
	}
}

// The defect agentworker-np1 was found by: a long prompt on a local model
// takes longer to its first token than a whole-response bound allowed,
// and then generates for longer still. Streamed and bounded by phase,
// the same turn succeeds. Here the prefill alone is half the first-token
// bound and the whole turn runs well past it, so a bound that applied to
// the whole response, or one that was not re-armed on each chunk, fails
// it.
func TestASlowPrefillAndALongGenerationStillAnswer(t *testing.T) {
	srv := sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {
		pause(r, 250*time.Millisecond)
		for i := 0; i < 12; i++ {
			writeChunks(w, fmt.Sprintf(`{"choices":[{"delta":{"content":"%d "}}]}`, i))
			pause(r, 50*time.Millisecond)
		}
		writeChunks(w, `{"choices":[{"delta":{},"finish_reason":"stop"}]}`)
		fmt.Fprintf(w, "data: %s\n\n", sseDone)
	})
	r := &Runner{BaseURL: srv.URL, Timeouts: Timeouts{FirstToken: 500 * time.Millisecond, Idle: 200 * time.Millisecond}}

	start := time.Now()
	turn, err := converseOnce(r, nil)
	if err != nil {
		t.Fatalf("Converse: %v", err)
	}
	if took := time.Since(start); took < r.Timeouts.FirstToken {
		t.Fatalf("the turn took %v, under the first-token bound, so it proves nothing about a bound on the whole", took)
	}
	if !strings.HasPrefix(turn.Content, "0 1 2") || !strings.HasSuffix(turn.Content, "11 ") {
		t.Errorf("content = %q, want every chunk", turn.Content)
	}
	if turn.FinishReason != "stop" {
		t.Errorf("FinishReason = %q, want stop", turn.FinishReason)
	}
}

// A stream that started and then stopped sending, with the connection
// still open, is the stall the idle bound exists for, and the error says
// so and says how long it waited.
func TestAStreamThatGoesQuietFailsWithTheIdleBound(t *testing.T) {
	srv := sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {
		writeChunks(w, `{"choices":[{"delta":{"content":"start"}}]}`)
		pause(r, 5*time.Second)
	})
	r := &Runner{BaseURL: srv.URL, Timeouts: Timeouts{FirstToken: 5 * time.Second, Idle: 150 * time.Millisecond}}

	start := time.Now()
	_, err := converseOnce(r, nil)
	took := time.Since(start)

	var te *TimeoutError
	if !errors.As(err, &te) {
		t.Fatalf("err = %v (%T), want a *TimeoutError", err, err)
	}
	if !te.Idle || te.After != 150*time.Millisecond {
		t.Errorf("TimeoutError = %+v, want the idle bound of 150ms", te)
	}
	if !strings.HasPrefix(err.Error(), "models: the stream went quiet for 150ms") {
		t.Errorf("err = %q, want it to say the stream went quiet and for how long", err)
	}
	if took > 2*time.Second {
		t.Errorf("the idle bound fired after %v, want about 150ms", took)
	}
}

// A server that takes the request and sends nothing is held to the
// first-token bound, and so is one that sends only SSE comments: a
// keepalive says the connection is up, not that the model is answering.
func TestNoFirstTokenFailsWithTheFirstTokenBound(t *testing.T) {
	for _, tc := range []struct {
		name  string
		write func(w http.ResponseWriter, r *http.Request)
	}{
		{"silent", func(w http.ResponseWriter, r *http.Request) { pause(r, 5*time.Second) }},
		{"keepalive comments only", func(w http.ResponseWriter, r *http.Request) {
			for i := 0; i < 100 && r.Context().Err() == nil; i++ {
				fmt.Fprint(w, ": keepalive\n\n")
				w.(http.Flusher).Flush()
				pause(r, 20*time.Millisecond)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := sseServerFunc(t, tc.write)
			r := &Runner{BaseURL: srv.URL, Timeouts: Timeouts{FirstToken: 150 * time.Millisecond, Idle: 50 * time.Millisecond}}

			start := time.Now()
			_, err := converseOnce(r, nil)
			took := time.Since(start)

			var te *TimeoutError
			if !errors.As(err, &te) {
				t.Fatalf("err = %v (%T), want a *TimeoutError", err, err)
			}
			if te.Idle || te.After != 150*time.Millisecond {
				t.Errorf("TimeoutError = %+v, want the first-token bound of 150ms", te)
			}
			if !strings.HasPrefix(err.Error(), "models: no first token after 150ms") {
				t.Errorf("err = %q, want it to say no first token arrived and how long it waited", err)
			}
			if took > 1500*time.Millisecond {
				t.Errorf("the first-token bound fired after %v, want about 150ms", took)
			}
		})
	}
}

// A server that holds the response headers back until it has a token,
// as a whole-response server holds them until it has the whole answer,
// meets the same bound while the request is still being sent.
func TestNoHeadersFailsWithTheFirstTokenBound(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pause(r, 5*time.Second)
	}))
	t.Cleanup(srv.Close)
	r := &Runner{BaseURL: srv.URL, Timeouts: Timeouts{FirstToken: 100 * time.Millisecond}}

	_, err := converseOnce(r, nil)
	var te *TimeoutError
	if !errors.As(err, &te) || te.Idle {
		t.Fatalf("err = %v, want the first-token bound", err)
	}
	if !strings.HasPrefix(err.Error(), "models: no first token after 100ms:") {
		t.Errorf("err = %q, want the bound alone, reading the same whichever phase it fired in", err)
	}
}

// usageOnRequest mimics what OpenAI and Ollama do: usage arrives in a
// last chunk with no choices, and only when the request asked for it.
func usageOnRequest(t *testing.T, seen *recorder) *httptest.Server {
	return sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {
		seen.take(t, r)
		writeChunks(w,
			`{"choices":[{"delta":{"role":"assistant","content":""}}]}`,
			`{"choices":[{"delta":{"content":"done"}}]}`,
			`{"choices":[{"delta":{},"finish_reason":"stop"}]}`,
		)
		if strings.Contains(seen.last(), `"include_usage":true`) {
			writeChunks(w, `{"choices":[],"usage":{"prompt_tokens":29000,"completion_tokens":40,"total_tokens":29040}}`)
		}
		fmt.Fprintf(w, "data: %s\n\n", sseDone)
	})
}

// The agent loop's budget refuses a turn that reports no usage, so an
// agent turn has to stream and still be counted. It asks for usage in
// the stream, with no consumer set, and the count that arrives only in
// the last chunk is the turn's.
func TestAStreamedAgentTurnAsksForUsageAndCountsIt(t *testing.T) {
	var seen recorder
	r := &Runner{BaseURL: usageOnRequest(t, &seen).URL}

	turn, err := converseOnce(r, sampleTools())
	if err != nil {
		t.Fatalf("Converse: %v", err)
	}
	if !strings.Contains(seen.last(), `"stream":true,"stream_options":{"include_usage":true}`) {
		t.Errorf("request body = %s, want an agent turn to stream and ask for usage", seen.last())
	}
	want := Usage{PromptTokens: 29000, CompletionTokens: 40, TotalTokens: 29040}
	if turn.Usage == nil || *turn.Usage != want {
		t.Errorf("Usage = %+v, want %+v from the last chunk", turn.Usage, want)
	}
	if turn.Content != "done" || turn.FinishReason != "stop" {
		t.Errorf("turn = %+v, want the content and the finish reason", turn)
	}
}

// A server that ignores include_usage reports nothing, and that stays
// what it was: no usage, which the budget refuses, rather than a zero.
func TestAStreamedAgentTurnWithNoUsageReportsNone(t *testing.T) {
	r := &Runner{BaseURL: sseServer(t, `{"choices":[{"delta":{"content":"done"}}]}`).URL}
	turn, err := converseOnce(r, nil)
	if err != nil {
		t.Fatalf("Converse: %v", err)
	}
	if turn.Usage != nil {
		t.Errorf("Usage = %+v, want nil from a server that counted nothing", turn.Usage)
	}
}

// A server that takes stream:true and answers whole was answering agent
// turns correctly before they streamed, and with nobody watching it
// still does, usage included.
func TestAWholeAnswerToAStreamedAgentTurnIsReadWhole(t *testing.T) {
	srv := wholeServer(t, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}`)
	turn, err := converseOnce(&Runner{BaseURL: srv.URL}, nil)
	if err != nil {
		t.Fatalf("Converse: %v", err)
	}
	if turn.Content != "ok" || turn.Usage == nil || turn.Usage.TotalTokens != 4 || turn.FinishReason != "stop" {
		t.Errorf("turn = %+v, want the whole answer read as before", turn)
	}
}

// The finish reason and the reasoning fields are read off a streamed
// turn as they are off a whole one, and the reasoning never reaches a
// consumer: it is not the answer.
func TestAStreamedTurnKeepsFinishReasonAndReasoningButNeverStreamsReasoning(t *testing.T) {
	for _, field := range []string{"reasoning", "reasoning_content"} {
		t.Run(field, func(t *testing.T) {
			srv := sseServer(t,
				fmt.Sprintf(`{"choices":[{"delta":{%q:"secret thought, "}}]}`, field),
				fmt.Sprintf(`{"choices":[{"delta":{%q:"more thought"}}]}`, field),
				`{"choices":[{"delta":{},"finish_reason":"stop"}]}`,
				`{"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":900,"total_tokens":910}}`,
			)
			var (
				mu     sync.Mutex
				deltas []Delta
			)
			r := &Runner{BaseURL: srv.URL, Stream: func(d Delta) {
				mu.Lock()
				defer mu.Unlock()
				deltas = append(deltas, d)
			}}
			_, err := converseOnce(r, sampleTools())

			var empty *EmptyResponseError
			if !errors.As(err, &empty) {
				t.Fatalf("err = %v, want an *EmptyResponseError for a turn that only thought", err)
			}
			if empty.FinishReason != "stop" || !empty.ThoughtOnly() {
				t.Errorf("EmptyResponseError = %+v, want finish_reason stop and the reasoning counted", empty)
			}
			if want := len([]rune("secret thought, more thought")); empty.ReasoningChars != want {
				t.Errorf("ReasoningChars = %d, want %d", empty.ReasoningChars, want)
			}
			if empty.Usage == nil || empty.Usage.TotalTokens != 910 {
				t.Errorf("Usage = %+v, want the thinking turn's cost", empty.Usage)
			}
			mu.Lock()
			defer mu.Unlock()
			for _, d := range deltas {
				if strings.Contains(d.Text, "thought") {
					t.Errorf("a consumer was handed reasoning: %q", d.Text)
				}
			}
			if len(deltas) != 0 {
				t.Errorf("deltas = %+v, want none from a turn with no content", deltas)
			}
		})
	}
}

// Cancelling the caller's context ends a request at once, in the
// prefill as much as mid-stream, and is reported as the cancellation it
// is rather than as a bound running out.
func TestCancellingEndsATurnPromptly(t *testing.T) {
	srv := sseServerFunc(t, func(w http.ResponseWriter, r *http.Request) {
		pause(r, 10*time.Second)
	})
	r := &Runner{BaseURL: srv.URL}
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)

	start := time.Now()
	_, err := r.Converse(ctx, "m", []Message{{Role: RoleUser, Content: "go"}}, permissions.RuleSet{}, nil)
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("the cancelled turn returned after %v, want promptly", took)
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want the cancellation", err)
	}
	var te *TimeoutError
	if errors.As(err, &te) {
		t.Errorf("err = %v, a cancellation reported as a timeout", err)
	}
}

// A model node with no consumer still sends its request whole, and the
// first-token bound is what bounds it, since its first byte is its
// whole answer. A body that arrives in time is read whole.
func TestAWholeModelRequestIsBoundedByTheFirstTokenBound(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pause(r, 100*time.Millisecond)
		fmt.Fprint(w, `{"choices":[{"message":{"content":"ok"}}]}`)
	}))
	t.Cleanup(srv.Close)

	quick := &Runner{BaseURL: srv.URL, Timeouts: Timeouts{FirstToken: 2 * time.Second, Idle: 20 * time.Millisecond}}
	if c, err := quick.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil)); err != nil || c.content != "ok" {
		t.Fatalf("complete = %+v, %v, want the answer", c, err)
	}

	slow := &Runner{BaseURL: srv.URL, Timeouts: Timeouts{FirstToken: 20 * time.Millisecond}}
	_, err := slow.complete(context.Background(), buildRequest("m", initialMessages("go", ""), nil))
	var te *TimeoutError
	if !errors.As(err, &te) || te.Idle {
		t.Fatalf("err = %v, want the first-token bound", err)
	}
}

func TestTimeoutsFromEnv(t *testing.T) {
	t.Setenv(FirstTokenTimeoutEnv, "")
	t.Setenv(IdleTimeoutEnv, "")
	if got, err := TimeoutsFromEnv(); err != nil || got != (Timeouts{}) {
		t.Errorf("unset: %+v, %v, want the zero value, which is the defaults", got, err)
	}

	t.Setenv(FirstTokenTimeoutEnv, "20m")
	t.Setenv(IdleTimeoutEnv, " 90s ")
	if got, err := TimeoutsFromEnv(); err != nil || got != (Timeouts{FirstToken: 20 * time.Minute, Idle: 90 * time.Second}) {
		t.Errorf("set: %+v, %v", got, err)
	}

	for _, bad := range []string{"ten minutes", "0s", "-1m", "600"} {
		t.Setenv(IdleTimeoutEnv, bad)
		if _, err := TimeoutsFromEnv(); err == nil || !strings.Contains(err.Error(), IdleTimeoutEnv) {
			t.Errorf("%s=%q: err = %v, want a refusal naming the variable", IdleTimeoutEnv, bad, err)
		}
	}
}

func TestTimeoutErrorsSayWhichBoundAndHowLong(t *testing.T) {
	for _, tc := range []struct {
		err  *TimeoutError
		want string
	}{
		{&TimeoutError{After: 10 * time.Minute}, "no first token after 10m:"},
		{&TimeoutError{Idle: true, After: 2 * time.Minute}, "the stream went quiet for 2m after"},
		{&TimeoutError{After: 90 * time.Second}, "no first token after 1m30s:"},
		{&TimeoutError{After: time.Hour}, "no first token after 1h:"},
	} {
		if got := tc.err.Error(); !strings.HasPrefix(got, tc.want) {
			t.Errorf("Error() = %q, want it to open %q", got, tc.want)
		}
	}
}
