package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/server"
)

// scriptedTurn is one answer the fake model gives: text, sent a
// fragment at a time, and a tool call to ask for.
type scriptedTurn struct {
	text []string
	tool string
	args map[string]any
}

// chatModel answers each chat completion with the next scripted turn,
// as a stream, and refuses a request that did not ask for one: a chat
// that printed its answer after the call would not be a chat.
func chatModel(t *testing.T, turns ...scriptedTurn) (*httptest.Server, func() []string) {
	t.Helper()
	var (
		mu       sync.Mutex
		next     int
		requests []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(body), `"stream":true`) {
			t.Errorf("a chat's model request did not ask for a stream:\n%s", body)
		}
		mu.Lock()
		requests = append(requests, string(body))
		i := next
		next++
		mu.Unlock()
		if i >= len(turns) {
			t.Errorf("the chat made %d model calls and the test scripted %d", i+1, len(turns))
			i = len(turns) - 1
		}
		turn := turns[i]

		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		for _, f := range turn.text {
			chunk, _ := json.Marshal(map[string]any{
				"choices": []any{map[string]any{"index": 0, "delta": map[string]any{"content": f}}},
			})
			fmt.Fprintf(w, "data: %s\n\n", chunk)
			w.(http.Flusher).Flush()
		}
		if turn.tool != "" {
			args, _ := json.Marshal(turn.args)
			chunk, _ := json.Marshal(map[string]any{
				"choices": []any{map[string]any{"index": 0, "delta": map[string]any{"tool_calls": []any{
					map[string]any{"index": 0, "id": "call_1", "type": "function",
						"function": map[string]any{"name": turn.tool, "arguments": string(args)}},
				}}}},
			})
			fmt.Fprintf(w, "data: %s\n\n", chunk)
			w.(http.Flusher).Flush()
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(srv.Close)
	return srv, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), requests...)
	}
}

// chatHome is a home with a models file naming the alias chat talks to
// and whatever permission rules the test wants.
func chatHome(t *testing.T, rules string) string {
	t.Helper()
	home := t.TempDir()
	writeFile(t, home, modelsName, "aliases:\n  smart: a-model\n")
	if rules != "" {
		writeFile(t, home, rulesName, rules)
	}
	return home
}

// say runs one chat over the lines given and returns what it printed
// and the code it exited with.
func say(t *testing.T, home, modelURL string, lines ...string) (int, string, string) {
	t.Helper()
	var out, errs syncBuffer
	in := strings.NewReader(strings.Join(append(lines, chatEnd), "\n") + "\n")
	code := chat(context.Background(), chatOptions{home: home, modelURL: modelURL, model: chatAlias}, in, &out, &errs)
	return code, out.String(), errs.String()
}

// session is the thread id the chat announced, which is what its spans
// are recorded under.
func session(t *testing.T, out string) string {
	t.Helper()
	i := strings.Index(out, "session ")
	if i < 0 {
		t.Fatalf("the chat did not say which session it is:\n%s", out)
	}
	return strings.TrimSpace(strings.SplitN(out[i+len("session "):], "\n", 2)[0])
}

// watchWriter passes writes through and fires once one contains on, so
// a test can react to what reached the screen while it is still being
// written.
type watchWriter struct {
	mu   sync.Mutex
	w    io.Writer
	on   string
	fire func()
}

func (w *watchWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	hit := strings.Contains(string(p), w.on)
	w.mu.Unlock()
	n, err := w.w.Write(p)
	if hit {
		w.fire()
	}
	return n, err
}

// A chat holds a conversation: each answer is printed, and the next
// request carries everything said so far.
func TestChatHoldsAConversation(t *testing.T) {
	model, requests := chatModel(t,
		scriptedTurn{text: []string{"The North ", "Sea is cold."}},
		scriptedTurn{text: []string{"In winter, ", "colder."}},
	)
	code, out, errs := say(t, chatHome(t, ""), model.URL, "tell me about the North Sea", "and in winter?")
	if code != 0 {
		t.Fatalf("exit = %d\nstdout:\n%s\nstderr:\n%s", code, out, errs)
	}
	for _, want := range []string{"The North Sea is cold.", "In winter, colder."} {
		if !strings.Contains(out, want) {
			t.Errorf("the answer %q was not printed:\n%s", want, out)
		}
	}

	got := requests()
	if len(got) != 2 {
		t.Fatalf("%d model calls, want one per message", len(got))
	}
	// The second call carries the first exchange, which is what makes it
	// a conversation rather than two questions.
	for _, want := range []string{"tell me about the North Sea", "The North Sea is cold.", "and in winter?"} {
		if !strings.Contains(got[1], want) {
			t.Errorf("the second request does not carry %q:\n%s", want, got[1])
		}
	}
	if strings.Contains(got[0], "and in winter?") {
		t.Errorf("the first request carries a message that had not been typed:\n%s", got[0])
	}
}

// The fragments reach the screen while the model is still writing, not
// after the call returned. The server holds the stream open until the
// first fragment has been printed, so a chat that buffered would never
// be released.
func TestChatPrintsFragmentsAsTheyArrive(t *testing.T) {
	printed := make(chan struct{})
	var early bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{"content":"first"}}]}`+"\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-printed:
			early = true
		case <-time.After(10 * time.Second):
		}
		fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{"content":" and second"}}]}`+"\n\n")
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(srv.Close)

	var out syncBuffer
	var once sync.Once
	watched := &watchWriter{w: &out, on: "first", fire: func() { once.Do(func() { close(printed) }) }}
	in := strings.NewReader("hello\n" + chatEnd + "\n")
	if code := chat(context.Background(), chatOptions{home: chatHome(t, ""), modelURL: srv.URL, model: chatAlias}, in, watched, io.Discard); code != 0 {
		t.Fatalf("exit = %d\n%s", code, out.String())
	}
	if !early {
		t.Error("the first fragment did not reach the screen while the model was still writing: the chat buffered the answer")
	}
	if !strings.Contains(out.String(), "first and second") {
		t.Errorf("the answer is not whole:\n%s", out.String())
	}
}

// A tool the rules allow is dispatched through the chokepoint, its
// result goes back to the model, and the call is spanned under the
// chat's own session, which "agent spans" reads back.
func TestChatDispatchesAnAllowedToolAndSpansIt(t *testing.T) {
	model, _ := chatModel(t,
		scriptedTurn{tool: "uppercase", args: map[string]any{"text": "north sea"}},
		scriptedTurn{text: []string{"It said NORTH SEA."}},
	)
	home := chatHome(t, "allow:\n  - uppercase\n")
	code, out, errs := say(t, home, model.URL, "shout north sea")
	if code != 0 {
		t.Fatalf("exit = %d\nstdout:\n%s\nstderr:\n%s", code, out, errs)
	}
	for _, want := range []string{"uppercase(text=north sea)", `{"result":"NORTH SEA"}`, "It said NORTH SEA."} {
		if !strings.Contains(out, want) {
			t.Errorf("the transcript does not show %q:\n%s", want, out)
		}
	}

	spans := chatSpans(t, home, session(t, out))
	if len(spans) != 1 {
		t.Fatalf("%d spans recorded, want the one call\n%+v", len(spans), spans)
	}
	if spans[0].Tool != "uppercase" || spans[0].Surface != "north sea" || spans[0].Verdict != "allow" {
		t.Errorf("span = %+v, want the allowed uppercase call", spans[0])
	}
	if !strings.HasPrefix(spans[0].Thread, "chat-") {
		t.Errorf("span thread = %q, want the chat's own session", spans[0].Thread)
	}
}

// A tool a scoped rule denies is that call's result rather than the end
// of the conversation: the model is the only thing that can pick
// different arguments, so it is told and gets to.
func TestChatReportsADenialToTheModelAndCarriesOn(t *testing.T) {
	model, requests := chatModel(t,
		scriptedTurn{tool: "uppercase", args: map[string]any{"text": "secret"}},
		scriptedTurn{text: []string{"I was not allowed to."}},
	)
	home := chatHome(t, "deny:\n  - uppercase(secret*)\nallow:\n  - uppercase\n")
	code, out, errs := say(t, home, model.URL, "shout secret")
	if code != 0 {
		t.Fatalf("exit = %d\nstdout:\n%s\nstderr:\n%s", code, out, errs)
	}
	if !strings.Contains(out, "denied") {
		t.Errorf("the transcript does not show the denial:\n%s", out)
	}
	if !strings.Contains(out, "I was not allowed to.") {
		t.Errorf("the conversation did not carry on after the denial:\n%s", out)
	}
	if got := requests(); len(got) != 2 || !strings.Contains(got[1], "denied") {
		t.Errorf("the model was not told what happened to its call:\n%s", strings.Join(got, "\n---\n"))
	}
}

// A call matching no rule is an ask, and a chat has the person right
// here: it puts the question into the same terminal the conversation is
// in, and either answer is recorded as an ask a person answered.
func TestChatPutsAnAskToThePerson(t *testing.T) {
	for _, tc := range []struct {
		name     string
		answer   string
		approved bool
		result   string
	}{
		{name: "yes", answer: "y", approved: true, result: `{"sum":42}`},
		{name: "no", answer: "n", approved: false, result: "denied"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			model, _ := chatModel(t,
				scriptedTurn{tool: "add", args: map[string]any{"a": 17.0, "b": 25.0}},
				scriptedTurn{text: []string{"Done."}},
			)
			home := chatHome(t, "")
			code, out, errs := say(t, home, model.URL, "add 17 and 25", tc.answer)
			if code != 0 {
				t.Fatalf("exit = %d\nstdout:\n%s\nstderr:\n%s", code, out, errs)
			}
			if !strings.Contains(out, "matches no rule. run it? [y/N]") {
				t.Errorf("the person was not asked:\n%s", out)
			}
			if !strings.Contains(out, tc.result) {
				t.Errorf("the transcript does not show %q:\n%s", tc.result, out)
			}

			spans := chatSpans(t, home, session(t, out))
			if len(spans) != 1 {
				t.Fatalf("%d spans recorded, want the one ask\n%+v", len(spans), spans)
			}
			if spans[0].Verdict != "ask" || spans[0].Ask == nil || spans[0].Ask.Approved != tc.approved {
				t.Errorf("span = %+v, want an ask answered %v", spans[0], tc.approved)
			}
		})
	}
}

// A model that answers every tool result with another tool call is a
// loop, and a chat has no token budget to catch one: the turn ceiling
// is what ends it, with an error rather than silently.
func TestChatStopsAModelThatOnlyEverAsksForTools(t *testing.T) {
	turns := make([]scriptedTurn, chatMaxTurns+1)
	for i := range turns {
		turns[i] = scriptedTurn{tool: "uppercase", args: map[string]any{"text": "again"}}
	}
	model, _ := chatModel(t, turns...)
	code, out, errs := say(t, chatHome(t, "allow:\n  - uppercase\n"), model.URL, "go")
	if code != 1 {
		t.Fatalf("exit = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, out, errs)
	}
	if !strings.Contains(errs, "which is a loop rather than a conversation") {
		t.Errorf("stderr does not say what happened:\n%s", errs)
	}
}

// The end of input ends the conversation, as the word does, and both
// are how it is meant to end.
func TestChatEndsOnTheWordAndOnTheEndOfInput(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input string
	}{
		{name: "the word", input: chatEnd + "\n"},
		{name: "end of input", input: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, errs syncBuffer
			code := chat(context.Background(), chatOptions{home: chatHome(t, ""), model: chatAlias}, strings.NewReader(tc.input), &out, &errs)
			if code != 0 {
				t.Fatalf("exit = %d\nstdout:\n%s\nstderr:\n%s", code, out.String(), errs.String())
			}
			if errs.String() != "" {
				t.Errorf("a conversation that simply ended wrote to stderr:\n%s", errs.String())
			}
		})
	}
}

// chatSpans reads the trace the chat recorded, through the same reader
// "agent spans" uses and under the session the chat announced.
func chatSpans(t *testing.T, home, thread string) []server.Span {
	t.Helper()
	var spans []server.Span
	backendServer(t, home).json("GET", "/threads/"+thread+"/spans", "", &spans)
	return spans
}
