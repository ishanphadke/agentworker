package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/server"
)

// streamedDef is two model calls in sequence, so a stream of it carries
// two nodes, the route between them, and each node's output attributed
// to the node that produced it.
const streamedDef = `
version: v1
name: streamed
entry: draft
state:
  draft: string
  check: string
nodes:
  draft:
    kind: model
    model: fast
    prompt: Draft it.
    output_schema:
      type: object
      properties:
        draft: { type: string }
        mood: { type: string, enum: [glad, flat] }
      required: [draft, mood]
    outputs:
      draft: draft
    routes: [glad, flat]
  review:
    kind: model
    model: fast
    inputs:
      draft: draft
    prompt: Review it.
    output_schema:
      type: object
      properties:
        check: { type: string }
      required: [check]
    outputs:
      check: check
edges:
  draft:
    glad: review
    flat: review
`

// sseModelServer answers each chat completion with the next answer,
// split into one SSE chunk per fragment, and refuses a request that did
// not ask for a stream: a daemon that publishes deltas has to be asking
// for them.
func sseModelServer(t *testing.T, answers ...[]string) *httptest.Server {
	t.Helper()
	calls := make(chan []string, len(answers))
	for _, a := range answers {
		calls <- a
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(body), `"stream":true`) {
			t.Errorf("the daemon's model request did not ask for a stream:\n%s", body)
		}
		var fragments []string
		select {
		case fragments = <-calls:
		default:
			t.Errorf("the run made more model calls than the test scripted")
			fragments = []string{"{}"}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		for _, f := range fragments {
			chunk, _ := json.Marshal(map[string]any{
				"choices": []any{map[string]any{"index": 0, "delta": map[string]any{"content": f}}},
			})
			fmt.Fprintf(w, "data: %s\n\n", chunk)
			w.(http.Flusher).Flush()
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(srv.Close)
	return srv
}

// watch subscribes to a thread's stream and returns a func that waits
// for the stream to close and hands back what it carried.
//
// Do returns once the head has arrived, and the handler flushes the
// head before any event, so by the time this returns the subscription
// exists and the run can be asked for.
func watch(t *testing.T, a api, thread string) func() []server.Event {
	t.Helper()
	req, err := http.NewRequest("GET", a.base+"/threads/"+thread+"/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+a.token)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(res.Body)
		res.Body.Close()
		t.Fatalf("subscribing to %s: status %d\n%s", thread, res.StatusCode, body)
	}
	if got := res.Header.Get("Content-Type"); got != "text/event-stream" {
		t.Errorf("Content-Type = %q, want text/event-stream", got)
	}

	raw := make(chan []byte, 1)
	go func() {
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		raw <- b
	}()

	return func() []server.Event {
		t.Helper()
		select {
		case b := <-raw:
			return parseEvents(t, string(b))
		case <-time.After(60 * time.Second):
			t.Fatal("the stream did not close within 60s")
			return nil
		}
	}
}

// parseEvents reads an SSE body back into the events it carried,
// checking that each block names its kind as the event name.
func parseEvents(t *testing.T, body string) []server.Event {
	t.Helper()
	var out []server.Event
	for _, block := range strings.Split(body, "\n\n") {
		if strings.TrimSpace(block) == "" {
			continue
		}
		var name, data string
		for _, line := range strings.Split(block, "\n") {
			switch {
			case strings.HasPrefix(line, "event: "):
				name = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
				data = strings.TrimPrefix(line, "data: ")
			}
		}
		var e server.Event
		if err := json.Unmarshal([]byte(data), &e); err != nil {
			t.Fatalf("an event's data is not JSON: %v\n%s", err, block)
		}
		if string(e.Kind) != name {
			t.Errorf("event named %q carries kind %q", name, e.Kind)
		}
		out = append(out, e)
	}
	return out
}

// shape renders the non-delta events in order, with the deltas between
// them counted, so a test asserts the run's shape without depending on
// how a server chose to fragment it.
func shape(evs []server.Event) []string {
	var out []string
	deltas := 0
	flush := func() {
		if deltas > 0 {
			out = append(out, fmt.Sprintf("%d delta(s)", deltas))
			deltas = 0
		}
	}
	for _, e := range evs {
		if e.Kind == server.EventDelta {
			deltas++
			continue
		}
		flush()
		s := string(e.Kind)
		if e.Node != "" {
			s += " " + e.Node
		}
		if e.Route != "" {
			s += " <-" + e.Route
		}
		out = append(out, s)
	}
	flush()
	return out
}

// text joins the fragments a node produced, which is what a watcher
// renders.
func text(evs []server.Event, node string) string {
	var b strings.Builder
	for _, e := range evs {
		if e.Kind == server.EventDelta && e.Node == node {
			b.WriteString(e.Text)
		}
	}
	return b.String()
}

// The load-bearing claim of the wiring: a run asked for over the API is
// watchable over the API, with the model's output arriving as it is
// generated, attributed to the node generating it, in the order the run
// went, and a done at the end.
func TestTheDaemonStreamsARunAskedForOverTheAPI(t *testing.T) {
	model := sseModelServer(t,
		[]string{`{"draft":`, `"a rainy `, `day","mood":`, `"glad"}`},
		[]string{`{"check":`, `"fine"}`},
	)
	home := t.TempDir()
	path := writeFile(t, t.TempDir(), "streamed.yaml", streamedDef)
	a := backendServer(t, home)

	const thread = "streamed-a1b2c3d4"
	// Subscribed before the run is asked for, which is the order that
	// is sure of the first token.
	wait := watch(t, a, thread)

	var report server.Report
	a.json("POST", "/runs?wait=true", fmt.Sprintf(`{"definition":%q,"thread":%q,"model_url":%q}`, path, thread, model.URL), &report)
	if report.Exit != 0 {
		t.Fatalf("exit = %d\nstdout:\n%s\nstderr:\n%s", report.Exit, report.Stdout, report.Stderr)
	}

	evs := wait()
	want := []string{"node draft", "4 delta(s)", "node review <-glad", "2 delta(s)", "done"}
	if got := shape(evs); !equalStrings(got, want) {
		t.Errorf("the stream went:\n got  %v\n want %v", got, want)
	}
	if got, want := text(evs, "draft"), `{"draft":"a rainy day","mood":"glad"}`; got != want {
		t.Errorf("draft's fragments joined to %q, want %q", got, want)
	}
	if got, want := text(evs, "review"), `{"check":"fine"}`; got != want {
		t.Errorf("review's fragments joined to %q, want %q", got, want)
	}
	// One block per model call, marked where the call began.
	var starts []string
	for _, e := range evs {
		if e.Kind == server.EventDelta && e.Start {
			starts = append(starts, e.Node)
		}
	}
	if !equalStrings(starts, []string{"draft", "review"}) {
		t.Errorf("blocks opened by %v, want one per model call", starts)
	}
}

// A run that failed says so on the stream, with the reason the report
// carries, and the stream still closes.
func TestAFailedRunSaysSoOnTheStream(t *testing.T) {
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprint(w, `{"error":{"message":"the model is not loaded","type":"server_error"}}`)
	}))
	t.Cleanup(model.Close)

	home := t.TempDir()
	path := writeFile(t, t.TempDir(), "streamed.yaml", streamedDef)
	a := backendServer(t, home)

	const thread = "streamed-failing1"
	wait := watch(t, a, thread)

	var report server.Report
	a.json("POST", "/runs?wait=true", fmt.Sprintf(`{"definition":%q,"thread":%q,"model_url":%q}`, path, thread, model.URL), &report)
	if report.Exit != 1 {
		t.Fatalf("exit = %d, want the run to have failed\nstdout:\n%s\nstderr:\n%s", report.Exit, report.Stdout, report.Stderr)
	}

	evs := wait()
	if len(evs) < 2 || evs[len(evs)-1].Kind != server.EventDone || evs[len(evs)-2].Kind != server.EventError {
		t.Fatalf("the stream did not end with an error and a done: %v", shape(evs))
	}
	if !strings.Contains(evs[len(evs)-2].Text, "the model is not loaded") {
		t.Errorf("the error event does not say why: %q", evs[len(evs)-2].Text)
	}
}

// A subscription is one thread's. Another thread's run is not published
// into it, and the subscription outlives that run.
func TestAWatcherSeesOnlyItsOwnThread(t *testing.T) {
	b := newBroker()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mine, err := b.Events(ctx, "mine")
	if err != nil {
		t.Fatal(err)
	}

	// Both runs at once, their hooks taking turns.
	done, theirs := b.begin("theirs"), b.live("theirs")
	mineDone, yours := b.begin("mine"), b.live("mine")
	yours.enter("assess", "")
	theirs.enter("book", "")
	theirs.delta(models.Delta{Text: "not yours", Start: true})
	yours.delta(models.Delta{Text: "yours", Start: true})
	done(1, "not your failure")
	mineDone(0, "")

	var got []server.Event
	for e := range mine {
		got = append(got, e)
	}
	want := []string{"node assess", "1 delta(s)"}
	if !equalStrings(shape(got), want) {
		t.Errorf("the watcher saw %v, want %v", shape(got), want)
	}
	if got[1].Text != "yours" || got[1].Node != "assess" {
		t.Errorf("fragment = %+v, want only this thread's, on its own node", got[1])
	}
}

// The request's context is the unsubscribe, which is what the
// Backend.Events contract asks for.
func TestAClientGoingAwayEndsItsSubscription(t *testing.T) {
	b := newBroker()
	ctx, cancel := context.WithCancel(context.Background())
	ch, err := b.Events(ctx, "t")
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case _, open := <-ch:
		if open {
			t.Error("a cancelled subscription is still carrying events")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the subscription did not end when its context did")
	}
}

// A watcher that has stopped reading does not hold the run up. The
// stream is the live view and the spans are what a run is read back
// from, so a gap in one client's view is the right price for a daemon
// no dead connection can stall.
func TestAWatcherThatStoppedReadingDoesNotHoldTheRunUp(t *testing.T) {
	b := newBroker()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, err := b.Events(ctx, "t"); err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		end := b.begin("t")
		b.live("t").enter("assess", "")
		for i := 0; i < watcherBuffer*4; i++ {
			b.live("t").delta(models.Delta{Text: "x"})
		}
		end(0, "")
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("publishing blocked on a watcher that was not reading")
	}
}

// Nothing is published between runs. A hook still firing then belongs
// to a run the daemon did not start, and it has no thread to be
// attributed to.
func TestNothingIsPublishedWhenNoRunIsInFlight(t *testing.T) {
	b := newBroker()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, err := b.Events(ctx, "t")
	if err != nil {
		t.Fatal(err)
	}
	b.live("t").enter("assess", "")
	b.live("t").delta(models.Delta{Text: "stray", Start: true})
	select {
	case e := <-ch:
		t.Errorf("an event was published with no run in flight: %+v", e)
	default:
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// The resumed half of a run is as watchable as the half that parked.
// The thread is the same thread, so a client watches it the same way,
// and it is a second stream because the first one ended when the run
// stopped for a person.
func TestTheResumedHalfOfARunIsStreamedToo(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)
	a := backendServer(t, home)

	const thread = "shout-a1b2c3d4"
	first := watch(t, a, thread)

	var run server.Report
	a.json("POST", "/runs?wait=true", fmt.Sprintf(`{"definition":%q,"thread":%q,"set":["parts=[\"hello, world\"]"]}`, path, thread), &run)
	if run.Exit != exitParked {
		t.Fatalf("run exit = %d, want %d (parked)\nstderr:\n%s", run.Exit, exitParked, run.Stderr)
	}
	// A parked run did not fail, so the stream closes with done and no
	// error: what it is waiting for is in the inbox. shout is entered
	// before it asks, since asking is what running it did.
	if got, want := shape(first()), []string{"node assemble", "node shout <-assembled", "done"}; !equalStrings(got, want) {
		t.Errorf("the parked run's stream went %v, want %v", got, want)
	}

	var asks []server.Ask
	a.json("GET", "/inbox?definition="+path, "", &asks)
	if len(asks) != 1 {
		t.Fatalf("inbox lists %d threads, want the parked one", len(asks))
	}

	second := watch(t, a, thread)
	var resumed server.Report
	a.json("POST", "/threads/"+thread+"/resume?wait=true", fmt.Sprintf(`{"definition":%q,"route":"approve","at":%d}`, path, asks[0].Seq), &resumed)
	if resumed.Exit != 0 {
		t.Fatalf("resume exit = %d\nstdout:\n%s\nstderr:\n%s", resumed.Exit, resumed.Stdout, resumed.Stderr)
	}
	if got, want := shape(second()), []string{"node shout", "done"}; !equalStrings(got, want) {
		t.Errorf("the resumed run's stream went %v, want %v", got, want)
	}
}
