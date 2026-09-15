package server

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

// streamed is one subscription the stub handed out, kept so a test can
// publish into it and can see the context the handler subscribed with.
type streamed struct {
	mu     sync.Mutex
	ch     chan Event
	ctx    context.Context
	thread string
	err    error
}

// subscribe is a Backend.Events that hands out one channel the test
// publishes into.
func (s *streamed) subscribe(ctx context.Context, thread string) (<-chan Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	s.ctx, s.thread = ctx, thread
	return s.ch, nil
}

func (s *streamed) subscribedTo() (context.Context, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ctx, s.thread
}

// serveStreaming is serve with an event source wired in.
func serveStreaming(t *testing.T) (*httptest.Server, *calls, *streamed) {
	t.Helper()
	c := &calls{}
	s := &streamed{ch: make(chan Event)}
	b := stubBackend(c)
	b.Events = s.subscribe
	return serveBackend(t, b), c, s
}

// serveBackend starts the API over b.
//
// It closes the server through t.Cleanup rather than a defer so that the
// cleanups open registers, which end the streams, run first: closing an
// httptest server waits for every connection still in flight, and a
// stream is a connection that stays in flight until somebody ends it.
func serveBackend(t *testing.T, b Backend) *httptest.Server {
	t.Helper()
	h, err := New(b, testToken)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ts := httptest.NewServer(h)
	t.Cleanup(ts.Close)
	return ts
}

// open starts a stream request and returns the response with its body
// still arriving, plus a cancel that stands for the client going away.
func open(t *testing.T, ts *httptest.Server, path string) (*http.Response, context.CancelFunc) {
	t.Helper()
	// A deadline rather than a bare cancel, so a head that never
	// arrives -- an unflushed stream is one -- fails the test instead
	// of hanging it.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	req, err := http.NewRequestWithContext(ctx, "GET", ts.URL+path, nil)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testToken)
	res, err := ts.Client().Do(req)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		res.Body.Close()
	})
	return res, cancel
}

// readEvent reads one SSE event off a stream, failing rather than
// hanging if none arrives.
func readEvent(t *testing.T, br *bufio.Reader) string {
	t.Helper()
	type result struct {
		text string
		err  error
	}
	got := make(chan result, 1)
	go func() {
		var b strings.Builder
		for {
			line, err := br.ReadString('\n')
			b.WriteString(line)
			if err != nil {
				got <- result{b.String(), err}
				return
			}
			if line == "\n" {
				got <- result{b.String(), nil}
				return
			}
		}
	}()
	select {
	case r := <-got:
		if r.err != nil && r.text == "" {
			t.Fatalf("reading an event: %v", r.err)
		}
		return r.text
	case <-time.After(5 * time.Second):
		t.Fatal("no event arrived within 5s")
		return ""
	}
}

// The endpoint renders what the backend publishes, one SSE event per
// thing that happened, in order, and closes with a done of its own so a
// client can tell a run that ended from a connection that dropped.
func TestStreamRendersEventsAsTheyHappen(t *testing.T) {
	ts, _, s := serveStreaming(t)
	res, _ := open(t, ts, "/threads/t-1/stream")

	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200", res.StatusCode)
	}
	if got := res.Header.Get("Content-Type"); got != "text/event-stream" {
		t.Errorf("Content-Type = %q, want text/event-stream", got)
	}
	if got := res.Header.Get("Cache-Control"); got != "no-cache" {
		t.Errorf("Cache-Control = %q, want no-cache", got)
	}
	if _, thread := s.subscribedTo(); thread != "t-1" {
		t.Errorf("subscribed to %q, want the thread in the path", thread)
	}

	br := bufio.NewReader(res.Body)
	published := []Event{
		{Kind: EventNode, Node: "assess"},
		{Kind: EventDelta, Node: "assess", Text: "Hello,\nworld", Start: true},
		{Kind: EventDelta, Node: "assess", Text: "!"},
		{Kind: EventNode, Node: "report", Route: "high"},
	}
	want := []string{
		"event: node\ndata: {\"kind\":\"node\",\"node\":\"assess\"}\n\n",
		"event: delta\ndata: {\"kind\":\"delta\",\"node\":\"assess\",\"text\":\"Hello,\\nworld\",\"start\":true}\n\n",
		"event: delta\ndata: {\"kind\":\"delta\",\"node\":\"assess\",\"text\":\"!\"}\n\n",
		"event: node\ndata: {\"kind\":\"node\",\"node\":\"report\",\"route\":\"high\"}\n\n",
		"event: done\ndata: {\"kind\":\"done\"}\n\n",
	}
	for i, e := range published {
		s.ch <- e
		if got := readEvent(t, br); got != want[i] {
			t.Errorf("event %d:\n got  %q\n want %q", i, got, want[i])
		}
	}
	close(s.ch)
	if got := readEvent(t, br); got != want[len(want)-1] {
		t.Errorf("closing event:\n got  %q\n want %q", got, want[len(want)-1])
	}
}

// A run that failed says so on the stream and the stream still closes
// with done, so a client is never left deciding whether more is coming.
func TestStreamCarriesAFailure(t *testing.T) {
	ts, _, s := serveStreaming(t)
	res, _ := open(t, ts, "/threads/t-1/stream")
	br := bufio.NewReader(res.Body)

	s.ch <- Event{Kind: EventError, Node: "assess", Text: "reading response: unexpected EOF"}
	const want = "event: error\ndata: {\"kind\":\"error\",\"node\":\"assess\",\"text\":\"reading response: unexpected EOF\"}\n\n"
	if got := readEvent(t, br); got != want {
		t.Errorf("event:\n got  %q\n want %q", got, want)
	}
	close(s.ch)
	if got := readEvent(t, br); !strings.Contains(got, "event: done") {
		t.Errorf("the stream did not close with done: %q", got)
	}
}

// The headers reach the client before the first event, so a client can
// subscribe and only then ask for the run. Without that the first
// tokens would be generated before anyone was listening.
func TestStreamAnswersBeforeTheFirstEvent(t *testing.T) {
	ts, _, s := serveStreaming(t)
	res, _ := open(t, ts, "/threads/t-1/stream")
	// Do returned, which means the response head arrived, and no event
	// has been published yet.
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200 before anything was published", res.StatusCode)
	}
	if ctx, _ := s.subscribedTo(); ctx == nil {
		t.Fatal("the head arrived before the backend was subscribed")
	}
	s.ch <- Event{Kind: EventDelta, Text: "late"}
	if got := readEvent(t, bufio.NewReader(res.Body)); !strings.Contains(got, "late") {
		t.Errorf("the event published after the head did not arrive: %q", got)
	}
}

// A client that goes away ends the subscription. The context the
// backend was handed is the unsubscribe, and a publisher blocked on a
// reader that has left would otherwise hold the run up.
func TestStreamEndsWhenTheClientGoesAway(t *testing.T) {
	ts, _, s := serveStreaming(t)
	_, cancel := open(t, ts, "/threads/t-1/stream")
	ctx, _ := s.subscribedTo()
	if ctx == nil {
		t.Fatal("the backend was not subscribed")
	}

	cancel()
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the client went away and the subscription was not cancelled")
	}
}

// The handler stops reading when the client goes away. Without that it
// would sit on the channel for ever, holding a goroutine and a
// connection the server waits for at shutdown, which is what closing the
// server here measures: it returns only once the handler has.
func TestStreamStopsReadingWhenTheClientGoesAway(t *testing.T) {
	ts, _, s := serveStreaming(t)
	_, cancel := open(t, ts, "/threads/t-1/stream")
	ctx, _ := s.subscribedTo()
	if ctx == nil {
		t.Fatal("the backend was not subscribed")
	}
	cancel()

	closed := make(chan struct{})
	go func() {
		ts.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("the handler was still reading after the client went away: closing the server waited on it")
	}
}

// A daemon built without an event source refuses the stream rather than
// holding a connection open that will never carry anything.
func TestStreamIsRefusedWithoutAnEventSource(t *testing.T) {
	ts, c := serve(t)
	status, body := call(t, ts, "GET", "/threads/t-1/stream", "", testToken)
	if status != http.StatusServiceUnavailable {
		t.Errorf("status %d, want 503\n%s", status, body)
	}
	if !strings.Contains(body, "publishes no events") {
		t.Errorf("the refusal does not say why: %s", body)
	}
	if len(c.list()) != 0 {
		t.Errorf("a refused stream reached the backend: %v", c.list())
	}
}

// A subscription that cannot be made is reported, not answered with an
// empty stream that looks like a run doing nothing.
func TestStreamReportsASubscriptionItCannotMake(t *testing.T) {
	c := &calls{}
	s := &streamed{err: errors.New("the run registry is closed")}
	b := stubBackend(c)
	b.Events = s.subscribe
	ts := serveBackend(t, b)

	status, body := call(t, ts, "GET", "/threads/t-1/stream", "", testToken)
	if status != http.StatusInternalServerError {
		t.Errorf("status %d, want 500\n%s", status, body)
	}
	if !strings.Contains(body, "the run registry is closed") || !strings.Contains(body, "t-1") {
		t.Errorf("the refusal does not name the thread and the reason: %s", body)
	}
}

// A backend that hands back neither a channel nor a reason is a bug in
// the composition root, and the stream says so rather than blocking for
// ever on a nil channel.
func TestStreamRefusesASubscriptionWithNoChannel(t *testing.T) {
	c := &calls{}
	b := stubBackend(c)
	b.Events = func(ctx context.Context, thread string) (<-chan Event, error) { return nil, nil }
	ts := serveBackend(t, b)

	status, body := call(t, ts, "GET", "/threads/t-1/stream", "", testToken)
	if status != http.StatusInternalServerError {
		t.Errorf("status %d, want 500\n%s", status, body)
	}
	if !strings.Contains(body, "no events and no reason") {
		t.Errorf("the refusal does not say what was wrong: %s", body)
	}
}

// The stream is behind the same token as every other route, refused
// before anything routes and before the backend is subscribed.
func TestStreamIsRefusedWithoutTheToken(t *testing.T) {
	ts, _, s := serveStreaming(t)
	for name, token := range map[string]string{"no token": "", "wrong token": strings.Repeat("f", 64)} {
		status, body := call(t, ts, "GET", "/threads/t-1/stream", "", token)
		if status != http.StatusUnauthorized {
			t.Errorf("%s: status %d, want 401\n%s", name, status, body)
		}
		if !strings.Contains(body, "/home/x/api-token") {
			t.Errorf("%s: the refusal does not say where the token is:\n%s", name, body)
		}
	}
	if ctx, _ := s.subscribedTo(); ctx != nil {
		t.Error("an unauthenticated request reached the event source")
	}
}

// The stream is a GET and nothing else, and an unknown path under
// threads is still nothing.
func TestStreamTakesOnlyAGet(t *testing.T) {
	ts, _, _ := serveStreaming(t)
	if status, _ := call(t, ts, "POST", "/threads/t-1/stream", "", testToken); status != http.StatusMethodNotAllowed {
		t.Errorf("POST to the stream: status %d, want 405", status)
	}
	if status, _ := call(t, ts, "GET", "/threads/t-1/streams", "", testToken); status != http.StatusNotFound {
		t.Errorf("a path that is not the stream: status %d, want 404", status)
	}
}

// The stream does not take the run slot. Watching a run is the whole
// point of the endpoint, and a stream queued behind the run it is
// watching would deliver the run's events after the run had finished.
func TestStreamRunsAlongsideARunInFlight(t *testing.T) {
	c := &calls{}
	s := &streamed{ch: make(chan Event)}
	b := stubBackend(c)
	b.Events = s.subscribe
	started, finish := make(chan struct{}), make(chan struct{})
	b.Run = func(r RunRequest, stdout, stderr io.Writer) (string, int) {
		close(started)
		<-finish
		return "t-1", 0
	}
	ts := serveBackend(t, b)
	finished := false
	defer func() {
		if !finished {
			close(finish)
		}
	}()

	ran := make(chan int, 1)
	go func() {
		status, _ := call(t, ts, "POST", "/runs", `{"definition":"/tmp/long.yaml"}`, testToken)
		ran <- status
	}()
	<-started

	res, _ := open(t, ts, "/threads/t-1/stream")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("a stream during a run: status %d, want 200", res.StatusCode)
	}
	br := bufio.NewReader(res.Body)
	s.ch <- Event{Kind: EventDelta, Node: "assess", Text: "mid-run"}
	if got := readEvent(t, br); !strings.Contains(got, "mid-run") {
		t.Errorf("an event published during the run did not arrive: %q", got)
	}

	close(finish)
	finished = true
	if got := <-ran; got != http.StatusOK {
		t.Errorf("the run: status %d, want 200", got)
	}
}

// A ResponseWriter that cannot be flushed would buffer the whole stream
// and deliver it as a recording, so it is refused.
func TestStreamRefusesAWriterItCannotFlush(t *testing.T) {
	c := &calls{}
	s := &streamed{ch: make(chan Event)}
	b := stubBackend(c)
	b.Events = s.subscribe
	h, err := New(b, testToken)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("GET", "/threads/t-1/stream", nil)
	req.Header.Set("Authorization", "Bearer "+testToken)
	rec := httptest.NewRecorder()
	h.ServeHTTP(unflushable{rec}, req)

	if rec.Code != http.StatusInternalServerError {
		t.Errorf("status %d, want 500\n%s", rec.Code, rec.Body)
	}
	if !strings.Contains(rec.Body.String(), "cannot be flushed") {
		t.Errorf("the refusal does not say why: %s", rec.Body)
	}
	if ctx, _ := s.subscribedTo(); ctx != nil {
		t.Error("a connection that could not be flushed still subscribed")
	}
}

// unflushable hides the recorder's Flush, which is the one thing the
// stream needs from a ResponseWriter.
type unflushable struct{ rec *httptest.ResponseRecorder }

func (u unflushable) Header() http.Header         { return u.rec.Header() }
func (u unflushable) Write(b []byte) (int, error) { return u.rec.Write(b) }
func (u unflushable) WriteHeader(status int)      { u.rec.WriteHeader(status) }

// callStream is one GET of a stream expected to be refused before it
// becomes one. The deadline is what turns a request the guard let
// through into a failed test rather than a hung one: a served stream
// holds its connection open until somebody ends it.
func callStream(t *testing.T, ts *httptest.Server, path string) (int, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", ts.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testToken)
	res, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(body)
}

// The stream endpoint judges its thread id the way its three sibling
// {thread} routes do, against the same inputs.
//
// The id only keys a subscription today, so nothing reaches the
// filesystem through it, and that is the reason to close it now rather
// than a reason not to: a publisher keyed by the id the caller sent is
// one edit away from being a path, and the guard costs a line. The mux
// is not the guard either, for the reason checkThread gives: a literal
// slash 404s, but "..%2F..%2Fpwn" is unescaped into PathValue and
// arrives looking like an ordinary id.
func TestAStreamThreadIdIsOnePathSegment(t *testing.T) {
	ts, _, s := serveStreaming(t)
	for _, thread := range []string{"../../../tmp/pwn", "../../etc", "a\x00b", "....", "x y"} {
		escaped := url.PathEscape(thread)
		status, body := callStream(t, ts, "/threads/"+escaped+"/stream")
		if status != http.StatusBadRequest || !strings.Contains(body, "is not a thread id") {
			t.Errorf("stream of %q (sent as %q): status %d, want 400 refusing the id\n%s", thread, escaped, status, body)
		}
	}
	if _, thread := s.subscribedTo(); thread != "" {
		t.Errorf("a refused thread id reached the backend as a subscription: %q", thread)
	}

	// What the daemon itself generates still streams, and the guard
	// runs before the subscription rather than after it.
	for _, thread := range []string{"hello-world-a1b2c3d4", "----a1b2c3d4", "t.1_2"} {
		res, cancel := open(t, ts, "/threads/"+thread+"/stream")
		if res.StatusCode != http.StatusOK {
			t.Errorf("thread %q was refused: status %d", thread, res.StatusCode)
		}
		if _, got := s.subscribedTo(); got != thread {
			t.Errorf("subscribed to %q, want %q", got, thread)
		}
		cancel()
	}
}

// A thread id the guard refuses is refused before the 503 a daemon with
// no event source gives, since a request that is not a request is not
// one the daemon's wiring gets to answer.
func TestAStreamThreadIdIsJudgedBeforeTheEventSource(t *testing.T) {
	ts := serveBackend(t, stubBackend(&calls{}))
	status, body := callStream(t, ts, "/threads/"+url.PathEscape("../../etc")+"/stream")
	if status != http.StatusBadRequest || !strings.Contains(body, "is not a thread id") {
		t.Errorf("status %d, want 400 refusing the id\n%s", status, body)
	}
}
