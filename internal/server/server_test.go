package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/scheduler"
)

const testToken = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// fakeReader is a trace of whatever the test put in it.
type fakeReader struct {
	spans []observability.Span
	err   error
}

func (f fakeReader) Spans(ctx context.Context, fl observability.Filter) ([]observability.Span, error) {
	if f.err != nil {
		return nil, f.err
	}
	var out []observability.Span
	for _, s := range f.spans {
		if fl.SessionID == "" || s.SessionID == fl.SessionID {
			out = append(out, s)
		}
	}
	return out, nil
}

// calls records what the stub backend was asked, so a test can say a
// refused request reached nothing.
type calls struct {
	mu   sync.Mutex
	seen []string
}

func (c *calls) add(s string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seen = append(c.seen, s)
}

func (c *calls) list() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.seen...)
}

// stubBackend is a Backend whose every function records the call and
// answers something recognisable, so a test can see what reached it.
func stubBackend(c *calls) Backend {
	return Backend{
		Inbox: func(ctx context.Context, definition string) ([]engine.PendingAsk, error) {
			c.add("inbox " + definition)
			return []engine.PendingAsk{
				{ThreadID: "t-1", Seq: 2, Node: "shout", Kind: engine.KindTool, Graph: "shout", Surface: "hello", Routes: []string{"approve", "deny"},
					Since: time.Date(2026, 9, 15, 12, 0, 0, 0, time.UTC), Expires: time.Date(2026, 9, 16, 12, 0, 0, 0, time.UTC)},
				{ThreadID: "t-2", Seq: 1, Node: "gate", Graph: "other", Since: time.Date(2026, 9, 15, 13, 0, 0, 0, time.UTC),
					Note: `parked by graph "other", not the given definition, so only what the checkpoint recorded is shown`},
			}, nil
		},
		Spans: fakeReader{spans: []observability.Span{
			{SessionID: "t-1", Seq: 0, Time: time.Date(2026, 9, 15, 12, 0, 1, 0, time.UTC), Tool: "uppercase", Surface: "hello",
				Verdict: permissions.VerdictAsk, Ask: &observability.AskOutcome{Approved: true, Latency: 1500 * time.Millisecond}},
			{SessionID: "t-1", Seq: 1, Time: time.Date(2026, 9, 15, 12, 0, 2, 0, time.UTC), Tool: "uppercase", Surface: "hello",
				Verdict: permissions.VerdictAllow, Rule: mustRule("uppercase(hello*)"), Outcome: observability.OutcomeRan},
			{SessionID: "other", Seq: 0, Tool: "system_prompt", Verdict: permissions.VerdictAllow, Ref: "abc"},
		}},
		Run: func(r RunRequest, stdout, stderr io.Writer) (string, int) {
			c.add("run " + r.Definition)
			fmt.Fprintf(stdout, "running %q\n", r.Definition)
			fmt.Fprintln(stderr, "a warning")
			return "t-new", 3
		},
		Resume: func(thread string, r ResumeRequest, stdout, stderr io.Writer) int {
			c.add("resume " + thread + " " + r.Route)
			fmt.Fprintf(stdout, "resuming %s\n", thread)
			return 0
		},
		Validate: func(r ValidateRequest, stdout, stderr io.Writer) int {
			c.add("validate " + r.Definition + " models=" + r.Models)
			fmt.Fprintf(stdout, "%s is valid\n", r.Definition)
			return 0
		},
		Schedule: func() (*scheduler.Config, string, error) {
			c.add("schedule")
			return &scheduler.Config{
				CheckpointTTL: 7 * 24 * time.Hour,
				Schedules: []scheduler.Schedule{{
					Name: "tidy", Trigger: scheduler.Interval{Every: 90 * time.Minute}, Definition: "/srv/tidy.yaml",
					Options: scheduler.RunOptions{ModelURL: "http://m", Rules: "/etc/p.yaml"},
				}},
			}, "/home/x/schedule.yaml", nil
		},
		TokenPath: "/home/x/api-token",
	}
}

func mustRule(s string) *permissions.Rule {
	r, err := permissions.ParseRule(s)
	if err != nil {
		panic(err)
	}
	return &r
}

// serve starts the API over the stub backend and returns the server and
// the calls it records.
func serve(t *testing.T) (*httptest.Server, *calls) {
	t.Helper()
	c := &calls{}
	h, err := New(stubBackend(c), testToken)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ts := httptest.NewServer(h)
	t.Cleanup(ts.Close)
	return ts, c
}

// call makes one request with the token, and returns the status and the
// body.
func call(t *testing.T, ts *httptest.Server, method, path, body string, token string) (int, string) {
	t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, ts.URL+path, rd)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, string(data)
}

func decodeInto(t *testing.T, body string, v any) {
	t.Helper()
	if err := json.Unmarshal([]byte(body), v); err != nil {
		t.Fatalf("response is not the JSON expected: %v\n%s", err, body)
	}
}

func TestNewRefusesAnIncompleteBackend(t *testing.T) {
	c := &calls{}
	breaks := map[string]func(*Backend){
		"Inbox":    func(b *Backend) { b.Inbox = nil },
		"Spans":    func(b *Backend) { b.Spans = nil },
		"Run":      func(b *Backend) { b.Run = nil },
		"Resume":   func(b *Backend) { b.Resume = nil },
		"Validate": func(b *Backend) { b.Validate = nil },
		"Schedule": func(b *Backend) { b.Schedule = nil },
	}
	for name, brk := range breaks {
		b := stubBackend(c)
		brk(&b)
		if _, err := New(b, testToken); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("a Backend with no %s was not refused by name: %v", name, err)
		}
	}
	if _, err := New(stubBackend(c), ""); err == nil || !strings.Contains(err.Error(), "empty token") {
		t.Errorf("an empty token was not refused: %v", err)
	}
}

// Every route, and a path that is no route, is refused without the token
// or with the wrong one, before anything is looked up: the backend sees
// nothing and the refusal says where the token is.
func TestEveryRequestIsRefusedWithoutTheToken(t *testing.T) {
	ts, c := serve(t)
	routes := []struct{ method, path, body string }{
		{"GET", "/inbox?definition=x.yaml", ""},
		{"GET", "/threads/t-1/spans", ""},
		{"POST", "/threads/t-1/resume", `{"definition":"x.yaml","route":"approve"}`},
		{"POST", "/runs", `{"definition":"x.yaml"}`},
		{"GET", "/validate?definition=x.yaml", ""},
		{"GET", "/schedule", ""},
		{"GET", "/no-such-route", ""},
	}
	for _, r := range routes {
		for name, token := range map[string]string{"no token": "", "wrong token": strings.Repeat("f", 64)} {
			status, body := call(t, ts, r.method, r.path, r.body, token)
			if status != http.StatusUnauthorized {
				t.Errorf("%s %s with %s: status %d, want 401\n%s", r.method, r.path, name, status, body)
			}
			if !strings.Contains(body, "/home/x/api-token") {
				t.Errorf("%s %s with %s: refusal does not say where the token is:\n%s", r.method, r.path, name, body)
			}
		}
	}
	if seen := c.list(); len(seen) != 0 {
		t.Errorf("an unauthenticated request reached the backend: %v", seen)
	}

	// The header the refusal carries, so a client knows the scheme.
	req, _ := http.NewRequest("GET", ts.URL+"/schedule", nil)
	res, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if got := res.Header.Get("WWW-Authenticate"); !strings.HasPrefix(got, "Bearer") {
		t.Errorf("WWW-Authenticate = %q, want a Bearer challenge", got)
	}
}

// The inbox is engine.Pending under the definition named, rendered with
// nothing claimed the engine did not resolve: a thread another graph
// parked has no kind and carries its note.
func TestInboxListsWhatPendingReturns(t *testing.T) {
	ts, c := serve(t)
	status, body := call(t, ts, "GET", "/inbox?definition=/tmp/shout.yaml", "", testToken)
	if status != http.StatusOK {
		t.Fatalf("status %d\n%s", status, body)
	}
	if seen := c.list(); len(seen) != 1 || seen[0] != "inbox /tmp/shout.yaml" {
		t.Errorf("backend saw %v, want the inbox read under the definition", seen)
	}

	var asks []Ask
	decodeInto(t, body, &asks)
	if len(asks) != 2 {
		t.Fatalf("got %d asks, want 2\n%s", len(asks), body)
	}
	first := asks[0]
	if first.Thread != "t-1" || first.Seq != 2 || first.Node != "shout" || first.Kind != "tool" || first.Surface != "hello" {
		t.Errorf("first ask = %+v", first)
	}
	if strings.Join(first.Routes, ",") != "approve,deny" {
		t.Errorf("first ask routes = %v", first.Routes)
	}
	if first.Expires == nil || !first.Expires.Equal(time.Date(2026, 9, 16, 12, 0, 0, 0, time.UTC)) {
		t.Errorf("first ask expires = %v, want the engine's", first.Expires)
	}
	second := asks[1]
	if second.Kind != "" {
		t.Errorf("a thread another graph parked was given kind %q, want none", second.Kind)
	}
	if second.Expires != nil {
		t.Errorf("a thread another graph parked was given an expiry %v, want none", second.Expires)
	}
	if !strings.Contains(second.Note, `parked by graph "other"`) {
		t.Errorf("second ask lost the engine's note: %+v", second)
	}
	if !strings.Contains(body, `"kind": "tool"`) || strings.Contains(body, `"kind": "invalid"`) {
		t.Errorf("kind is not spelled out, or the zero kind leaked:\n%s", body)
	}
}

func TestInboxNeedsADefinition(t *testing.T) {
	ts, c := serve(t)
	status, body := call(t, ts, "GET", "/inbox", "", testToken)
	if status != http.StatusBadRequest || !strings.Contains(body, "definition is required") {
		t.Errorf("status %d, want 400 naming the missing definition\n%s", status, body)
	}
	if len(c.list()) != 0 {
		t.Errorf("a refused request reached the backend: %v", c.list())
	}
}

// The trace is the Reader filtered to the thread, every field carried: a
// nil rule is null rather than left out, an answer carries its latency,
// and a runner read carries its ref.
func TestSpansRendersTheThreadsTrace(t *testing.T) {
	ts, _ := serve(t)
	status, body := call(t, ts, "GET", "/threads/t-1/spans", "", testToken)
	if status != http.StatusOK {
		t.Fatalf("status %d\n%s", status, body)
	}
	var spans []Span
	decodeInto(t, body, &spans)
	if len(spans) != 2 {
		t.Fatalf("got %d spans, want the thread's 2\n%s", len(spans), body)
	}
	ask := spans[0]
	if ask.Verdict != "ask" || ask.Rule != nil || ask.Ask == nil || !ask.Ask.Approved || ask.Ask.Latency != "1.5s" {
		t.Errorf("ask span = %+v", ask)
	}
	if !strings.Contains(body, `"rule": null`) {
		t.Errorf("a nil rule is not rendered as null:\n%s", body)
	}
	allow := spans[1]
	if allow.Verdict != "allow" || allow.Rule == nil || *allow.Rule != "uppercase(hello*)" || allow.Outcome != "ran" || allow.Ask != nil {
		t.Errorf("allow span = %+v", allow)
	}

	status, body = call(t, ts, "GET", "/threads/nobody/spans", "", testToken)
	if status != http.StatusOK || strings.TrimSpace(body) != "[]" {
		t.Errorf("an unknown thread: status %d body %q, want 200 and an empty list", status, body)
	}
}

func TestSpansReportsAStoreItCannotRead(t *testing.T) {
	c := &calls{}
	b := stubBackend(c)
	b.Spans = fakeReader{err: errors.New("row 3 does not decode")}
	h, err := New(b, testToken)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(h)
	defer ts.Close()
	status, body := call(t, ts, "GET", "/threads/t-1/spans", "", testToken)
	if status != http.StatusInternalServerError || !strings.Contains(body, "row 3 does not decode") {
		t.Errorf("status %d body %s, want 500 carrying the store's error", status, body)
	}
}

// A run is the request handed to the backend as "agent run" would be
// invoked, and the report is the thread it ran as, the exit code and what
// it printed.
func TestRunReportsTheThreadExitAndOutput(t *testing.T) {
	ts, c := serve(t)
	status, body := call(t, ts, "POST", "/runs", `{"definition":"/tmp/shout.yaml","set":["parts=[\"hi\"]"],"allow":["uppercase(hi*)"]}`, testToken)
	if status != http.StatusOK {
		t.Fatalf("status %d\n%s", status, body)
	}
	var rep Report
	decodeInto(t, body, &rep)
	if rep.Thread != "t-new" || rep.Exit != 3 || !strings.Contains(rep.Stdout, `running "/tmp/shout.yaml"`) || !strings.Contains(rep.Stderr, "a warning") {
		t.Errorf("report = %+v", rep)
	}
	if seen := c.list(); len(seen) != 1 || seen[0] != "run /tmp/shout.yaml" {
		t.Errorf("backend saw %v", seen)
	}
}

// What the request parser refuses, before anything runs: no definition,
// a memory flag without its pair, a key the command does not take, a body
// that is not JSON, and one that is more than one object.
func TestRunRefusesABadRequestBeforeRunning(t *testing.T) {
	ts, c := serve(t)
	bad := []struct{ name, body, want string }{
		{"no definition", `{}`, "definition is required"},
		{"memory_dir alone", `{"definition":"x.yaml","memory_dir":"/m"}`, "memory_dir and memory_group configure memory together"},
		{"memory_group alone", `{"definition":"x.yaml","memory_group":"g"}`, "memory_dir and memory_group configure memory together"},
		{"unknown key", `{"definition":"x.yaml","model-url":"http://m"}`, `unknown field \"model-url\"`},
		{"not json", `definition=x.yaml`, "request body"},
		{"two objects", `{"definition":"x.yaml"} {"definition":"y.yaml"}`, "one JSON object"},
	}
	for _, tt := range bad {
		status, body := call(t, ts, "POST", "/runs", tt.body, testToken)
		if status != http.StatusBadRequest || !strings.Contains(body, tt.want) {
			t.Errorf("%s: status %d, want 400 saying %q\n%s", tt.name, status, tt.want, body)
		}
	}
	if seen := c.list(); len(seen) != 0 {
		t.Errorf("a refused request reached the backend: %v", seen)
	}
}

// A resume carries the route and the checkpoint, and tells a runtime key
// left out from one given empty, which is the whole of what "agent
// resume" needs to inherit or override.
func TestResumeCarriesTheAnswerAndTellsOmittedFromEmpty(t *testing.T) {
	c := &calls{}
	b := stubBackend(c)
	var got ResumeRequest
	b.Resume = func(thread string, r ResumeRequest, stdout, stderr io.Writer) int {
		got = r
		c.add("resume " + thread)
		return 0
	}
	h, err := New(b, testToken)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(h)
	defer ts.Close()

	status, body := call(t, ts, "POST", "/threads/t-1/resume",
		`{"definition":"/tmp/shout.yaml","route":"approve","at":2,"grant":true,"model_url":"","models":"/etc/m.yaml"}`, testToken)
	if status != http.StatusOK {
		t.Fatalf("status %d\n%s", status, body)
	}
	if seen := c.list(); len(seen) != 1 || seen[0] != "resume t-1" {
		t.Errorf("backend saw %v", seen)
	}
	if got.Route != "approve" || got.At == nil || *got.At != 2 || !got.Grant {
		t.Errorf("resume request = %+v", got)
	}
	if got.ModelURL == nil || *got.ModelURL != "" {
		t.Errorf("model_url given empty arrived as %v, want an empty override", got.ModelURL)
	}
	if got.Models == nil || *got.Models != "/etc/m.yaml" {
		t.Errorf("models arrived as %v", got.Models)
	}
	if got.Permissions != nil || got.MemoryDir != nil || got.MemoryGroup != nil {
		t.Errorf("a key left out arrived as an override: %+v", got)
	}
	var rep Report
	decodeInto(t, body, &rep)
	if rep.Thread != "t-1" || rep.Exit != 0 {
		t.Errorf("report = %+v", rep)
	}
}

func TestResumeRefusesABadRequestBeforeAnswering(t *testing.T) {
	ts, c := serve(t)
	bad := []struct{ name, body, want string }{
		{"no definition", `{"route":"approve"}`, "definition is required"},
		{"no route", `{"definition":"x.yaml"}`, "route is required"},
		{"negative at", `{"definition":"x.yaml","route":"approve","at":-1}`, "not negative"},
	}
	for _, tt := range bad {
		status, body := call(t, ts, "POST", "/threads/t-1/resume", tt.body, testToken)
		if status != http.StatusBadRequest || !strings.Contains(body, tt.want) {
			t.Errorf("%s: status %d, want 400 saying %q\n%s", tt.name, status, tt.want, body)
		}
	}
	if seen := c.list(); len(seen) != 0 {
		t.Errorf("a refused request reached the backend: %v", seen)
	}
}

// One run or resume at a time: a second request while one is in flight
// is refused at once, naming what is running, and reaches nothing. The
// slot frees when the first finishes.
func TestASecondRunIsRefusedWhileOneIsInFlight(t *testing.T) {
	c := &calls{}
	b := stubBackend(c)
	started := make(chan struct{})
	finish := make(chan struct{})
	// Only the first run blocks. A later one that reaches the backend is
	// the failure this test exists to catch, and it answers at once so
	// the assertion below reports it rather than a hang.
	var runs atomic.Int32
	b.Run = func(r RunRequest, stdout, stderr io.Writer) (string, int) {
		c.add("run " + r.Definition)
		if runs.Add(1) > 1 {
			return "t-2", 0
		}
		close(started)
		<-finish
		return "t-1", 0
	}
	h, err := New(b, testToken)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(h)
	defer ts.Close()
	// Deferred after ts.Close so it runs first: a failure that leaves the
	// first run blocked would otherwise hang ts.Close, which waits for
	// every request in flight.
	finished := false
	defer func() {
		if !finished {
			close(finish)
		}
	}()

	first := make(chan int, 1)
	go func() {
		status, _ := call(t, ts, "POST", "/runs", `{"definition":"/tmp/long.yaml"}`, testToken)
		first <- status
	}()
	<-started

	status, body := call(t, ts, "POST", "/runs", `{"definition":"/tmp/other.yaml"}`, testToken)
	if status != http.StatusConflict || !strings.Contains(body, "run of /tmp/long.yaml is in flight") {
		t.Errorf("second run: status %d, want 409 naming the first\n%s", status, body)
	}
	status, body = call(t, ts, "POST", "/threads/t-9/resume", `{"definition":"/tmp/x.yaml","route":"approve"}`, testToken)
	if status != http.StatusConflict {
		t.Errorf("a resume during a run: status %d, want 409\n%s", status, body)
	}
	if seen := c.list(); len(seen) != 1 {
		t.Errorf("a refused request reached the backend: %v", seen)
	}

	close(finish)
	finished = true
	if got := <-first; got != http.StatusOK {
		t.Errorf("first run: status %d, want 200", got)
	}
	status, body = call(t, ts, "POST", "/threads/t-9/resume", `{"definition":"/tmp/x.yaml","route":"approve"}`, testToken)
	if status != http.StatusOK {
		t.Errorf("after the run finished a resume was refused: status %d\n%s", status, body)
	}
}

func TestValidateReportsTheCommandsOutcome(t *testing.T) {
	ts, c := serve(t)
	status, body := call(t, ts, "GET", "/validate?definition=/tmp/shout.yaml&models=/etc/m.yaml", "", testToken)
	if status != http.StatusOK {
		t.Fatalf("status %d\n%s", status, body)
	}
	var rep Report
	decodeInto(t, body, &rep)
	if rep.Exit != 0 || !strings.Contains(rep.Stdout, "/tmp/shout.yaml is valid") {
		t.Errorf("report = %+v", rep)
	}
	if seen := c.list(); len(seen) != 1 || seen[0] != "validate /tmp/shout.yaml models=/etc/m.yaml" {
		t.Errorf("backend saw %v", seen)
	}
	if status, body := call(t, ts, "GET", "/validate", "", testToken); status != http.StatusBadRequest || !strings.Contains(body, "definition is required") {
		t.Errorf("no definition: status %d\n%s", status, body)
	}
}

// The schedule is the file as the scheduler read it: its path, the
// lifetimes with never spelled out, and each job with its trigger in the
// file's own words.
func TestScheduleRendersTheFileAsRead(t *testing.T) {
	ts, _ := serve(t)
	status, body := call(t, ts, "GET", "/schedule", "", testToken)
	if status != http.StatusOK {
		t.Fatalf("status %d\n%s", status, body)
	}
	var s Schedule
	decodeInto(t, body, &s)
	if s.Path != "/home/x/schedule.yaml" || s.CheckpointTTL != "168h0m0s" || s.SpanTTL != "never" {
		t.Errorf("schedule = %+v", s)
	}
	if len(s.Schedules) != 1 {
		t.Fatalf("got %d schedules, want 1\n%s", len(s.Schedules), body)
	}
	job := s.Schedules[0]
	if job.Name != "tidy" || job.Trigger != "every 1h30m0s" || job.Definition != "/srv/tidy.yaml" || job.ModelURL != "http://m" || job.Permissions != "/etc/p.yaml" {
		t.Errorf("job = %+v", job)
	}
}

func TestScheduleReportsAFileItCannotRead(t *testing.T) {
	c := &calls{}
	b := stubBackend(c)
	b.Schedule = func() (*scheduler.Config, string, error) { return nil, "", errors.New("schedule /x: no such file") }
	h, err := New(b, testToken)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(h)
	defer ts.Close()
	status, body := call(t, ts, "GET", "/schedule", "", testToken)
	if status != http.StatusInternalServerError || !strings.Contains(body, "schedule /x: no such file") {
		t.Errorf("status %d body %s", status, body)
	}
}

// A path that is no route, and a route with the wrong method, are
// refused by the mux once the token is right.
func TestUnknownRoutesAndMethods(t *testing.T) {
	ts, c := serve(t)
	if status, _ := call(t, ts, "GET", "/no-such-route", "", testToken); status != http.StatusNotFound {
		t.Errorf("unknown route: status %d, want 404", status)
	}
	if status, _ := call(t, ts, "DELETE", "/runs", "", testToken); status != http.StatusMethodNotAllowed {
		t.Errorf("wrong method: status %d, want 405", status)
	}
	if len(c.list()) != 0 {
		t.Errorf("a refused request reached the backend: %v", c.list())
	}
}

// Two runs launched together, with nothing between them: the losing
// request reads what the winning one is recording, and only the run slot
// stands between the two. This is the shape production has. The test
// above does not have it, because its stub signals after the slot is
// taken, which orders the winner's write before the loser's read and
// hides a race under -race that a real pair of clients would find.
func TestTwoConcurrentRunsRaceOnNothing(t *testing.T) {
	c := &calls{}
	b := stubBackend(c)
	// The winner blocks here until the test frees it, so the first
	// answer back is the loser's refusal. Nothing is signalled from
	// inside the run: a signal here is the happens-before edge this test
	// exists to do without.
	free := make(chan struct{})
	b.Run = func(r RunRequest, stdout, stderr io.Writer) (string, int) {
		<-free
		return "t-1", 0
	}
	h, err := New(b, testToken)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(h)
	defer ts.Close()

	var once sync.Once
	release := func() { once.Do(func() { close(free) }) }
	defer release()

	start := make(chan struct{})
	statuses := make(chan int, 2)
	for _, def := range []string{"/tmp/a.yaml", "/tmp/b.yaml"} {
		go func() {
			<-start
			status, _ := call(t, ts, "POST", "/runs", `{"definition":"`+def+`"}`, testToken)
			statuses <- status
		}()
	}
	close(start)

	var refused int
	select {
	case refused = <-statuses:
	case <-time.After(30 * time.Second):
		release()
		t.Fatal("neither of two concurrent runs answered: one should have been refused at once")
	}
	if refused != http.StatusConflict {
		t.Errorf("the request that did not get the slot: status %d, want 409", refused)
	}
	release()
	if got := <-statuses; got != http.StatusOK {
		t.Errorf("the request that got the slot: status %d, want 200", got)
	}
}

// A thread id is one path segment, whatever the caller sends. The id is
// the path a resume writes the thread's grants to, so one that climbs
// out of the home writes the grant out of it, with no rule evaluated,
// no dispatch and no span. A literal slash never gets this far, since
// /threads/a/b/resume matches no pattern, so the encoded form is the
// one that has to be refused: %2F is unescaped into PathValue and
// arrives looking like an ordinary id. Each of the five reaches the
// backend before this check, and none of them after.
func TestAThreadIdIsOnePathSegment(t *testing.T) {
	ts, c := serve(t)
	for _, thread := range []string{"../../../tmp/pwn", "../../etc", "a\x00b", "....", "x y"} {
		escaped := url.PathEscape(thread)
		status, body := call(t, ts, "POST", "/threads/"+escaped+"/resume",
			`{"definition":"x.yaml","route":"approve","grant":true}`, testToken)
		if status != http.StatusBadRequest || !strings.Contains(body, "is not a thread id") {
			t.Errorf("resume of %q (sent as %q): status %d, want 400 refusing the id\n%s", thread, escaped, status, body)
		}
		status, body = call(t, ts, "GET", "/threads/"+escaped+"/spans", "", testToken)
		if status != http.StatusBadRequest || !strings.Contains(body, "is not a thread id") {
			t.Errorf("spans of %q (sent as %q): status %d, want 400 refusing the id\n%s", thread, escaped, status, body)
		}
		status, body = call(t, ts, "POST", "/runs", `{"definition":"x.yaml","thread":`+jsonString(thread)+`}`, testToken)
		if status != http.StatusBadRequest || !strings.Contains(body, "is not a thread id") {
			t.Errorf("run under %q: status %d, want 400 refusing the id\n%s", thread, status, body)
		}
	}
	if seen := c.list(); len(seen) != 0 {
		t.Errorf("a refused thread id reached the backend: %v", seen)
	}

	// An empty {thread} is no route at all, and an empty one in a run's
	// body is the request asking for an id to be derived, which is what
	// leaving --thread off does.
	if status, _ := call(t, ts, "POST", "/threads//resume", `{"definition":"x.yaml","route":"approve"}`, testToken); status == http.StatusOK {
		t.Error("an empty thread in the path was served")
	}
	status, body := call(t, ts, "POST", "/runs", `{"definition":"x.yaml","thread":""}`, testToken)
	if status != http.StatusOK {
		t.Errorf("a run with no thread was refused: status %d\n%s", status, body)
	}

	// What the daemon itself generates is a slug of the graph's name, a
	// dash and eight hex digits, and a name with nothing in that
	// alphabet slugs to dashes. Neither is refused.
	for _, thread := range []string{"hello-world-a1b2c3d4", "----a1b2c3d4", "t.1_2"} {
		if status, body := call(t, ts, "GET", "/threads/"+thread+"/spans", "", testToken); status != http.StatusOK {
			t.Errorf("thread %q was refused: status %d\n%s", thread, status, body)
		}
	}
}

func jsonString(s string) string {
	b, err := json.Marshal(s)
	if err != nil {
		panic(err)
	}
	return string(b)
}

// A Backend that names no token file gets a refusal that names none.
// That is what the daemon hands it when it is bound past loopback,
// where the path would tell an unauthenticated stranger the OS user's
// name and the layout of their home.
func TestARefusalNamesNoPathWhenTheBackendGivesNone(t *testing.T) {
	c := &calls{}
	b := stubBackend(c)
	b.TokenPath = ""
	h, err := New(b, testToken)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(h)
	defer ts.Close()

	status, body := call(t, ts, "GET", "/schedule", "", "")
	if status != http.StatusUnauthorized {
		t.Fatalf("status %d, want 401\n%s", status, body)
	}
	if !strings.Contains(body, "missing or wrong bearer token") {
		t.Errorf("the refusal does not say what was wrong:\n%s", body)
	}
	for _, leak := range []string{"/home/", "api-token", "the daemon's is in"} {
		if strings.Contains(body, leak) {
			t.Errorf("the refusal leaks %q:\n%s", leak, body)
		}
	}
	if seen := c.list(); len(seen) != 0 {
		t.Errorf("an unauthenticated request reached the backend: %v", seen)
	}
}
