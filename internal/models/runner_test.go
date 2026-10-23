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
	"sync/atomic"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// fakeServer is the honest substitute for a real Ollama install: this
// package could not reach one in this sandbox (curl to localhost:11434
// refused the connection), so every test here runs against a
// httptest.NewServer standing in for an OpenAI-compatible endpoint, per
// the honesty constraint on this issue. Nothing in this file has been
// verified against a real model server.
type fakeServer struct {
	mu        sync.Mutex
	responses []string // raw assistant "content" strings, one per call
	status    []int    // http status per call; 0 means 200
	calls     int
	lastBody  chatRequest
	// lastHeader is the header the server actually received, kept whole
	// so a test can assert on the request that arrived rather than on the
	// field a client was built with. A header that is absent is absent
	// here too, which is what makes "sends nothing" provable.
	lastHeader http.Header
}

func newFakeServer(t *testing.T, responses ...string) (*httptest.Server, *fakeServer) {
	t.Helper()
	fs := &fakeServer{responses: responses}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fs.mu.Lock()
		defer fs.mu.Unlock()

		if r.URL.Path != "/chat/completions" {
			t.Errorf("request path = %q, want /chat/completions", r.URL.Path)
		}

		var req chatRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("server could not decode request: %v", err)
		}
		fs.lastBody = req
		fs.lastHeader = r.Header.Clone()

		i := fs.calls
		fs.calls++

		if i < len(fs.status) && fs.status[i] != 0 {
			w.WriteHeader(fs.status[i])
			fmt.Fprintln(w, `{"error":{"message":"boom","type":"server_error"}}`)
			return
		}

		content := fs.responses[len(fs.responses)-1]
		if i < len(fs.responses) {
			content = fs.responses[i]
		}
		body, err := json.Marshal(map[string]any{
			"choices": []map[string]any{
				{"message": map[string]any{"content": content}},
			},
		})
		if err != nil {
			t.Fatalf("marshalling fake response: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return srv, fs
}

func assessNode() *engine.Node {
	return &engine.Node{
		ID:     "assess",
		Kind:   engine.KindModel,
		Routes: []string{"low", "medium", "high"},
		Model: &engine.ModelNode{
			Model:        "smart",
			Prompt:       "Flag any risky clause.",
			OutputSchema: contractReviewSchema(),
			Outputs:      contractReviewOutputs(),
		},
	}
}

// 1. A clean, valid-enum response resolves in one call.
func TestRunnerRunWithACleanValidResponse(t *testing.T) {
	srv, fs := newFakeServer(t, `{"risk_level":"medium","risks":["auto-renews"]}`)
	r := &Runner{BaseURL: srv.URL}

	res, err := r.Run(context.Background(), assessNode(), nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Route != "medium" {
		t.Errorf("Route = %q, want medium", res.Route)
	}
	if res.Writes["risk_level"] != "medium" {
		t.Errorf("Writes[risk_level] = %v, want medium", res.Writes["risk_level"])
	}
	if fs.calls != 1 {
		t.Errorf("server saw %d calls, want 1", fs.calls)
	}
	if fs.lastBody.Model != "smart" {
		t.Errorf("request model = %q, want smart", fs.lastBody.Model)
	}
}

// 2. An out-of-enum response fires the repair path and then succeeds.
func TestRunnerRunRepairsAnOutOfEnumResponse(t *testing.T) {
	srv, fs := newFakeServer(t,
		`{"risk_level":"extreme","risks":[]}`,
		`{"risk_level":"high","risks":["liability shift"]}`,
	)
	r := &Runner{BaseURL: srv.URL}

	res, err := r.Run(context.Background(), assessNode(), nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Route != "high" {
		t.Errorf("Route = %q, want high", res.Route)
	}
	if fs.calls != 2 {
		t.Errorf("server saw %d calls, want 2 (initial + one repair)", fs.calls)
	}
}

// 3. A malformed-JSON response also fires the repair path.
func TestRunnerRunRepairsMalformedJSON(t *testing.T) {
	srv, fs := newFakeServer(t,
		`{"risk_level": "high"`, // truncated
		`{"risk_level":"high","risks":["liability shift"]}`,
	)
	r := &Runner{BaseURL: srv.URL}

	res, err := r.Run(context.Background(), assessNode(), nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Route != "high" {
		t.Errorf("Route = %q, want high", res.Route)
	}
	if fs.calls != 2 {
		t.Errorf("server saw %d calls, want 2 (initial + one repair)", fs.calls)
	}
}

// 4. A response that never resolves, even after repair attempts are
// exhausted, falls through to an error rather than looping forever. This
// is the boundary the engine's own error-route/retry-ceiling machinery
// takes over from (execute.go's hasErrorRoute and runNode); Run itself
// never retries across separate calls, only within this one.
func TestRunnerRunFallsThroughToErrorWhenRepairIsExhausted(t *testing.T) {
	srv, fs := newFakeServer(t, `garbage, not json`)
	r := &Runner{BaseURL: srv.URL, RepairAttempts: 2}

	_, err := r.Run(context.Background(), assessNode(), nil)
	if err == nil {
		t.Fatal("Run should have failed")
	}
	if !strings.Contains(err.Error(), "assess") {
		t.Errorf("err = %v, want it to name the node", err)
	}
	if fs.calls != 3 {
		t.Errorf("server saw %d calls, want 3 (initial + 2 repairs, exactly RepairAttempts)", fs.calls)
	}
}

// A transport-level failure (here, a 500) should not be treated as
// repairable: repair.go's loop exists for content that fails to parse or
// falls outside the enum, not for the server itself failing.
func TestRunnerRunDoesNotRepairAServerError(t *testing.T) {
	srv, fs := newFakeServer(t, "")
	fs.status = []int{http.StatusInternalServerError}
	r := &Runner{BaseURL: srv.URL}

	_, err := r.Run(context.Background(), assessNode(), nil)
	if err == nil {
		t.Fatal("Run should have failed")
	}
	if fs.calls != 1 {
		t.Errorf("server saw %d calls, want exactly 1: a 500 should not spend repair attempts", fs.calls)
	}
}

// A single-route node (like draft_redlines in the contract-review sample)
// has no enum to check, and its route comes back regardless of what the
// schema declares.
func TestRunnerRunWithASingleRouteNode(t *testing.T) {
	srv, _ := newFakeServer(t, `{"redlines":"strike clause 4"}`)
	r := &Runner{BaseURL: srv.URL}

	n := &engine.Node{
		ID:     "draft_redlines",
		Kind:   engine.KindModel,
		Routes: []string{"drafted"},
		Model: &engine.ModelNode{
			Model:  "smart",
			Prompt: "Draft redlines.",
			OutputSchema: map[string]any{
				"type":       "object",
				"properties": map[string]any{"redlines": map[string]any{"type": "string"}},
			},
			Outputs: map[string]string{"redlines": "redlines"},
		},
	}

	res, err := r.Run(context.Background(), n, nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Route != "drafted" {
		t.Errorf("Route = %q, want drafted", res.Route)
	}
	if res.Writes["redlines"] != "strike clause 4" {
		t.Errorf("Writes[redlines] = %v, want the drafted text", res.Writes["redlines"])
	}
}

// A model node with no output_schema at all (legal per validate.go when
// the node also declares no routes) should still get a plain completion
// and just carry no writes.
func TestRunnerRunWithNoOutputSchema(t *testing.T) {
	srv, fs := newFakeServer(t, "just some prose, no schema to satisfy")
	r := &Runner{BaseURL: srv.URL}

	n := &engine.Node{
		ID:   "summarize",
		Kind: engine.KindModel,
		Model: &engine.ModelNode{
			Model:  "smart",
			Prompt: "Summarize the thread.",
		},
	}

	res, err := r.Run(context.Background(), n, nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Route != "" {
		t.Errorf("Route = %q, want empty for a node with no routes", res.Route)
	}
	if res.Writes != nil {
		t.Errorf("Writes = %v, want nil with no schema to declare fields", res.Writes)
	}
	if fs.lastBody.ResponseFormat != nil {
		t.Error("request set response_format even though the node declares no output_schema")
	}
}

// A Runner left to its own defaults must still be bounded in time, by
// phase and not by a total. nothing else on the model path carries a
// clock: a node's retry ceiling counts failures rather than seconds, and
// the per-tool timeouts DESIGN.md section 7 relies on live in the tool
// layer, which a model node never enters. A server that accepts the
// connection and then never answers would park the run indefinitely.
//
// The default client carries no total, because a total is what made a
// long agent turn on a local model fail as a dead server
// (agentworker-np1).
func TestADefaultRunnerIsBoundedByPhaseNotByATotal(t *testing.T) {
	r := &Runner{}
	if got := r.httpClient().Timeout; got != 0 {
		t.Errorf("default client timeout = %v, want none: Timeouts bounds the request", got)
	}
	if got := r.Timeouts.firstToken(); got != DefaultFirstTokenTimeout || got <= 0 {
		t.Errorf("first-token bound = %v, want DefaultFirstTokenTimeout", got)
	}
	if got := r.Timeouts.idle(); got != DefaultIdleTimeout || got <= 0 {
		t.Errorf("idle bound = %v, want DefaultIdleTimeout", got)
	}
}

// The bound has to reach send, and a request that trips it is a
// protocol-level failure like any other: re-prompting a connection that
// stopped answering cannot improve it, so it must not spend repair
// attempts on the way out.
func TestRunSurfacesATimeoutWithoutSpendingRepairAttempts(t *testing.T) {
	block := make(chan struct{})
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		<-block
	}))
	t.Cleanup(func() {
		close(block)
		srv.Close()
	})

	done := make(chan error, 1)
	go func() {
		r := &Runner{BaseURL: srv.URL, Timeouts: Timeouts{FirstToken: 100 * time.Millisecond}}
		_, err := r.Run(context.Background(), assessNode(), nil)
		done <- err
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Run should have failed against a server that never answers")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run is still blocked on a server that never answers")
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Errorf("server saw %d calls, want exactly 1: a timeout should not spend repair attempts", got)
	}
}

// The Runner exists to drop into Executor{Runner: registry.Register(engine.KindModel, runner)}
// the same way registry_test.go's stub backends do; this exercises that
// wiring end to end against the fake server rather than a hand-rolled stub.
func TestRunnerDropsIntoAnExecutorThroughTheRegistry(t *testing.T) {
	srv, _ := newFakeServer(t, `{"risk_level":"low","risks":[]}`)

	const def = `
version: v1
name: mini-contract-review
entry: assess
state:
  risk_level: string
  risks: { type: array, reducer: append }
nodes:
  assess:
    kind: model
    model: smart
    prompt: Flag any risky clause.
    output_schema:
      type: object
      properties:
        risk_level: { type: string, enum: [low, medium, high] }
        risks: { type: array, items: { type: string } }
      required: [risk_level, risks]
    outputs:
      risk_level: risk_level
      risks: risks
    routes: [low, medium, high]
  cleared:
    kind: function
    fn: noop
  escalate:
    kind: function
    fn: noop
edges:
  assess:
    low: cleared
    medium: escalate
    high: escalate
`
	g, err := engine.Load([]byte(def), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	reg := engine.NewRegistry().
		Register(engine.KindModel, &Runner{BaseURL: srv.URL}).
		Register(engine.KindFunction, engine.RunnerFunc(func(ctx context.Context, n *engine.Node, s *engine.State) (engine.Result, error) {
			return engine.Result{}, nil
		}))

	ex := &engine.Executor{Graph: g, Runner: reg, Checkpointer: engine.NewMemoryCheckpointer()}
	final, err := ex.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}
	if v, _ := final.State.Get("risk_level"); v != "low" {
		t.Errorf("risk_level = %v, want low", v)
	}
	if v, _ := final.State.Get("cleared"); v != nil {
		t.Errorf("unexpected state for cleared: %v", v)
	}
}

// The input half, end to end. Run once discarded the state it was handed,
// so contract-review's assess node never received the contract it exists
// to assess. The value has to reach the wire, in its own turn, with the
// prompt still verbatim.
func TestRunSendsStateToTheModel(t *testing.T) {
	srv, fs := newFakeServer(t, `{"risk_level":"high","risks":["auto-renews"]}`)

	channels := []engine.Channel{{Name: "contract", Type: engine.TypeString}}
	s := stateWith(t, channels, engine.Writes{"contract": "Clause 4 auto-renews for five years."})

	n := assessNode()
	n.Model.Inputs = map[string]string{"document": "contract"}

	if _, err := (&Runner{BaseURL: srv.URL}).Run(context.Background(), n, s); err != nil {
		t.Fatalf("Run: %v", err)
	}

	msgs := fs.lastBody.Messages
	if len(msgs) != 2 {
		t.Fatalf("server saw %d messages, want 2: the values and the prompt", len(msgs))
	}
	if !strings.Contains(msgs[0].Content, "Clause 4 auto-renews") {
		t.Errorf("first message = %q, want it to carry the contract", msgs[0].Content)
	}
	if msgs[1].Content != "Flag any risky clause." {
		t.Errorf("second message = %q, want the prompt unchanged", msgs[1].Content)
	}
}

// The output half, end to end, on the shape the format could not express
// before: a property named for what the model produces, landing in a
// channel named for what the graph collects. Under the old rule this
// wrote a "summary" channel the graph does not declare and the run died
// at State.Merge with the model call already paid for.
func TestRunWritesToTheMappedChannelThroughAnExecutor(t *testing.T) {
	srv, _ := newFakeServer(t, `{"summary":"three threads need a reply"}`)

	const def = `
version: v1
name: mini-digest
entry: summarize
state:
  threads: { type: array, reducer: append }
  summaries: { type: array, reducer: append }
nodes:
  summarize:
    kind: model
    model: fast
    inputs:
      threads: threads
    prompt: Summarize the threads.
    output_schema:
      type: object
      properties:
        summary: { type: string }
      required: [summary]
    outputs:
      summary: summaries
`
	g, err := engine.Load([]byte(def), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	reg := engine.NewRegistry().Register(engine.KindModel, &Runner{BaseURL: srv.URL})
	ex := &engine.Executor{Graph: g, Runner: reg, Checkpointer: engine.NewMemoryCheckpointer()}

	final, err := ex.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}

	got, _ := final.State.Get("summaries")
	items, ok := got.([]any)
	if !ok || len(items) != 1 || items[0] != "three threads need a reply" {
		t.Errorf("summaries = %#v, want the summary appended under the channel outputs names", got)
	}
	if v, ok := final.State.Get("summary"); ok {
		t.Errorf("state holds a %q channel (%v), which the graph never declared", "summary", v)
	}
}

// outputs is the only source of writes, so a property nothing maps is not
// stored even when the model answered with it and the schema declares it.
func TestRunDoesNotWriteAnUnmappedProperty(t *testing.T) {
	srv, _ := newFakeServer(t, `{"risk_level":"high","risks":["auto-renews"]}`)

	n := assessNode()
	n.Model.Outputs = map[string]string{"risk_level": "risk_level"}

	res, err := (&Runner{BaseURL: srv.URL}).Run(context.Background(), n, nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Route != "high" {
		t.Errorf("Route = %q, want high: the route is independent of what is written", res.Route)
	}
	if _, ok := res.Writes["risks"]; ok {
		t.Error("Writes includes risks, which outputs does not map")
	}
	if res.Writes["risk_level"] != "high" {
		t.Errorf("Writes[risk_level] = %v, want high", res.Writes["risk_level"])
	}
}

// A model that keeps answering null for a required field fails here, in
// the node that produced it. Before agentworker-anw Run succeeded with
// the nil in its writes, the channel took it, and the run failed at the
// next reader with that reader's name on the error.
func TestRunnerRunNamesTheNodeWhenARequiredFieldStaysNull(t *testing.T) {
	srv, fs := newFakeServer(t, `{"summary":null}`)
	r := &Runner{BaseURL: srv.URL, RepairAttempts: 1}

	n := &engine.Node{
		ID:     "summarize",
		Kind:   engine.KindModel,
		Routes: []string{"done"},
		Model: &engine.ModelNode{
			Model:  "fast",
			Prompt: "Summarize the window.",
			OutputSchema: map[string]any{
				"type":       "object",
				"properties": map[string]any{"summary": map[string]any{"type": "string"}},
				"required":   []any{"summary"},
			},
			Outputs: map[string]string{"summary": "digest"},
		},
	}

	res, err := r.Run(context.Background(), n, nil)
	if err == nil {
		t.Fatalf("Run succeeded with Writes %#v, want it to fail: a nil in a string channel is otherwise the next reader's to fail on", res.Writes)
	}
	if !strings.Contains(err.Error(), `"summarize"`) {
		t.Errorf("err = %v, want it to name the model node", err)
	}
	if !strings.Contains(err.Error(), "summary") || !strings.Contains(err.Error(), "null") {
		t.Errorf("err = %v, want it to name the field and say it was null", err)
	}
	if fs.calls != 2 {
		t.Errorf("server saw %d calls, want 2 (initial + one repair): the null must reach the repair loop", fs.calls)
	}
}

// testSecret is the string every leak test hunts for. It is distinctive
// on purpose: a test that greps the whole formatted value for it fails on
// any path that renders the secret, including ones nobody thought of.
const testSecret = "sk-test-DO-NOT-LOG-9f3a2b"

// TestRunnerSendsTheCredentialAsABearerToken asserts on the request that
// arrived at the server, not on the field the client was built with: the
// bug being closed is that nothing put the value on the wire.
func TestRunnerSendsTheCredentialAsABearerToken(t *testing.T) {
	srv, fs := newFakeServer(t, `{"risk_level":"medium","risks":[]}`)
	r := &Runner{BaseURL: srv.URL, APIKey: NewCredential(testSecret)}

	if _, err := r.Run(context.Background(), assessNode(), nil); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got, want := fs.lastHeader.Get("Authorization"), "Bearer "+testSecret; got != want {
		t.Errorf("Authorization = %q, want %q", got, want)
	}
}

// TestRunnerSendsNoAuthorizationHeaderWithoutACredential keeps the local
// endpoint on exactly the request it had before: an unauthenticated
// server should not have to ignore a header, and a client with no
// credential has nothing to say.
func TestRunnerSendsNoAuthorizationHeaderWithoutACredential(t *testing.T) {
	srv, fs := newFakeServer(t, `{"risk_level":"medium","risks":[]}`)
	r := &Runner{BaseURL: srv.URL}

	if _, err := r.Run(context.Background(), assessNode(), nil); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := fs.lastHeader.Values("Authorization"); len(got) != 0 {
		t.Errorf("Authorization = %q, want the header absent", got)
	}
}

// TestCredentialNeverRendersItsSecret walks every rendering a credential
// could reach, on the credential itself and on a Runner holding one,
// since a debug line is far likelier to print the client than the key.
func TestCredentialNeverRendersItsSecret(t *testing.T) {
	c := NewCredential(testSecret)
	r := &Runner{BaseURL: "http://example.invalid/v1", APIKey: c}

	renders := map[string]string{
		"String":         c.String(),
		"GoString":       c.GoString(),
		"%v":             fmt.Sprintf("%v", c),
		"%s":             fmt.Sprintf("%s", c),
		"%q":             fmt.Sprintf("%q", c),
		"%#v":            fmt.Sprintf("%#v", c),
		"%+v":            fmt.Sprintf("%+v", c),
		"runner %v":      fmt.Sprintf("%v", r),
		"runner %+v":     fmt.Sprintf("%+v", r),
		"runner %#v":     fmt.Sprintf("%#v", r),
		"runner value":   fmt.Sprintf("%+v", *r),
		"runner deref#v": fmt.Sprintf("%#v", *r),
	}

	text, err := c.MarshalText()
	if err != nil {
		t.Fatalf("MarshalText: %v", err)
	}
	renders["MarshalText"] = string(text)

	encoded, err := json.Marshal(c)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	renders["json.Marshal"] = string(encoded)

	encoded, err = json.Marshal(struct {
		Key Credential `json:"key"`
	}{Key: c})
	if err != nil {
		t.Fatalf("json.Marshal of a struct field: %v", err)
	}
	renders["json.Marshal field"] = string(encoded)

	for name, got := range renders {
		if strings.Contains(got, testSecret) {
			t.Errorf("%s rendered the secret: %s", name, got)
		}
		if !strings.Contains(got, credentialPlaceholder) {
			t.Errorf("%s = %s, want it to say the credential is set", name, got)
		}
	}
}

// TestZeroCredentialRendersAsUnset keeps the redaction from claiming a
// credential nobody set. An operator reading a debug line has to be able
// to tell "no key configured" from "key configured", which is exactly the
// question a 401 raises.
func TestZeroCredentialRendersAsUnset(t *testing.T) {
	var c Credential
	if c.Set() {
		t.Error("the zero Credential reports itself set")
	}
	if got := fmt.Sprintf("%v", c); got != "" {
		t.Errorf("%%v of the zero Credential = %q, want empty", got)
	}
	if got := c.GoString(); strings.Contains(got, credentialPlaceholder) {
		t.Errorf("GoString of the zero Credential = %q, want it to show nothing is set", got)
	}
}

// TestCredentialFromEnv reads the one variable, and reads an unset
// variable as no credential rather than as an empty key.
func TestCredentialFromEnv(t *testing.T) {
	t.Setenv(APIKeyEnv, testSecret)
	c := CredentialFromEnv()
	if !c.Set() {
		t.Fatal("CredentialFromEnv found nothing with the variable set")
	}
	if c.secret != testSecret {
		t.Errorf("CredentialFromEnv read %q, want the variable's value", c.String())
	}

	t.Setenv(APIKeyEnv, "")
	if CredentialFromEnv().Set() {
		t.Error("an empty variable is a credential, want it to be none")
	}
}

// TestErrorsDoNotCarryTheCredential covers every failure the chat path
// can return with a credential set. A key reaches "agent run"'s stderr
// through an error or not at all, so the check is the whole error text
// against the secret.
func TestErrorsDoNotCarryTheCredential(t *testing.T) {
	cred := NewCredential(testSecret)

	// A server that answers with a refusal, the shape a bad key gets.
	refusing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		fmt.Fprintf(w, `{"error":{"message":"invalid api key","type":"auth"}}`)
	}))
	defer refusing.Close()

	// A server that is not there at all, the transport-failure shape.
	gone := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	goneURL := gone.URL
	gone.Close()

	cases := map[string]*Runner{
		"unauthorized":      {BaseURL: refusing.URL, APIKey: cred},
		"transport failure": {BaseURL: goneURL, APIKey: cred},
	}
	for name, r := range cases {
		_, err := r.Run(context.Background(), assessNode(), nil)
		if err == nil {
			t.Fatalf("%s: Run succeeded, want it to fail", name)
		}
		if strings.Contains(err.Error(), testSecret) {
			t.Errorf("%s: error carries the credential: %v", name, err)
		}
	}
}

// TestTransportErrorRedactsAKeyInTheBaseURLQuery covers the one place the
// standard library does not: http.Client strips a userinfo password out
// of the *url.Error it builds and leaves the query string alone, so a key
// passed as a query parameter would otherwise reach stderr whole.
func TestTransportErrorRedactsAKeyInTheBaseURLQuery(t *testing.T) {
	gone := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	goneURL := gone.URL
	gone.Close()

	r := &Runner{BaseURL: goneURL + "/v1?api-key=" + testSecret}
	_, err := r.Run(context.Background(), assessNode(), nil)
	if err == nil {
		t.Fatal("Run succeeded against a closed server, want it to fail")
	}
	if strings.Contains(err.Error(), testSecret) {
		t.Errorf("error carries the key from the URL query: %v", err)
	}
	if !strings.Contains(err.Error(), "api-key") {
		t.Errorf("error = %v, want the parameter name kept so the URL is still readable", err)
	}
}

// TestSystemPromptSpanDoesNotCarryTheCredential checks the only span this
// package writes. Span has no field a credential belongs in, and this
// fails if one ever acquires it: the whole recorded value is formatted
// and searched.
func TestSystemPromptSpanDoesNotCarryTheCredential(t *testing.T) {
	srv, _ := newFakeServer(t, `{"summary":"short"}`)
	rec := &spyRecorder{}
	r := &Runner{
		BaseURL:      srv.URL,
		APIKey:       NewCredential(testSecret),
		SystemPrompt: &stubPrompt{prompt: "be careful"},
		Recorder:     rec,
	}

	runModelGraph(t, r, "t-credential")

	spans := rec.recorded()
	if len(spans) != 1 {
		t.Fatalf("recorded %d spans, want 1", len(spans))
	}
	for _, rendered := range []string{
		fmt.Sprintf("%v", spans[0]),
		fmt.Sprintf("%+v", spans[0]),
		fmt.Sprintf("%#v", spans[0]),
	} {
		if strings.Contains(rendered, testSecret) {
			t.Errorf("a span carries the credential: %s", rendered)
		}
	}
}

// TestRunRefusesAnOversizedResponseWithoutSpendingARepair proves both
// halves of the response cap. The caller gets a *ResponseLimitError
// rather than half an answer, and the repair loop never sees it: a
// truncated body would have arrived as malformed JSON, which is exactly
// what repair.go re-prompts for, so it would have spent the node's
// attempts on a defect no re-prompt can fix.
func TestRunRefusesAnOversizedResponseWithoutSpendingARepair(t *testing.T) {
	srv, fs := newFakeServer(t, `{"risk_level":"medium","risks":["`+strings.Repeat("x", 4096)+`"]}`)
	r := &Runner{BaseURL: srv.URL, MaxResponseBytes: 1024}

	if _, err := r.Run(context.Background(), assessNode(), nil); err == nil {
		t.Fatal("Run succeeded on a response over the limit, want it to fail")
	} else {
		var limitErr *ResponseLimitError
		if !errors.As(err, &limitErr) {
			t.Fatalf("err = %v (%T), want a *ResponseLimitError", err, err)
		}
		if limitErr.Limit != 1024 {
			t.Errorf("ResponseLimitError.Limit = %d, want 1024", limitErr.Limit)
		}
		if limitErr.Path != chatPath {
			t.Errorf("ResponseLimitError.Path = %q, want %q", limitErr.Path, chatPath)
		}
	}
	if fs.calls != 1 {
		t.Errorf("server saw %d calls, want 1: an oversized body must not be repaired", fs.calls)
	}
}

// The boundary, both sides of it. A body of exactly the limit is a body
// that fits, and the byte after it is what proves there was more.
func TestAResponseExactlyAtTheLimitIsRead(t *testing.T) {
	body := []byte(`{"choices":[{"message":{"content":"{\"risk_level\":\"medium\",\"risks\":[]}"}}]}`)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write(body)
	}))
	defer srv.Close()

	exact := int64(len(body))
	r := &Runner{BaseURL: srv.URL, MaxResponseBytes: exact}
	if _, err := r.Run(context.Background(), assessNode(), nil); err != nil {
		t.Errorf("Run refused a body of exactly %d bytes at a limit of %d: %v", exact, exact, err)
	}

	r = &Runner{BaseURL: srv.URL, MaxResponseBytes: exact - 1}
	if _, err := r.Run(context.Background(), assessNode(), nil); err == nil {
		t.Errorf("Run read %d bytes at a limit of %d", exact, exact-1)
	}
}

// A request that cannot be built is not one to pay for. The node fails
// before the model is called and before the app-wide prompt is read, so
// there is no span claiming a read on the way to a call that never
// happened.
func TestRunRefusesAnOversizedChannelBeforeCallingTheModel(t *testing.T) {
	srv, fs := newFakeServer(t, `{"risk_level":"medium","risks":[]}`)
	src := &stubPrompt{prompt: "be careful"}
	rec := &spyRecorder{}
	r := &Runner{BaseURL: srv.URL, MaxInputChars: 500, SystemPrompt: src, Recorder: rec}

	s := stateWith(t, []engine.Channel{{Name: "contract", Type: engine.TypeString}},
		engine.Writes{"contract": strings.Repeat("clause ", 200)})
	n := assessNode()
	n.Model.Inputs = map[string]string{"document": "contract"}

	_, err := r.Run(context.Background(), n, s)
	if err == nil {
		t.Fatal("Run succeeded on a channel over the limit, want it to fail")
	}
	var limitErr *InputLimitError
	if !errors.As(err, &limitErr) {
		t.Fatalf("err = %v (%T), want an *InputLimitError", err, err)
	}
	if limitErr.Input != "document" {
		t.Errorf("InputLimitError.Input = %q, want the node's name for the channel", limitErr.Input)
	}
	if !strings.Contains(err.Error(), `"assess"`) {
		t.Errorf("err = %v, want it to name the node", err)
	}
	if fs.calls != 0 {
		t.Errorf("server saw %d calls, want 0", fs.calls)
	}
	if src.reads != 0 {
		t.Errorf("the app-wide prompt was read %d times, want 0", src.reads)
	}
	if spans := rec.recorded(); len(spans) != 0 {
		t.Errorf("recorded %d spans, want 0: nothing was read and nothing was called", len(spans))
	}
}

// The zero value of each client is the configured one, so a caller that
// sets neither field still has both limits.
func TestTheDefaultLimitsApplyWhenUnset(t *testing.T) {
	r := &Runner{}
	if got := r.maxResponseBytes(); got != DefaultMaxResponseBytes {
		t.Errorf("Runner.maxResponseBytes() = %d, want %d", got, DefaultMaxResponseBytes)
	}
	if got := r.maxInputChars(); got != DefaultMaxInputChars {
		t.Errorf("Runner.maxInputChars() = %d, want %d", got, DefaultMaxInputChars)
	}
	if got := (&Embedder{}).maxResponseBytes(); got != DefaultMaxResponseBytes {
		t.Errorf("Embedder.maxResponseBytes() = %d, want %d", got, DefaultMaxResponseBytes)
	}
}
