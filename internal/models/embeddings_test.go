package models

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// embedServer stands in for an OpenAI-compatible /v1/embeddings endpoint,
// the same honest substitute runner_test.go's fakeServer is for the chat
// path: nothing in this file has been verified against a real embedding
// model.
type embedServer struct {
	mu         sync.Mutex
	vectors    map[string][]float32 // vector per known input text
	model      string               // model name the built response reports
	status     int                  // http status; 0 means 200
	rawBody    string               // when set, sent verbatim in place of a built envelope
	calls      int
	lastModel  string
	lastInput  any         // the request's decoded input field: a string or a []any
	lastHeader http.Header // the header that arrived, kept whole so absence is provable
}

func newEmbedServer(t *testing.T, model string, vectors map[string][]float32) (*httptest.Server, *embedServer) {
	t.Helper()
	es := &embedServer{model: model, vectors: vectors}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		es.mu.Lock()
		defer es.mu.Unlock()

		if r.URL.Path != "/embeddings" {
			t.Errorf("request path = %q, want /embeddings", r.URL.Path)
		}

		var req struct {
			Model string `json:"model"`
			Input any    `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("server could not decode request: %v", err)
		}
		es.calls++
		es.lastModel = req.Model
		es.lastInput = req.Input
		es.lastHeader = r.Header.Clone()

		if es.status != 0 {
			w.WriteHeader(es.status)
			fmt.Fprintln(w, `{"error":{"message":"boom","type":"server_error"}}`)
			return
		}
		if es.rawBody != "" {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, es.rawBody)
			return
		}

		var texts []string
		switch in := req.Input.(type) {
		case string:
			texts = []string{in}
		case []any:
			for _, v := range in {
				s, _ := v.(string)
				texts = append(texts, s)
			}
		default:
			t.Errorf("input field decoded as %T, want a string or an array", req.Input)
		}

		data := make([]map[string]any, len(texts))
		for i, text := range texts {
			vec, known := es.vectors[text]
			if !known {
				t.Errorf("server got unknown input %q", text)
			}
			data[i] = map[string]any{"object": "embedding", "index": i, "embedding": vec}
		}
		body, err := json.Marshal(map[string]any{"object": "list", "data": data, "model": es.model})
		if err != nil {
			t.Fatalf("marshalling fake response: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return srv, es
}

// 1. One text in, one vector out, with the input sent as a JSON string
// rather than a one-element array.
func TestEmbedASingleText(t *testing.T) {
	srv, es := newEmbedServer(t, "nomic-embed-text", map[string][]float32{
		"the tenant pays all repairs": {0.1, 0.2, 0.3, 0.4},
	})
	e := NewEmbedder(srv.URL)

	res, err := e.Embed(context.Background(), "embed-model", "the tenant pays all repairs")
	if err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if len(res.Vectors) != 1 {
		t.Fatalf("got %d vectors, want 1", len(res.Vectors))
	}
	if want := []float32{0.1, 0.2, 0.3, 0.4}; !slices.Equal(res.Vectors[0], want) {
		t.Errorf("Vectors[0] = %v, want %v", res.Vectors[0], want)
	}
	if es.calls != 1 {
		t.Errorf("server saw %d calls, want 1", es.calls)
	}
	if es.lastModel != "embed-model" {
		t.Errorf("request model = %q, want embed-model", es.lastModel)
	}
	if _, isString := es.lastInput.(string); !isString {
		t.Errorf("input went over the wire as %T, want a JSON string", es.lastInput)
	}
}

// 2. A batch goes out as an array and comes back one vector per input, in
// input order.
func TestEmbedBatchKeepsInputOrder(t *testing.T) {
	srv, es := newEmbedServer(t, "nomic-embed-text", map[string][]float32{
		"first":  {1, 0},
		"second": {0, 1},
	})
	e := NewEmbedder(srv.URL)

	res, err := e.EmbedBatch(context.Background(), "embed-model", []string{"first", "second"})
	if err != nil {
		t.Fatalf("EmbedBatch: %v", err)
	}
	if len(res.Vectors) != 2 {
		t.Fatalf("got %d vectors, want 2", len(res.Vectors))
	}
	if want := []float32{1, 0}; !slices.Equal(res.Vectors[0], want) {
		t.Errorf("Vectors[0] = %v, want %v", res.Vectors[0], want)
	}
	if want := []float32{0, 1}; !slices.Equal(res.Vectors[1], want) {
		t.Errorf("Vectors[1] = %v, want %v", res.Vectors[1], want)
	}
	if _, isArray := es.lastInput.([]any); !isArray {
		t.Errorf("input went over the wire as %T, want a JSON array", es.lastInput)
	}
	if es.calls != 1 {
		t.Errorf("server saw %d calls, want 1: a batch is one request", es.calls)
	}
}

// 3. The result names the model and the dimension explicitly, because
// internal/memory/README.md makes both part of the archival index's
// identity. The server's own report of which model embedded wins over the
// requested name.
func TestEmbedReportsModelAndDimension(t *testing.T) {
	srv, _ := newEmbedServer(t, "nomic-embed-text:latest", map[string][]float32{
		"x": {1, 2, 3, 4, 5},
	})

	res, err := NewEmbedder(srv.URL).Embed(context.Background(), "embed-model", "x")
	if err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if res.Model != "nomic-embed-text:latest" {
		t.Errorf("Model = %q, want the server-reported nomic-embed-text:latest, not the requested name", res.Model)
	}
	if res.Dimension != 5 {
		t.Errorf("Dimension = %d, want 5", res.Dimension)
	}
}

// A server that leaves the model field out of its response must not leave
// the result's identity empty: the requested name is the fallback.
func TestEmbedFallsBackToTheRequestedModelName(t *testing.T) {
	srv, es := newEmbedServer(t, "", nil)
	es.rawBody = `{"object":"list","data":[{"index":0,"embedding":[0.5,0.5]}]}`

	res, err := NewEmbedder(srv.URL).Embed(context.Background(), "embed-model", "x")
	if err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if res.Model != "embed-model" {
		t.Errorf("Model = %q, want the requested embed-model as the fallback", res.Model)
	}
	if res.Dimension != 2 {
		t.Errorf("Dimension = %d, want 2", res.Dimension)
	}
}

// 4. Empty input fails loudly before any request goes out. A vector of
// nothing stored in an index would be far quieter and far worse.
func TestEmbedRejectsEmptyInput(t *testing.T) {
	srv, es := newEmbedServer(t, "m", nil)
	e := NewEmbedder(srv.URL)

	if _, err := e.Embed(context.Background(), "embed-model", ""); err == nil {
		t.Error("Embed with an empty string should have failed")
	}
	if _, err := e.EmbedBatch(context.Background(), "embed-model", nil); err == nil {
		t.Error("EmbedBatch with no inputs should have failed")
	}
	if _, err := e.EmbedBatch(context.Background(), "embed-model", []string{"ok", ""}); err == nil {
		t.Error("EmbedBatch with an empty element should have failed")
	}
	if es.calls != 0 {
		t.Errorf("server saw %d calls, want 0: empty input is rejected before any request", es.calls)
	}
}

// 5. A non-200 is a protocol-level failure with the status in the error.
func TestEmbedSurfacesAServerError(t *testing.T) {
	srv, es := newEmbedServer(t, "m", nil)
	es.status = http.StatusInternalServerError

	_, err := NewEmbedder(srv.URL).Embed(context.Background(), "embed-model", "x")
	if err == nil {
		t.Fatal("Embed should have failed on a 500")
	}
	if !strings.Contains(err.Error(), "status 500") {
		t.Errorf("err = %v, want it to name the status", err)
	}
	if es.calls != 1 {
		t.Errorf("server saw %d calls, want exactly 1: a 500 is not retried here", es.calls)
	}
}

// 6. A body that is not valid JSON produces a clear decoding error.
func TestEmbedSurfacesAMalformedBody(t *testing.T) {
	srv, es := newEmbedServer(t, "m", nil)
	es.rawBody = `{"data": [`

	_, err := NewEmbedder(srv.URL).Embed(context.Background(), "embed-model", "x")
	if err == nil {
		t.Fatal("Embed should have failed on a malformed body")
	}
	if !strings.Contains(err.Error(), "decoding response envelope") {
		t.Errorf("err = %v, want a decoding error", err)
	}
}

// A well-formed envelope carrying the wrong number of vectors is just as
// unusable as garbage: the caller asked for one vector per input.
func TestEmbedRejectsACountMismatch(t *testing.T) {
	srv, es := newEmbedServer(t, "m", nil)
	es.rawBody = `{"object":"list","data":[{"index":0,"embedding":[1]}],"model":"m"}`

	_, err := NewEmbedder(srv.URL).EmbedBatch(context.Background(), "embed-model", []string{"a", "b"})
	if err == nil {
		t.Fatal("EmbedBatch should have failed when the response is missing a vector")
	}
	if !strings.Contains(err.Error(), "2 inputs") {
		t.Errorf("err = %v, want it to name the input count", err)
	}
}

// An Embedder left to its own defaults must be bounded in time, for the
// same reason TestDefaultHTTPClientIsBounded gives for the chat path.
func TestEmbedderDefaultClientIsBounded(t *testing.T) {
	if got := (&Embedder{}).httpClient().Timeout; got <= 0 {
		t.Fatalf("default client timeout = %v, want a bounded one", got)
	}
}

// The bound has to reach the request: a server that accepts the
// connection and then never answers must fail the call rather than park
// it, mirroring TestRunSurfacesATimeoutWithoutSpendingRepairAttempts.
func TestEmbedTimesOutAgainstAStalledServer(t *testing.T) {
	prev := defaultHTTPClient
	defaultHTTPClient = &http.Client{Timeout: 100 * time.Millisecond}
	t.Cleanup(func() { defaultHTTPClient = prev })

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
		_, err := NewEmbedder(srv.URL).Embed(context.Background(), "embed-model", "x")
		done <- err
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Embed should have failed against a server that never answers")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Embed is still blocked on a server that never answers")
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Errorf("server saw %d calls, want exactly 1", got)
	}
}

// TestEmbedderSendsTheCredentialAsABearerToken proves the embeddings path
// authenticates too. It is a separate client with a separate field, so a
// test on the chat path says nothing about it.
func TestEmbedderSendsTheCredentialAsABearerToken(t *testing.T) {
	srv, es := newEmbedServer(t, "nomic-embed-text", map[string][]float32{"hello": {0.1, 0.2}})
	e := &Embedder{BaseURL: srv.URL, APIKey: NewCredential(testSecret)}

	if _, err := e.Embed(context.Background(), "nomic-embed-text", "hello"); err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if got, want := es.lastHeader.Get("Authorization"), "Bearer "+testSecret; got != want {
		t.Errorf("Authorization = %q, want %q", got, want)
	}
}

// TestEmbedderSendsNoAuthorizationHeaderWithoutACredential keeps the
// local default on the request it already sent.
func TestEmbedderSendsNoAuthorizationHeaderWithoutACredential(t *testing.T) {
	srv, es := newEmbedServer(t, "nomic-embed-text", map[string][]float32{"hello": {0.1, 0.2}})
	e := &Embedder{BaseURL: srv.URL}

	if _, err := e.Embed(context.Background(), "nomic-embed-text", "hello"); err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if got := es.lastHeader.Values("Authorization"); len(got) != 0 {
		t.Errorf("Authorization = %q, want the header absent", got)
	}
}

// TestEmbedErrorsDoNotCarryTheCredential is the embeddings half of
// TestErrorsDoNotCarryTheCredential: the memory layer's indexer calls
// this on every write, so its errors reach a user often.
func TestEmbedErrorsDoNotCarryTheCredential(t *testing.T) {
	refusing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		fmt.Fprint(w, `{"error":{"message":"invalid api key","type":"auth"}}`)
	}))
	defer refusing.Close()

	gone := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	goneURL := gone.URL
	gone.Close()

	cases := map[string]*Embedder{
		"unauthorized":      {BaseURL: refusing.URL, APIKey: NewCredential(testSecret)},
		"transport failure": {BaseURL: goneURL, APIKey: NewCredential(testSecret)},
		"key in the query":  {BaseURL: goneURL + "/v1?api-key=" + testSecret},
	}
	for name, e := range cases {
		_, err := e.Embed(context.Background(), "embed", "hello")
		if err == nil {
			t.Fatalf("%s: Embed succeeded, want it to fail", name)
		}
		if strings.Contains(err.Error(), testSecret) {
			t.Errorf("%s: error carries the credential: %v", name, err)
		}
	}
}

// The embeddings path reads the larger of the two answers this package
// handles, so its cap is the one most likely to be met by a real batch
// rather than a hostile server. Over it, nothing partial comes back: a
// half-read vector array would decode as a dimension mismatch and be
// reported as a server that disagrees with itself.
func TestEmbedRefusesAnOversizedResponse(t *testing.T) {
	vec := make([]float32, 200)
	for i := range vec {
		vec[i] = float32(i) / 7
	}
	srv, _ := newEmbedServer(t, "embed", map[string][]float32{"hello": vec})
	e := &Embedder{BaseURL: srv.URL, MaxResponseBytes: 256}

	_, err := e.Embed(context.Background(), "embed", "hello")
	if err == nil {
		t.Fatal("Embed succeeded on a response over the limit, want it to fail")
	}
	var limitErr *ResponseLimitError
	if !errors.As(err, &limitErr) {
		t.Fatalf("err = %v (%T), want a *ResponseLimitError", err, err)
	}
	if limitErr.Path != embeddingsPath {
		t.Errorf("ResponseLimitError.Path = %q, want %q", limitErr.Path, embeddingsPath)
	}
	if limitErr.Limit != 256 {
		t.Errorf("ResponseLimitError.Limit = %d, want 256", limitErr.Limit)
	}
}
