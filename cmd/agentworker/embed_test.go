package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/ishanphadke/agentworker/internal/memory"
)

// memRecordDef writes one archival record through update_memory. It is
// memUpdateDef without the label, because a record write has none, and
// the record tier is the only tier that embeds.
const memRecordDef = `
version: v1
name: memrecord
entry: remember

state:
  group:        string
  tier:         string
  content:      string
  memory_write: object

nodes:
  remember:
    kind: tool
    tool: update_memory
    args:
      group: group
      tier: tier
      content: content
`

// embedSink is a fake embeddings server standing in for the local
// servers this actually guards against: it answers every request with
// reports as the model it embedded with, whatever model was asked for,
// which is what llama.cpp and LM Studio do when one model is resident.
type embedSink struct {
	reports string
	vector  []float32

	mu       sync.Mutex
	requests []string
}

func newEmbedSink(t *testing.T, reports string, vector []float32) (*httptest.Server, *embedSink) {
	t.Helper()
	sink := &embedSink{reports: reports, vector: vector}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model string `json:"model"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decoding the embeddings request: %v", err)
		}
		sink.mu.Lock()
		sink.requests = append(sink.requests, req.Model)
		sink.mu.Unlock()

		elems := make([]string, len(sink.vector))
		for i, f := range sink.vector {
			elems[i] = fmt.Sprintf("%v", f)
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"model":%q,"data":[{"index":0,"embedding":[%s]}]}`,
			sink.reports, strings.Join(elems, ","))
	}))
	t.Cleanup(srv.Close)
	return srv, sink
}

func (s *embedSink) asked() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.requests...)
}

// seedIndexedMemory creates a store under dir whose group exists and
// whose vector tier is configured as idx, then closes it, because
// embedded Dolt locks the directory and the CLI under test has to take
// that lock itself.
func seedIndexedMemory(t *testing.T, dir, group string, idx memory.EmbeddingIndex) {
	t.Helper()
	ctx := context.Background()
	s, err := memory.Open(ctx, dir, memory.Options{})
	if err != nil {
		t.Fatalf("opening the memory store to seed it: %v", err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			t.Fatalf("closing the seeded store: %v", err)
		}
	}()
	if err := s.CreateGroup(ctx, group); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	if err := s.EnsureEmbeddingIndex(ctx, idx); err != nil {
		t.Fatalf("EnsureEmbeddingIndex: %v", err)
	}
}

// runRecordWrite drives one record write end to end against srvURL as
// the model server, over a store already carrying a vector tier.
func runRecordWrite(t *testing.T, home, memDir, srvURL, content string, args ...string) (int, string, string) {
	t.Helper()
	path := write(t, "memrecord.yaml", memRecordDef)
	full := append([]string{
		"--model-url", srvURL,
		"--memory-dir", memDir,
		"--memory-group", "notes",
		"--thread", "embed-1",
		"--set", "group=notes",
		"--set", "tier=record",
		"--set", "content=" + content,
	}, args...)
	return runCLI(t, home, append(full, path)...)
}

// The identity contract the vector tier is built on: the index names one
// model, and a vector from any other model is not comparable to what is
// already stored. The dimension guard in PutRecordEmbedding cannot see
// this, because two embedding models at the same dimension pass it, and
// the result is one index holding vectors that mean different things.
// Recall over that index answers confidently and wrongly, which is worse
// than the silence the whole design is arranged to avoid.
func TestAgentRunRefusesAnEmbeddingFromAnotherModel(t *testing.T) {
	home := t.TempDir()
	memDir := t.TempDir()
	seedIndexedMemory(t, memDir, "notes", memory.EmbeddingIndex{Model: "my-embed-v1", Dimension: 4})
	srv, sink := newEmbedSink(t, "some-other-model-entirely", []float32{0.1, 0.2, 0.3, 0.4})

	code, stdout, stderr := runRecordWrite(t, home, memDir, srv.URL, "the parser rejects tabs")
	if code == 0 {
		t.Errorf("exit code = 0, want a failure: the server embedded with a model the index is not built on\nstdout:\n%s\nstderr:\n%s", stdout, stderr)
	}
	for _, want := range []string{"my-embed-v1", "some-other-model-entirely"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr does not name %q, so the operator cannot tell what went wrong:\n%s", want, stderr)
		}
	}
	if asked := sink.asked(); len(asked) != 1 || asked[0] != "my-embed-v1" {
		t.Errorf("server was asked for %v, want one request for the index model", asked)
	}

	// The failing run discards its branch, so the group holds neither the
	// record nor the vector, and nothing incomparable reached the index.
	s := openStore(t, memDir)
	ctx := context.Background()
	recs, err := s.Records(ctx, "notes")
	if err != nil {
		t.Fatalf("Records(group): %v", err)
	}
	if len(recs) != 0 {
		t.Errorf("group holds %d records, want none: the write must not land at all", len(recs))
	}
	hits, err := s.SearchVector(ctx, "notes", []float32{0.1, 0.2, 0.3, 0.4}, 10)
	if err != nil {
		t.Fatalf("SearchVector: %v", err)
	}
	if len(hits) != 0 {
		t.Errorf("vector search returns %v, want nothing: a vector from another model must never reach the index", hits)
	}
}

// The other half of the rule, and the reason it is not string equality.
// Ollama-style servers answer a bare name with the same name tagged
// "latest", which is the tag the bare name already meant. Failing there
// would break ordinary local setups, and a check that cries wolf on a
// correct configuration is worse than no check at all.
func TestAgentRunAcceptsTheLatestTagOnTheIndexModel(t *testing.T) {
	home := t.TempDir()
	memDir := t.TempDir()
	seedIndexedMemory(t, memDir, "notes", memory.EmbeddingIndex{Model: "nomic-embed-text", Dimension: 4})
	srv, _ := newEmbedSink(t, "nomic-embed-text:latest", []float32{0.5, 0.5, 0.5, 0.5})

	code, stdout, stderr := runRecordWrite(t, home, memDir, srv.URL, "the deploy needs a canary window")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0: %q and %q are the same model\nstdout:\n%s\nstderr:\n%s",
			code, "nomic-embed-text", "nomic-embed-text:latest", stdout, stderr)
	}

	s := openStore(t, memDir)
	hits, err := s.SearchVector(context.Background(), "notes", []float32{0.5, 0.5, 0.5, 0.5}, 10)
	if err != nil {
		t.Fatalf("SearchVector: %v", err)
	}
	if len(hits) != 1 || hits[0].Content != "the deploy needs a canary window" {
		t.Errorf("vector search returns %v, want the record just written", hits)
	}
}

// The embedder resolves through the machine's alias table like every
// other model name. The memory README names the embedding model as an
// "embed" alias, so an index recording that alias has to reach the model
// the table points it at, and the identity check has to compare against
// the resolved name rather than the alias the store wrote down.
func TestAgentRunEmbedsThroughTheMachineAliases(t *testing.T) {
	home := t.TempDir()
	memDir := t.TempDir()
	writeModels(t, home, "aliases:\n  embed: nomic-embed-text\n")
	seedIndexedMemory(t, memDir, "notes", memory.EmbeddingIndex{Model: "embed", Dimension: 4})
	srv, sink := newEmbedSink(t, "nomic-embed-text", []float32{0.25, 0.25, 0.25, 0.25})

	code, stdout, stderr := runRecordWrite(t, home, memDir, srv.URL, "the canary window is thirty minutes")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0: the alias resolves to the model the server ran\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if asked := sink.asked(); len(asked) != 1 || asked[0] != "nomic-embed-text" {
		t.Errorf("server was asked for %v, want the resolved model: an unresolved alias is a name no server knows", asked)
	}

	s := openStore(t, memDir)
	hits, err := s.SearchVector(context.Background(), "notes", []float32{0.25, 0.25, 0.25, 0.25}, 10)
	if err != nil {
		t.Fatalf("SearchVector: %v", err)
	}
	if len(hits) != 1 {
		t.Errorf("vector search returns %v, want the record just written", hits)
	}
}
