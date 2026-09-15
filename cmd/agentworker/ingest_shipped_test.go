package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/memory"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/subgraphs"
)

// shippedIngestDef is a graph doing what an author using builtin:ingest
// does: name the source, hand it a document and a group, take a digest
// back. Everything between ingest_text and memory_write is the
// declaration tax inlining imposes, which ingest.yaml's header explains.
//
// The terminal node is assemble_brief over the subgraph's summaries,
// picked from the shipped library because this test may not extend it:
// the point is a registry with nothing added to it.
const shippedIngestDef = `
version: v1
name: ingest-host
entry: ingest

state:
  document: string
  group:    string
  digest:   string
  brief:    string

  ingest_text:       string
  ingest_chunks:     array
  ingest_tier:       string
  ingest_cursor:     { type: integer, reducer: add }
  ingest_chunk:      string
  ingest_extraction: string
  ingest_summaries:  { type: array, reducer: append }
  memory_write:      object

nodes:
  ingest:
    kind: subgraph
    source: builtin:ingest
    inputs:
      ingest_document: document
      ingest_group: group
    outputs:
      ingest_digest: digest
    routes: [ingested]

  finish:
    kind: function
    fn: assemble_brief
    args:
      parts: ingest_summaries

edges:
  ingest:
    ingested: finish
`

// shippedIngestDocument is three paragraphs, so chunk_document yields three
// chunks and the loop runs three times. Each carries a distinct phrase
// the recall assertions look for.
const shippedIngestDocument = `The vendor may terminate on thirty days notice.

Payment falls due within forty five days of invoice.

Either party may audit the other once per calendar year.`

// TestBuiltinIngestRunsOnTheShippedRegistry is agentworker-wn6's
// acceptance criterion against the registry the CLI actually builds.
// Every backend here comes from registryOver, which is the function
// "agent run" calls, so nothing in this test mounts a tool of its own.
// Before agentworker-pm1 the run died at the first node with
//
//	tools: no tool registered as "document_extract"
//
// and that criterion was reachable only from a hand-built registry
// inside internal/subgraphs.
//
// The document is a real file on disk, because the shipped extractor
// takes a path rather than the text itself. Nothing embeds at write
// time: registryOver's embed argument is nil whenever the store has no
// embedding index, which is what newRegistry passes, and what this test
// proves is that the pipeline reaches the group at all.
func TestBuiltinIngestRunsOnTheShippedRegistry(t *testing.T) {
	ctx := context.Background()
	const (
		group    = "docs"
		threadID = "ingest-shipped-1"
		docName  = "vendor-agreement.md"
	)

	// document_extract resolves a relative path against the one directory
	// it may read and refuses anything outside it. "agent run" passes the
	// directory holding the definition, so this test passes the directory
	// holding the document and never changes the working directory: where
	// the process happens to be is not what the grant is made of.
	docs := t.TempDir()
	if err := os.WriteFile(filepath.Join(docs, docName), []byte(shippedIngestDocument), 0o600); err != nil {
		t.Fatalf("writing the document: %v", err)
	}

	store, err := memory.Open(ctx, t.TempDir(), memory.Options{})
	if err != nil {
		t.Fatalf("opening the memory store: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	if err := store.CreateGroup(ctx, group); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}

	// Both rules are scoped, so each verdict depends on the surface its
	// tool built. A bare "document_extract" would allow the call however
	// the path had been resolved, which is the shape this tool exists not
	// to have.
	rules, err := permissions.ParseRuleSet(nil, nil, []string{
		"document_extract(" + docName + ")",
		"update_memory(" + group + "/*)",
	})
	if err != nil {
		t.Fatalf("ParseRuleSet: %v", err)
	}

	spans, err := observability.OpenSQLiteRecorder(filepath.Join(t.TempDir(), "spans.db"))
	if err != nil {
		t.Fatalf("OpenSQLiteRecorder: %v", err)
	}
	t.Cleanup(func() { spans.Close() })
	rec := &spanLog{inner: spans}

	sink := newIngestModelSink(t)
	runners, err := registryOver(rules, rec, &models.Runner{BaseURL: sink.URL}, store, nil, docs, "", nil)
	if err != nil {
		t.Fatalf("registryOver: %v", err)
	}

	g, err := engine.Load([]byte(shippedIngestDef), subgraphs.Resolver{})
	if err != nil {
		t.Fatalf("loading the host graph: %v", err)
	}
	for _, d := range engine.ValidateContracts(g, runners) {
		if d.Severity == engine.Error {
			t.Fatalf("the inlined ingest pipeline does not satisfy the shipped runners: %s", d)
		}
	}

	cp, err := engine.OpenSQLite(filepath.Join(t.TempDir(), "checkpoints.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	t.Cleanup(func() { cp.Close() })

	exec := &engine.Executor{Graph: g, Runner: runners, Checkpointer: cp}
	if _, err := exec.Start(ctx, threadID, engine.Writes{"document": docName, "group": group}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	final, err := exec.Run(ctx, threadID)
	if err != nil {
		t.Fatalf("the run failed: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("run ended %s at node %q, want succeeded", final.Status, final.Node)
	}

	// Ingestion writes ride the run branch, so the group holds nothing
	// until completion settles it. mergeRunMemory is the CLI's own settle
	// step, called here for the same reason the rest of this test calls
	// registryOver.
	if code := mergeRunMemory(ctx, store, threadID, io.Discard); code != 0 {
		t.Fatalf("merging the run's memory exited %d, want 0", code)
	}

	recs, err := store.Records(ctx, group)
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if len(recs) != 3 {
		t.Fatalf("group holds %d records, want one per chunk (3): %v", len(recs), recs)
	}
	for _, want := range []string{"thirty days", "forty five days", "audit"} {
		found, err := store.SearchKeyword(ctx, group, want, 5)
		if err != nil {
			t.Fatalf("SearchKeyword(%q): %v", want, err)
		}
		if !ingestAnyContains(found, want) {
			t.Errorf("recall for %q returned %d records, want one carrying that extraction", want, len(found))
		}
	}

	if digest, _ := final.State.Get("digest"); digest == "" {
		t.Error("digest is empty, want the subgraph's only output")
	}

	// The extractor's span is the security assertion: what the operator
	// approved has to name the file that was read, not the tool.
	var extractSpans int
	for _, span := range rec.all() {
		if span.Tool != "document_extract" {
			continue
		}
		extractSpans++
		if span.Surface != docName {
			t.Errorf("document_extract span surface = %q, want %q: a surface that does not name the file is a bare allow in disguise", span.Surface, docName)
		}
	}
	if extractSpans != 1 {
		t.Errorf("recorded %d document_extract spans, want exactly 1", extractSpans)
	}
}

// newIngestModelSink answers the two model nodes ingest runs. Which node
// is calling is read off the schema it asked to be constrained to, which
// is the node's own declaration rather than anything this fake invents.
func newIngestModelSink(t *testing.T) *httptest.Server {
	t.Helper()
	var (
		mu     sync.Mutex
		chunks int
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
			ResponseFormat struct {
				JSONSchema struct {
					Schema struct {
						Properties map[string]json.RawMessage `json:"properties"`
					} `json:"schema"`
				} `json:"json_schema"`
			} `json:"response_format"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decoding the chat request: %v", err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if _, isDigest := req.ResponseFormat.JSONSchema.Schema.Properties["digest"]; isDigest {
			fmt.Fprint(w, `{"choices":[{"message":{"content":"{\"digest\":\"A vendor agreement covering notice, payment and audit.\"}"}}]}`)
			return
		}

		mu.Lock()
		chunks++
		n := chunks
		mu.Unlock()

		// The extraction quotes the chunk back, which is close enough to
		// what a real one does for recall to be assertable.
		chunk := ""
		for _, m := range req.Messages {
			if _, rest, found := strings.Cut(m.Content, "chunk:\n"); found {
				chunk = rest
			}
		}
		out, err := json.Marshal(map[string]string{
			"key_parts": "key parts: " + strings.Join(strings.Fields(chunk), " "),
			"summary":   fmt.Sprintf("passage %d", n),
		})
		if err != nil {
			t.Errorf("encoding the extraction: %v", err)
			return
		}
		body, err := json.Marshal(map[string]any{
			"choices": []any{map[string]any{"message": map[string]any{"content": string(out)}}},
		})
		if err != nil {
			t.Errorf("encoding the response: %v", err)
			return
		}
		w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func ingestAnyContains(hits []memory.KeywordHit, want string) bool {
	for _, r := range hits {
		if strings.Contains(r.Content, want) {
			return true
		}
	}
	return false
}
