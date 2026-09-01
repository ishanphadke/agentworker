package subgraphs_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/functions"
	"github.com/ishanphadke/agentworker/internal/memory"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/subgraphs"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// hostDef is a graph doing what an author using builtin:ingest does: name
// the source, hand it a document and a group, take a digest back, and
// carry on.
//
// It also pins the header's channel arithmetic. Six channels are declared
// verbatim because a hardcoded Go write key names them, and that is the
// whole list. ingest_extraction and ingest_summaries are mapped like any
// other, under names this parent chose, which is the difference between a
// declaration tax of six lines and one of eight (agentworker-wpz).
//
// Everything the subgraph does not map is now its own private state under
// the ingest namespace, so a channel absent from both lists here is one
// this host cannot see at all.
const hostDef = `
version: v1
name: ingest-host
entry: ingest

state:
  contract: string
  group: string
  contract_summary: string
  clause_parts: string
  clause_lines: { type: array, reducer: append }

  ingest_text: string
  ingest_chunks: array
  ingest_tier: string
  ingest_cursor: { type: integer, reducer: add }
  ingest_chunk: string
  memory_write: object

nodes:
  ingest:
    kind: subgraph
    source: builtin:ingest
    inputs:
      ingest_document: contract
      ingest_group: group
    outputs:
      ingest_digest: contract_summary
      ingest_extraction: clause_parts
      ingest_summaries: clause_lines
    routes: [ingested]

  finish:
    kind: function
    fn: finish

edges:
  ingest:
    ingested: finish
`

// trapDef is the mistake the header used to warn about, written out. The
// parent declares ingest_chunks verbatim as it must, and maps it as well,
// which is what copying the header's list and then renaming one entry
// produces. It used to run to a clean success having ingested nothing.
// Now the subgraph does not declare the six at all, so the mapping names
// a channel that is not there and the load says so.
const trapDef = `
version: v1
name: ingest-host
entry: ingest

state:
  contract: string
  group: string
  contract_summary: string
  doc_chunks: array

  ingest_text: string
  ingest_chunks: array
  ingest_tier: string
  ingest_cursor: { type: integer, reducer: add }
  ingest_chunk: string
  ingest_extraction: string
  ingest_summaries: { type: array, reducer: append }
  memory_write: object

nodes:
  ingest:
    kind: subgraph
    source: builtin:ingest
    inputs:
      ingest_document: contract
      ingest_group: group
    outputs:
      ingest_digest: contract_summary
      ingest_chunks: doc_chunks
    routes: [ingested]

  finish:
    kind: function
    fn: finish

edges:
  ingest:
    ingested: finish
`

// document is three paragraphs, so chunk_document produces three chunks
// and the loop runs three times. Each paragraph carries a distinct phrase
// the recall assertions look for.
const document = `The vendor may terminate on thirty days notice.

Payment falls due within forty five days of invoice.

Either party may audit the other once per calendar year.`

const (
	group     = "docs"
	embedDim  = 8
	embedName = "stub-embed"
)

// installation is one composed set of backends: the same wiring
// cmd/agentworker builds, assembled here because the CLI ships no
// document extractor and the shipped subgraph needs one mounted.
type installation struct {
	store *memory.Store
	exec  *engine.Executor
	model *modelSink

	// pending is how many records sat on the run's own branch at the
	// moment the run ended, before it was merged or discarded. A test of
	// the failed half needs this: with none there, the group being empty
	// afterwards would prove nothing about the branch.
	pending int
}

// newInstallation composes a store with a vector tier, the tool registry
// ingest dispatches through, and an executor over the host graph.
func newInstallation(t *testing.T, def string, failChunk int) *installation {
	t.Helper()
	ctx := context.Background()

	store, err := memory.Open(ctx, t.TempDir(), memory.Options{})
	if err != nil {
		t.Fatalf("opening the memory store: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	if err := store.CreateGroup(ctx, group); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	// Ingest against a store with no embedding index writes records with
	// no vectors, so the index is established before anything is
	// ingested. See ingest.yaml's header for why that is the operator's
	// job and not something the pipeline can repair afterwards.
	if err := store.EnsureEmbeddingIndex(ctx, memory.EmbeddingIndex{Model: embedName, Dimension: embedDim}); err != nil {
		t.Fatalf("EnsureEmbeddingIndex: %v", err)
	}

	sink := newModelSink(t, failChunk)

	registry := tools.NewRegistry()
	for _, tool := range []tools.Tool{stubExtractor(), memory.UpdateMemoryTool(store, stubEmbedder{})} {
		if err := registry.Register(tool); err != nil {
			t.Fatalf("registering %s: %v", tool.Name, err)
		}
	}
	rules, err := permissions.ParseRuleSet(nil, nil, []string{
		"document_extract",
		"update_memory(" + group + "/*)",
	})
	if err != nil {
		t.Fatalf("ParseRuleSet: %v", err)
	}
	toolRunner, err := tools.NewToolRunner(registry, rules, discardRecorder{})
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}

	// finish is the parent's terminal node. builtin:ingest cannot end a
	// branch: its summarize node declares a route the parent has to wire,
	// the same contract every chainable subgraph in the corpus has.
	lib := functions.Builtins()
	lib["finish"] = functions.Builtin{Call: func(map[string]any) (engine.Writes, string, error) { return nil, "", nil }}

	runners := engine.NewRegistry().
		Register(engine.KindFunction, functions.NewRunner(lib)).
		Register(engine.KindTool, toolRunner).
		Register(engine.KindModel, &models.Runner{BaseURL: sink.server.URL})

	g, err := engine.Load([]byte(def), subgraphs.Resolver{})
	if err != nil {
		t.Fatalf("loading the host graph: %v", err)
	}
	for _, d := range engine.ValidateContracts(g, runners) {
		if d.Severity == engine.Error {
			t.Fatalf("the inlined ingest pipeline does not satisfy its runners: %s", d)
		}
	}

	cp, err := engine.OpenSQLite(filepath.Join(t.TempDir(), "checkpoints.db"))
	if err != nil {
		t.Fatalf("opening the checkpoint store: %v", err)
	}
	t.Cleanup(func() { cp.Close() })

	return &installation{
		store: store,
		exec:  &engine.Executor{Graph: g, Runner: runners, Checkpointer: cp},
		model: sink,
	}
}

// run drives one ingestion and settles its memory the way
// cmd/agentworker's completion does: merge every run branch on success,
// discard every one on failure. That settle step is what makes an
// ingestion atomic, so a test of the failed half has to perform it.
func (in *installation) run(t *testing.T, thread string) (*engine.Checkpoint, error) {
	t.Helper()
	return in.runDoc(t, thread, document)
}

// runDoc is run over a caller-supplied document, for the cases where what
// the chunker is handed is the thing under test.
func (in *installation) runDoc(t *testing.T, thread, doc string) (*engine.Checkpoint, error) {
	t.Helper()
	ctx := context.Background()

	if _, err := in.exec.Start(ctx, thread, engine.Writes{"contract": doc, "group": group}); err != nil {
		t.Fatalf("starting the run: %v", err)
	}
	final, runErr := in.exec.Run(ctx, thread)

	runs, err := in.store.RunsForThread(ctx, thread)
	if err != nil {
		t.Fatalf("listing the thread's memory branches: %v", err)
	}
	succeeded := runErr == nil && final != nil && final.Status == engine.StatusSucceeded
	for _, r := range runs {
		onBranch, err := in.store.Records(ctx, r.Branch)
		if err != nil {
			t.Fatalf("reading %s: %v", r.Branch, err)
		}
		in.pending += len(onBranch)
		if succeeded {
			if err := in.store.Merge(ctx, r); err != nil {
				t.Fatalf("merging %s: %v", r.Branch, err)
			}
			continue
		}
		if err := in.store.Discard(ctx, r); err != nil {
			t.Fatalf("discarding %s: %v", r.Branch, err)
		}
	}
	return final, runErr
}

// The acceptance case: a graph names source: builtin:ingest, hands it a
// document, and the group ends up holding one embedded record per chunk,
// findable by SearchHybrid. The digest comes back on the channel the
// parent mapped, and the document itself never does.
func TestIngestFillsTheGroupWithEmbeddedExtractions(t *testing.T) {
	ctx := context.Background()
	in := newInstallation(t, hostDef, 0)

	final, err := in.run(t, "ingest-ok")
	if err != nil {
		t.Fatalf("the run failed: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("run ended %s, want succeeded", final.Status)
	}

	recs, err := in.store.Records(ctx, group)
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if len(recs) != 3 {
		t.Fatalf("group holds %d records, want one per chunk (3): %v", len(recs), recs)
	}

	// Every record carries a vector, or recall would answer with silence
	// about exactly the ones that do not. SearchVector's own WHERE clause
	// excludes an unembedded record, so a full count here is the check.
	hits, err := in.store.SearchVector(ctx, group, stubEmbedder{}.vector("audit"), 10)
	if err != nil {
		t.Fatalf("SearchVector: %v", err)
	}
	if len(hits) != 3 {
		t.Errorf("vector search sees %d of 3 records: an ingested record with no vector is unfindable and, per agentworker-78h, unenumerable", len(hits))
	}

	// The acceptance criterion names SearchHybrid, which is what a later
	// agent's recall runs.
	for _, want := range []string{"thirty days", "forty five days", "audit"} {
		vec, err := stubEmbedder{}.Embed(ctx, want)
		if err != nil {
			t.Fatal(err)
		}
		found, err := in.store.SearchHybrid(ctx, group, want, vec, 5)
		if err != nil {
			t.Fatalf("SearchHybrid(%q): %v", want, err)
		}
		if !anyContains(found, want) {
			t.Errorf("SearchHybrid(%q) returned %v, want a record carrying that extraction", want, contents(found))
		}
	}

	digest, ok := final.State.Get("contract_summary")
	if !ok || digest == "" {
		t.Errorf("contract_summary holds %v, want the digest the subgraph's output was mapped to", digest)
	}
	if s, _ := digest.(string); strings.Contains(s, "calendar year") {
		t.Errorf("the digest carries the document's own text: %q, and the whole point is that the document does not travel onward", s)
	}
}

// Mapping one of the six host-declared channels is refused at load, which
// is the whole reason they moved out of the subgraph's own state block.
// The "ingest_" prefix reads like an internal name asking to be renamed,
// so this is the mistake most likely to be made, and it used to run to a
// clean success having stored nothing at all: the chunker filled
// ingest_chunks and the loop read doc_chunks, which nothing ever wrote.
// A load error naming the channel is what replaced that silence.
func TestMappingAHostDeclaredChannelIsRefused(t *testing.T) {
	_, err := engine.Load([]byte(trapDef), subgraphs.Resolver{})
	if err != nil {
		for _, want := range []string{"ingest_chunks", "builtin:ingest"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the refusal does not mention %q, so it does not say what to fix: %v", want, err)
			}
		}
		return
	}
	t.Fatal("mapping ingest_chunks loaded, and the run it produces ingests nothing while reporting success")
}

// The half that matters most, and the one a happy-path-only test would
// not notice breaking: ingestion writes ride the run branch, so a run
// that dies partway leaves the group exactly as it found it. By the time
// the second chunk fails the first chunk's record is already committed,
// which is what makes this a real test of the branch rather than of
// nothing having happened yet.
func TestFailedIngestionLeavesTheGroupUntouched(t *testing.T) {
	ctx := context.Background()
	in := newInstallation(t, hostDef, 2)

	if _, err := in.run(t, "ingest-fail"); err == nil {
		t.Fatal("the run succeeded, want a failure: the model server refused the second chunk")
	}

	if in.pending == 0 {
		t.Fatalf("the run branch held no records when the run died, so this proves nothing: the failure has to land after a record was already committed")
	}

	recs, err := in.store.Records(ctx, group)
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if len(recs) != 0 {
		t.Errorf("group holds %d records after a failed ingestion, want none: a partial corpus is worse than no corpus, since nothing can later tell which half arrived\n%v", len(recs), contents(recs))
	}

	hits, err := in.store.SearchVector(ctx, group, stubEmbedder{}.vector("terminate"), 10)
	if err != nil {
		t.Fatalf("SearchVector: %v", err)
	}
	if len(hits) != 0 {
		t.Errorf("vector search over the group returns %v after a failed ingestion, want nothing", contents(recordsOf(hits)))
	}
}

// stubExtractor stands in for the format-specific extractor a real
// installation mounts. It takes the document channel's contents as the
// extracted text, which is all the pipeline needs from it, and it writes
// the channel name ingest.yaml's header fixes.
func stubExtractor() tools.Tool {
	return tools.Tool{
		Name:        "document_extract",
		Description: "Extracts a document's text.",
		Parameters: map[string]any{
			"type":       "object",
			"properties": map[string]any{"document": map[string]any{"type": "string"}},
			"required":   []any{"document"},
		},
		Surface: func(args map[string]any) string { return fmt.Sprint(args["document"]) },
		Handler: func(_ context.Context, args map[string]any) (engine.Writes, error) {
			text, _ := args["document"].(string)
			if strings.TrimSpace(text) == "" {
				return nil, fmt.Errorf("no document to extract")
			}
			return engine.Writes{"ingest_text": text}, nil
		},
	}
}

// stubEmbedder is the composition's embedder. A character histogram is
// enough to make similar text land near each other under L2, which is all
// the recall assertions ask of it, and it needs no server.
type stubEmbedder struct{}

func (e stubEmbedder) Embed(_ context.Context, text string) ([]float32, error) {
	return e.vector(text), nil
}

func (stubEmbedder) vector(text string) []float32 {
	// The leading 1 keeps every vector non-zero, so no two distinct texts
	// collapse onto the same point at the origin.
	vec := make([]float32, embedDim)
	vec[0] = 1
	for _, r := range strings.ToLower(text) {
		if r >= 'a' && r <= 'z' {
			vec[int(r-'a')%embedDim]++
		}
	}
	return vec
}

// modelSink answers the two model nodes ingest runs, and can refuse one
// chunk so a failure lands mid-ingestion.
type modelSink struct {
	server *httptest.Server

	mu        sync.Mutex
	extracted int
	failOn    int
}

// newModelSink serves the extraction and digest calls. failOn is the
// one-based extraction call to answer with a server error, or zero to
// answer them all.
func newModelSink(t *testing.T, failOn int) *modelSink {
	t.Helper()
	sink := &modelSink{failOn: failOn}
	sink.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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

		// Which node is calling is read off the schema it asked to be
		// constrained to, which is the node's own declaration rather than
		// anything this fake invents.
		if _, isDigest := req.ResponseFormat.JSONSchema.Schema.Properties["digest"]; isDigest {
			fmt.Fprint(w, `{"choices":[{"message":{"content":"{\"digest\":\"A vendor agreement covering notice, payment and audit.\"}"}}]}`)
			return
		}

		sink.mu.Lock()
		sink.extracted++
		n := sink.extracted
		fail := sink.failOn > 0 && n == sink.failOn
		sink.mu.Unlock()
		if fail {
			http.Error(w, "the model server is unavailable", http.StatusInternalServerError)
			return
		}

		// The extraction quotes the chunk back, which is what a real
		// extraction does closely enough for recall to be assertable.
		chunk := ""
		for _, m := range req.Messages {
			if _, values, found := strings.Cut(m.Content, "chunk:\n"); found {
				chunk = values
			}
		}
		out, err := json.Marshal(map[string]string{
			"key_parts": "key parts: " + oneLine(chunk),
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
	t.Cleanup(sink.server.Close)
	return sink
}

// discardRecorder satisfies the Recorder a ToolRunner requires without a
// database behind it. What ingest records is asserted through the store,
// not through spans.
type discardRecorder struct{}

func (discardRecorder) Record(_ context.Context, span observability.Span) (observability.Span, error) {
	return span, nil
}

func oneLine(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

func anyContains(recs []memory.Record, want string) bool {
	for _, r := range recs {
		if strings.Contains(r.Content, want) {
			return true
		}
	}
	return false
}

func contents(recs []memory.Record) []string {
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = r.Content
	}
	return out
}

func recordsOf(hits []memory.VectorHit) []memory.Record {
	out := make([]memory.Record, len(hits))
	for i, h := range hits {
		out[i] = h.Record
	}
	return out
}

// A document whose paragraphs are identical extracts to identical content,
// and a record id is a hash of (thread, seq, content). With seq pinned at
// zero those chunks collapse onto one id and a repeating header silently
// costs the corpus every copy but the first (agentworker-1q5).
//
// This is the first place the two halves of that fix meet. ingest.yaml
// passing seq: ingest_cursor and update_memory reading a seq argument were
// built on separate branches, and neither could see the other, so each was
// proven alone and the join was not.
func TestIngestKeepsRepeatedBoilerplateApart(t *testing.T) {
	ctx := context.Background()
	const boilerplate = `CONFIDENTIAL - DO NOT DISTRIBUTE

CONFIDENTIAL - DO NOT DISTRIBUTE

CONFIDENTIAL - DO NOT DISTRIBUTE`

	in := newInstallation(t, hostDef, 0)
	final, err := in.runDoc(t, "ingest-boilerplate", boilerplate)
	if err != nil {
		t.Fatalf("the run failed: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("run ended %s, want succeeded", final.Status)
	}

	recs, err := in.store.Records(ctx, group)
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if len(recs) != 3 {
		t.Fatalf("group holds %d records for 3 identical chunks, want one per chunk: %v", len(recs), contents(recs))
	}
}
