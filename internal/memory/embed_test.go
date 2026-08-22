package memory

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// stubEmbedder stands in for the model layer at composition time: a
// canned vector per text, so a test can hand SearchVector exactly the
// vector a record was written with.
type stubEmbedder struct {
	vectors map[string][]float32
	other   []float32
	err     error
	calls   []string
}

func (e *stubEmbedder) Embed(ctx context.Context, text string) ([]float32, error) {
	e.calls = append(e.calls, text)
	if e.err != nil {
		return nil, e.err
	}
	if v, ok := e.vectors[text]; ok {
		return v, nil
	}
	return e.other, nil
}

var _ Embedder = (*stubEmbedder)(nil)

// embedToolRunner is memToolRunner with an embedder wired into
// update_memory, the composition its optional argument exists for. embed
// is nil for the keyword-only wiring.
func embedToolRunner(t *testing.T, s *Store, embed Embedder, group string) *tools.ToolRunner {
	t.Helper()
	reg := tools.NewRegistry()
	for _, tool := range []tools.Tool{LoadMemoryTool(s), ReadMemoryTool(&stubSearcher{}), UpdateMemoryTool(s, embed)} {
		if err := reg.Register(tool); err != nil {
			t.Fatalf("Register(%s): %v", tool.Name, err)
		}
	}
	tr, err := tools.NewToolRunner(reg, mustDefaultRules(t, group), &toolSpyRecorder{})
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}
	return tr
}

// embedStore is a store with a group and a two-dimensional vector tier,
// the shape every test here writes into.
func embedStore(t *testing.T, group string) *Store {
	t.Helper()
	ctx := context.Background()
	s, _ := testStore(t)
	if err := s.CreateGroup(ctx, group); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	if err := s.EnsureEmbeddingIndex(ctx, EmbeddingIndex{Model: "test-embed", Dimension: 2}); err != nil {
		t.Fatalf("EnsureEmbeddingIndex: %v", err)
	}
	return s
}

// The acceptance criterion of agentworker-imo: a record written through
// update_memory composed with an embedder is findable by SearchVector
// straight away, on the run branch it was written on and on the group
// once the run merges.
func TestUpdateMemoryEmbedsRecordAtWrite(t *testing.T) {
	ctx := context.Background()
	s := embedStore(t, "research")
	const content = "the parser rejects tabs"
	embed := &stubEmbedder{
		vectors: map[string][]float32{content: {1, 0}},
		other:   []float32{0, 1},
	}
	tr := embedToolRunner(t, s, embed, "research")

	e, g, cp := memExecutor(t, updateRecordGraph, tr)
	seedThread(t, cp, g, "t1", map[string]any{
		"group": "research", "tier": "record", "content": content,
	})
	final, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}
	receipt, _ := final.State.Get(ChannelWrite)
	got, ok := receipt.(map[string]any)
	if !ok {
		t.Fatalf("memory_write = %T, want an object receipt", receipt)
	}
	id, _ := got["id"].(string)
	if id == "" || got["noop"] != false || got["commit"] == "" {
		t.Fatalf("receipt = %v, want a record id and a real commit", got)
	}

	run, err := s.Fork(ctx, "research", "t1")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	hits, err := s.SearchVector(ctx, run.Branch, []float32{1, 0}, 5)
	if err != nil {
		t.Fatalf("SearchVector(run): %v", err)
	}
	if len(hits) != 1 || hits[0].ID != id || hits[0].Content != content {
		t.Fatalf("run branch vector hits = %+v, want the record just written", hits)
	}
	if len(embed.calls) != 1 || embed.calls[0] != content {
		t.Fatalf("embedder saw %v, want exactly the record's content", embed.calls)
	}

	// A block write never embeds: the vector tier indexes records.
	eb, gb, cpb := memExecutor(t, updateBlockGraph, tr)
	seedThread(t, cpb, gb, "t2", map[string]any{
		"group": "research", "tier": "block", "label": "persona", "content": "curious and careful",
	})
	if _, err := eb.Run(ctx, "t2"); err != nil {
		t.Fatalf("block Run: %v", err)
	}
	if len(embed.calls) != 1 {
		t.Errorf("embedder saw %v after a block write, want the record's content only", embed.calls)
	}

	// The vector rides the run branch to the group like every other
	// column, so recall over the group finds it after the merge.
	if err := s.Merge(ctx, run); err != nil {
		t.Fatalf("Merge: %v", err)
	}
	hits, err = s.SearchVector(ctx, "research", []float32{1, 0}, 5)
	if err != nil {
		t.Fatalf("SearchVector(group): %v", err)
	}
	if len(hits) != 1 || hits[0].ID != id {
		t.Fatalf("group vector hits = %+v, want the merged record", hits)
	}
}

// A keyword-only writer stays legal: composed with no embedder the same
// tool writes a record with no vector, and keyword search still answers
// for it even though the store has a vector tier configured.
func TestUpdateMemoryWithoutEmbedderStaysKeywordOnly(t *testing.T) {
	ctx := context.Background()
	s := embedStore(t, "research")
	tr := embedToolRunner(t, s, nil, "research")

	e, g, cp := memExecutor(t, updateRecordGraph, tr)
	seedThread(t, cp, g, "t1", map[string]any{
		"group": "research", "tier": "record", "content": "the parser rejects tabs",
	})
	final, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}

	run, err := s.Fork(ctx, "research", "t1")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	kw, err := s.SearchKeyword(ctx, run.Branch, "parser", 5)
	if err != nil {
		t.Fatalf("SearchKeyword: %v", err)
	}
	if len(kw) != 1 || kw[0].Content != "the parser rejects tabs" {
		t.Fatalf("keyword hits = %+v, want the unembedded record", kw)
	}
	vec, err := s.SearchVector(ctx, run.Branch, []float32{1, 0}, 5)
	if err != nil {
		t.Fatalf("SearchVector: %v", err)
	}
	if len(vec) != 0 {
		t.Errorf("vector hits = %+v, want none: nothing embedded this record", vec)
	}
}

// A misconfigured embedder is loud. The identity contract rejects the
// wrong-dimension vector, update_memory hands that typed error back
// unwrapped, and the failed run is what keeps the bare record off the
// group.
func TestUpdateMemoryEmbedderDimensionMismatchFailsLoudly(t *testing.T) {
	ctx := context.Background()
	s := embedStore(t, "research")
	embed := &stubEmbedder{other: []float32{1, 2, 3}}
	tr := embedToolRunner(t, s, embed, "research")

	e, g, cp := memExecutor(t, updateRecordGraph, tr)
	seedThread(t, cp, g, "t1", map[string]any{
		"group": "research", "tier": "record", "content": "the parser rejects tabs",
	})
	final, err := e.Run(ctx, "t1")
	if err == nil {
		t.Fatal("want the dimension mismatch to fail the run, since the graph has no error route")
	}
	var de *EmbeddingDimensionError
	if !errors.As(err, &de) {
		t.Fatalf("error = %v, want a *EmbeddingDimensionError in the chain", err)
	}
	if de.Got != 3 || de.Index.Dimension != 2 || de.Index.Model != "test-embed" {
		t.Errorf("EmbeddingDimensionError = %+v, want 3 against test-embed/2", de)
	}
	if final == nil || final.Status != engine.StatusFailed {
		t.Fatalf("final = %+v, want a failed checkpoint", final)
	}
	if recs, err := s.Records(ctx, "research"); err != nil || len(recs) != 0 {
		t.Errorf("group records = %v (err %v), want none: the run failed", recs, err)
	}
}

// The vector is computed before the record is written, so an embedder
// that cannot answer at all leaves the branch untouched rather than a
// record the vector tier will never see.
func TestUpdateMemoryEmbedderFailureWritesNothing(t *testing.T) {
	ctx := context.Background()
	s := embedStore(t, "research")
	embed := &stubEmbedder{err: errors.New("embeddings server is down")}
	tr := embedToolRunner(t, s, embed, "research")

	e, g, cp := memExecutor(t, updateRecordGraph, tr)
	seedThread(t, cp, g, "t1", map[string]any{
		"group": "research", "tier": "record", "content": "the parser rejects tabs",
	})
	final, err := e.Run(ctx, "t1")
	if err == nil || !strings.Contains(err.Error(), "embeddings server is down") {
		t.Fatalf("error = %v, want the embedder's own failure to reach the caller", err)
	}
	if final == nil || final.Status != engine.StatusFailed {
		t.Fatalf("final = %+v, want a failed checkpoint", final)
	}

	run, err := s.Fork(ctx, "research", "t1")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if recs, err := s.Records(ctx, run.Branch); err != nil || len(recs) != 0 {
		t.Errorf("run branch records = %v (err %v), want none: the embedding failed first", recs, err)
	}
}
