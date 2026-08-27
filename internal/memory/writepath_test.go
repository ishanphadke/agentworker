package memory

import (
	"context"
	"errors"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// indexlessStore is embedStore without the vector tier: a group exists and
// nothing has ever called EnsureEmbeddingIndex. This is the store shape
// agentworker-4kd is about.
func indexlessStore(t *testing.T, group string) *Store {
	t.Helper()
	s, _ := testStore(t)
	if err := s.CreateGroup(context.Background(), group); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	return s
}

// agentworker-4kd: an embedder composed over a store with no embedding
// index must refuse the write before the record is committed. The failure
// itself was never in doubt. What made it a bug is that the record landed
// on the run branch first, so every write left a bare record behind on a
// branch a surviving run would merge.
func TestUpdateMemoryEmbedderWithoutIndexWritesNothing(t *testing.T) {
	ctx := context.Background()
	s := indexlessStore(t, "research")
	embed := &stubEmbedder{other: []float32{1, 0}}
	tr := embedToolRunner(t, s, embed, "research")

	e, g, cp := memExecutor(t, updateRecordGraph, tr)
	seedThread(t, cp, g, "t1", map[string]any{
		"group": "research", "tier": "record", "content": "the parser rejects tabs",
	})
	final, err := e.Run(ctx, "t1")
	if !errors.Is(err, ErrNoEmbeddingIndex) {
		t.Fatalf("error = %v, want ErrNoEmbeddingIndex: the store has no vector tier", err)
	}
	if final == nil || final.Status != engine.StatusFailed {
		t.Fatalf("final = %+v, want a failed checkpoint", final)
	}

	run, err := s.Fork(ctx, "research", "t1")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if recs, err := s.Records(ctx, run.Branch); err != nil || len(recs) != 0 {
		t.Fatalf("run branch records = %v (err %v), want none: the index check must precede the record write", recs, err)
	}
	if msgs := logMessages(t, s, run.Branch); contains(msgs, "put record") {
		t.Errorf("run branch log = %v, want no record commit", msgs)
	}
	if len(embed.calls) != 0 {
		t.Errorf("embedder saw %v, want nothing: the precondition fails before any work", embed.calls)
	}
}
