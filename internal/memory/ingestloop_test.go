package memory

import (
	"context"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/functions"
)

// The loop shape agentworker-1q5 was found in, reduced to the two nodes
// that carry the bug: builtin:ingest's cursor walking a chunk list, and
// one update_memory call per chunk. The model in between is what turned
// three different chunks into three identical extractions, so the chunks
// here are identical to begin with and the model is not needed to
// reproduce it.
//
// The cursor is the sequence this pipeline has to pass. It is the write's
// position in the run and it is ordinary checkpointed state, so a resumed
// run reads the same value at the same chunk and re-derives the same key.
// This is the half of the fix that has to land in
// internal/subgraphs/ingest.yaml, verified here against the real builtin.
func TestUpdateMemoryIngestLoopKeepsRepeatedBoilerplate(t *testing.T) {
	const loopGraph = `
version: v1
name: memory_ingest_loop
entry: next
state:
  group:         string
  tier:          string
  ingest_chunks: array
  ingest_cursor: { type: integer, reducer: add }
  ingest_chunk:  string
  memory_write:  object
nodes:
  next:  { kind: function, fn: next_chunk, args: { chunks: ingest_chunks, cursor: ingest_cursor }, routes: [chunk, done] }
  store: { kind: tool, tool: update_memory, args: { group: group, tier: tier, content: ingest_chunk, seq: ingest_cursor }, routes: [stored] }
  stop:  { kind: function, fn: stop }
edges:
  next:
    chunk: store
    done: stop
  store:
    stored: next
`
	ctx := context.Background()
	s := indexlessStore(t, "research")

	lib := functions.Builtins()
	lib["stop"] = functions.Builtin{Call: func(map[string]any) (engine.Writes, string, error) { return nil, "", nil }}
	runners := engine.NewRegistry().
		Register(engine.KindFunction, functions.NewRunner(lib)).
		Register(engine.KindTool, embedToolRunner(t, s, nil, "research"))

	g, err := engine.Load([]byte(loopGraph), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	for _, d := range engine.ValidateContracts(g, runners) {
		if d.Severity == engine.Error {
			t.Fatalf("the loop does not satisfy its runners: %s", d)
		}
	}
	cp := engine.NewMemoryCheckpointer()
	e := &engine.Executor{Graph: g, Runner: runners, Checkpointer: cp}

	const boilerplate = "CONFIDENTIAL - DO NOT DISTRIBUTE"
	seedThread(t, cp, g, "t1", map[string]any{
		"group": "research", "tier": "record",
		"ingest_chunks": []any{boilerplate, boilerplate, boilerplate},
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
	recs, err := s.Records(ctx, run.Branch)
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if len(recs) != 3 {
		t.Fatalf("records = %d, want 3: one per chunk, however alike the chunks are", len(recs))
	}
	seqs := map[int]bool{}
	for _, rec := range recs {
		if rec.Content != boilerplate {
			t.Errorf("content = %q, want the chunk", rec.Content)
		}
		seqs[rec.Seq] = true
	}
	// The cursor advances in the same super-step that hands out the
	// chunk, so chunk i is written at position i+1.
	if !seqs[1] || !seqs[2] || !seqs[3] {
		t.Errorf("sequences = %v, want the cursor's 1, 2 and 3", seqs)
	}
}

// The sequence goes into a record's identity, so a value that is not a
// position is refused rather than rounded or wrapped into one. The shapes
// accepted are the ones a channel, a walked add reducer and a JSON
// round-trip produce for the same number.
