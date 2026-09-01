package memory

import (
	"context"
	"errors"
	"strings"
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

// seqGraph writes the same content twice in one thread, each write taking
// its sequence from its own channel. Two identical extractions from one
// document are exactly this shape: same thread, same content, different
// position in the run.
const seqGraph = `
version: v1
name: memory_update_seq
entry: write_a
state:
  group:        string
  tier:         string
  content:      string
  seq_a:        integer
  seq_b:        integer
  memory_write: object
nodes:
  write_a: { kind: tool, tool: update_memory, args: { group: group, tier: tier, content: content, seq: seq_a }, routes: [stored] }
  write_b: { kind: tool, tool: update_memory, args: { group: group, tier: tier, content: content, seq: seq_b } }
edges:
  write_a:
    stored: write_b
`

// agentworker-1q5: two writes of byte-identical content in one thread
// collapse into one record while every write keys on hash(thread, 0,
// content). A document whose chunks repeat a boilerplate clause loses
// every repeat, silently. Given distinct sequences the two writes are two
// records.
func TestUpdateMemoryDistinctSeqKeepsIdenticalContentApart(t *testing.T) {
	ctx := context.Background()
	s := indexlessStore(t, "research")
	tr := embedToolRunner(t, s, nil, "research")

	e, g, cp := memExecutor(t, seqGraph, tr)
	seedThread(t, cp, g, "t1", map[string]any{
		"group": "research", "tier": "record",
		"content": "CONFIDENTIAL - DO NOT DISTRIBUTE",
		"seq_a":   1, "seq_b": 2,
	})
	final, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}
	receipt, _ := final.State.Get(ChannelWrite)
	got, _ := receipt.(map[string]any)
	if got["noop"] != false {
		t.Errorf("second write noop = %v, want false: a different sequence is a different record", got["noop"])
	}

	run, err := s.Fork(ctx, "research", "t1")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	recs, err := s.Records(ctx, run.Branch)
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("records = %d, want 2: identical content at two positions is two records", len(recs))
	}
	if recs[0].Seq == recs[1].Seq {
		t.Errorf("both records carry seq %d, want the two sequences written", recs[0].Seq)
	}
	if recs[0].ID == recs[1].ID {
		t.Errorf("both records share id %s, want distinct ids", recs[0].ID)
	}
}

// The property Seq=0 exists to provide, restated for a real sequence:
// replaying a write with the same thread, sequence and content is
// structurally the same row and no-ops. Without this the sequence would
// have bought record separation at the cost of the crash story.
func TestUpdateMemorySameSeqReplayIsANoOp(t *testing.T) {
	ctx := context.Background()
	s := indexlessStore(t, "research")
	tr := embedToolRunner(t, s, nil, "research")

	e, g, cp := memExecutor(t, seqGraph, tr)
	seedThread(t, cp, g, "t1", map[string]any{
		"group": "research", "tier": "record",
		"content": "CONFIDENTIAL - DO NOT DISTRIBUTE",
		"seq_a":   7, "seq_b": 7,
	})
	final, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}
	receipt, _ := final.State.Get(ChannelWrite)
	got, _ := receipt.(map[string]any)
	if got["noop"] != true {
		t.Errorf("replay noop = %v, want true: the same key is the same row", got["noop"])
	}

	run, err := s.Fork(ctx, "research", "t1")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if got["commit"] != headOf(t, s, run.Branch) {
		t.Errorf("commit = %q, want the run branch head: the branch carries the write", got["commit"])
	}
	recs, err := s.Records(ctx, run.Branch)
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if len(recs) != 1 {
		t.Fatalf("records = %d, want 1: the replay wrote nothing new", len(recs))
	}
	if recs[0].Seq != 7 {
		t.Errorf("seq = %d, want 7: the sequence the caller supplied is the one stored", recs[0].Seq)
	}
	var commits int
	for _, msg := range logMessages(t, s, run.Branch) {
		if len(msg) >= 10 && msg[:10] == "put record" {
			commits++
		}
	}
	if commits != 1 {
		t.Errorf("put record commits = %d, want 1", commits)
	}
}

func TestUpdateMemorySeqArgumentValidation(t *testing.T) {
	s, _ := testStore(t)
	handler := UpdateMemoryTool(s, nil).Handler
	ctx := context.Background()

	bad := []struct {
		name string
		seq  any
	}{
		{"fractional", 1.5},
		{"negative", -1},
		{"negative float", -2.0},
		{"string", "3"},
	}
	for _, tc := range bad {
		args := map[string]any{"group": "g", "tier": "record", "content": "x", "seq": tc.seq}
		if _, err := handler(ctx, args); err == nil || !strings.Contains(err.Error(), "seq") {
			t.Errorf("%s: err = %v, want it to name the seq argument", tc.name, err)
		}
	}

	// Every accepted shape reaches validation intact, so the call gets as
	// far as the missing thread id rather than failing on its sequence.
	for _, seq := range []any{nil, 0, 4, int64(4), float64(4)} {
		args := map[string]any{"group": "g", "tier": "record", "content": "x", "seq": seq}
		if _, err := handler(ctx, args); err == nil || !strings.Contains(err.Error(), "thread") {
			t.Errorf("seq %v (%T): err = %v, want the missing-thread error", seq, seq, err)
		}
	}
}

// A sequence in the key must leave supersession and revive-on-reassert
// alone, because both are reached through the record's id and the id is
// still hash(thread, seq, content). Superseding by id is unaffected, and
// re-asserting the same triple revives the record rather than minting a
// new one.
func TestUpdateMemorySeqKeepsSupersedeAndRevive(t *testing.T) {
	const superGraph = `
version: v1
name: memory_update_super
entry: write
state:
  group:        string
  tier:         string
  content:      string
  seq:          integer
  supersedes:   array
  memory_write: object
nodes:
  write: { kind: tool, tool: update_memory, args: { group: group, tier: tier, content: content, seq: seq, supersedes: supersedes } }
`
	ctx := context.Background()
	s := indexlessStore(t, "research")
	tr := embedToolRunner(t, s, nil, "research")

	write := func(thread, content string, seq int, supersedes []any) map[string]any {
		t.Helper()
		e, g, cp := memExecutor(t, superGraph, tr)
		seedThread(t, cp, g, thread, map[string]any{
			"group": "research", "tier": "record",
			"content": content, "seq": seq, "supersedes": supersedes,
		})
		final, err := e.Run(ctx, thread)
		if err != nil {
			t.Fatalf("Run(%s): %v", thread, err)
		}
		if final.Status != engine.StatusSucceeded {
			t.Fatalf("status = %v, want succeeded", final.Status)
		}
		receipt, _ := final.State.Get(ChannelWrite)
		got, _ := receipt.(map[string]any)
		return got
	}

	old := write("t1", "the parser rejects tabs", 1, nil)
	oldID, _ := old["id"].(string)
	if oldID == "" {
		t.Fatal("first write returned no record id")
	}
	next := write("t1", "the parser rejects tabs and spaces", 2, []any{oldID})
	newID, _ := next["id"].(string)
	if newID == "" || newID == oldID {
		t.Fatalf("supersede write returned id %q, want a new record", newID)
	}

	run, err := s.Fork(ctx, "research", "t1")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	dead, err := s.GetRecord(ctx, run.Branch, oldID)
	if err != nil {
		t.Fatalf("GetRecord: %v", err)
	}
	if dead.SupersededBy != newID {
		t.Fatalf("superseded_by = %q, want %s", dead.SupersededBy, newID)
	}

	// Re-asserting the same thread, sequence and content revives the
	// record under its own id rather than writing a second one.
	revived := write("t1", "the parser rejects tabs", 1, nil)
	if revived["id"] != oldID {
		t.Fatalf("re-assert id = %v, want the original %s", revived["id"], oldID)
	}
	if revived["noop"] != false {
		t.Errorf("re-assert noop = %v, want false: reviving is a real commit", revived["noop"])
	}
	live, err := s.GetRecord(ctx, run.Branch, oldID)
	if err != nil {
		t.Fatalf("GetRecord after re-assert: %v", err)
	}
	if live.SupersededBy != "" {
		t.Errorf("superseded_by = %q after re-assert, want empty", live.SupersededBy)
	}
}
