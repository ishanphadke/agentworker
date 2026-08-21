package memory

import (
	"context"
	"errors"
	"testing"
)

// Invariant: a replayed record write still applies its supersedes list.
// The replay short-circuit must not drop supersede edges. Watched failing
// on the unfixed code: the second PutRecord returned NoOp and the target
// stayed live.
func TestReplayAppliesSupersedes(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "research", "t1")

	oldID, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 1}, "the sky is green")
	if err != nil {
		t.Fatal(err)
	}
	o := Origin{Thread: "t1", Seq: 2}
	id, first, err := s.PutRecord(ctx, run, o, "the sky is blue")
	if err != nil {
		t.Fatal(err)
	}
	if first.NoOp {
		t.Fatal("first write must be real")
	}

	// Same idempotency key, now carrying the supersede the first call
	// lacked. The edge must land in a real commit.
	id2, res, err := s.PutRecord(ctx, run, o, "the sky is blue", oldID)
	if err != nil {
		t.Fatal(err)
	}
	if id2 != id {
		t.Fatalf("replay derived a different id: %s vs %s", id2, id)
	}
	if res.NoOp || res.Commit == "" {
		t.Fatalf("supersede edge must commit, got %+v", res)
	}
	old, err := s.GetRecord(ctx, run.Branch, oldID)
	if err != nil {
		t.Fatal(err)
	}
	if old.SupersededBy != id {
		t.Fatalf("target must be superseded by the replayed record, got %q", old.SupersededBy)
	}

	// Replaying the now-complete write changes nothing and must no-op.
	_, res2, err := s.PutRecord(ctx, run, o, "the sky is blue", oldID)
	if err != nil {
		t.Fatal(err)
	}
	if !res2.NoOp || res2.Commit != "" {
		t.Fatalf("complete replay must no-op, got %+v", res2)
	}
}

// Invariant: re-asserting content whose record has been superseded revives
// the record in a real commit instead of silently no-opping against the
// dead row, so the belief returns to retrieval under its stable id.
// Watched failing on the unfixed code: the re-assertion returned NoOp and
// the record stayed superseded.
func TestReassertRevivesSupersededRecord(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "research", "t1")

	// Seq is pinned to zero, mirroring tool writes, where the id degrades
	// to hash(thread, 0, content) and made the dead row permanent.
	o := Origin{Thread: "t1", Seq: 0}
	id1, _, err := s.PutRecord(ctx, run, o, "the sky is green")
	if err != nil {
		t.Fatal(err)
	}
	id2, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 0}, "the sky is blue", id1)
	if err != nil {
		t.Fatal(err)
	}

	id3, res, err := s.PutRecord(ctx, run, o, "the sky is green")
	if err != nil {
		t.Fatal(err)
	}
	if id3 != id1 {
		t.Fatalf("re-assertion derived a different id: %s vs %s", id3, id1)
	}
	if res.NoOp || res.Commit == "" {
		t.Fatalf("re-assertion must commit, got %+v", res)
	}
	rec, err := s.GetRecord(ctx, run.Branch, id1)
	if err != nil {
		t.Fatal(err)
	}
	if rec.SupersededBy != "" {
		t.Fatalf("revived record must be live, got superseded_by %q", rec.SupersededBy)
	}
	recs, err := s.Records(ctx, run.Branch)
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]bool, len(recs))
	for _, r := range recs {
		got[r.ID] = true
	}
	if !got[id1] || !got[id2] || len(recs) != 2 {
		t.Fatalf("retrieval must include the revived record, got %+v", recs)
	}
	want := "re-assert record " + id1[:12] + " (thread=t1 seq=0)"
	if !contains(logMessages(t, s, run.Branch), want) {
		t.Fatalf("revive commit message must say re-assert, want %q", want)
	}

	// Replaying the re-assertion changes nothing and must no-op.
	_, res2, err := s.PutRecord(ctx, run, o, "the sky is green")
	if err != nil {
		t.Fatal(err)
	}
	if !res2.NoOp || res2.Commit != "" {
		t.Fatalf("replayed re-assertion must no-op, got %+v", res2)
	}
}

// Invariant continued: reviving and superseding in one call behaves
// sensibly. Re-asserting the old belief while superseding its superseder
// flips the edge, one record live and the other dead, in one commit.
func TestReassertWithSupersedes(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "research", "t1")

	o := Origin{Thread: "t1", Seq: 0}
	id1, _, err := s.PutRecord(ctx, run, o, "the sky is green")
	if err != nil {
		t.Fatal(err)
	}
	id2, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 0}, "the sky is blue", id1)
	if err != nil {
		t.Fatal(err)
	}

	id3, res, err := s.PutRecord(ctx, run, o, "the sky is green", id2)
	if err != nil {
		t.Fatal(err)
	}
	if id3 != id1 {
		t.Fatalf("re-assertion derived a different id: %s vs %s", id3, id1)
	}
	if res.NoOp || res.Commit == "" {
		t.Fatalf("re-assertion must commit, got %+v", res)
	}
	revived, err := s.GetRecord(ctx, run.Branch, id1)
	if err != nil {
		t.Fatal(err)
	}
	if revived.SupersededBy != "" {
		t.Fatalf("revived record must be live, got superseded_by %q", revived.SupersededBy)
	}
	dead, err := s.GetRecord(ctx, run.Branch, id2)
	if err != nil {
		t.Fatal(err)
	}
	if dead.SupersededBy != id1 {
		t.Fatalf("superseder must now be superseded by the revived record, got %q", dead.SupersededBy)
	}
	recs, err := s.Records(ctx, run.Branch)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 || recs[0].ID != id1 {
		t.Fatalf("only the revived record may be live, got %+v", recs)
	}
}

// Supersede-target failures carry the package's typed errors: an unknown
// target wraps ErrRecordNotFound and a dead target reports
// *AlreadySupersededError naming its superseder. Watched failing on the
// unfixed code: both were bare fmt.Errorf values.
func TestSupersedeTypedErrors(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "research", "t1")

	_, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 1}, "v2", "no-such-id")
	if !errors.Is(err, ErrRecordNotFound) {
		t.Fatalf("unknown target must wrap ErrRecordNotFound, got %v", err)
	}

	id1, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 2}, "v1")
	if err != nil {
		t.Fatal(err)
	}
	id2, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 3}, "v2", id1)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 4}, "v3", id1)
	var dead *AlreadySupersededError
	if !errors.As(err, &dead) {
		t.Fatalf("dead target must report *AlreadySupersededError, got %v", err)
	}
	if dead.ID != id1 || dead.By != id2 {
		t.Fatalf("wrong error contents: %+v", dead)
	}
}
