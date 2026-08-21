package memory

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func testStore(t *testing.T) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	s, err := Open(context.Background(), dir, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s, dir
}

func testRun(t *testing.T, s *Store, group, thread string) Run {
	t.Helper()
	ctx := context.Background()
	if err := s.CreateGroup(ctx, group); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	run, err := s.Fork(ctx, group, thread)
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	return run
}

// logMessages reads the commit messages on ref, newest first.
func logMessages(t *testing.T, s *Store, ref string) []string {
	t.Helper()
	ctx := context.Background()
	conn, err := s.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := useBranch(ctx, conn, ref); err != nil {
		t.Fatal(err)
	}
	msgs, err := queryStrings(ctx, conn, "SELECT message FROM dolt_log")
	if err != nil {
		t.Fatal(err)
	}
	return msgs
}

func hasBranch(t *testing.T, s *Store, name string) bool {
	t.Helper()
	ctx := context.Background()
	conn, err := s.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := useDB(ctx, conn); err != nil {
		t.Fatal(err)
	}
	ok, err := branchExists(ctx, conn, name)
	if err != nil {
		t.Fatal(err)
	}
	return ok
}

func contains(msgs []string, want string) bool {
	for _, m := range msgs {
		if m == want {
			return true
		}
	}
	return false
}

// Invariant: a block write over the limit fails with a typed error
// reporting attempted size against the limit, and the block is never
// silently truncated. Watched failing against a sabotaged implementation
// that truncated to the limit and reported success.
func TestBlockLimitTypedError(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "research", "t1")

	over := strings.Repeat("x", DefaultBlockLimit+1)
	_, err := s.PutBlock(ctx, run, Origin{Thread: "t1", Seq: 1}, "persona", over)
	var lim *BlockLimitError
	if !errors.As(err, &lim) {
		t.Fatalf("want *BlockLimitError, got %v", err)
	}
	if lim.Label != "persona" || lim.Size != DefaultBlockLimit+1 || lim.Limit != DefaultBlockLimit {
		t.Fatalf("wrong error contents: %+v", lim)
	}

	// Nothing may have landed, whole or truncated.
	blocks, err := s.Blocks(ctx, run.Branch)
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 0 {
		t.Fatalf("failed write left content behind: %+v", blocks)
	}
}

// Invariant continued: per-label limit overrides apply the same way.
func TestBlockLimitOverride(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, err := Open(ctx, dir, Options{BlockLimits: map[string]int{"task": 10}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	run := testRun(t, s, "g", "t1")

	if _, err := s.PutBlock(ctx, run, Origin{Thread: "t1", Seq: 1}, "task", "fits here!"); err != nil {
		t.Fatalf("write at the limit: %v", err)
	}
	_, err = s.PutBlock(ctx, run, Origin{Thread: "t1", Seq: 2}, "task", "does not fit")
	var lim *BlockLimitError
	if !errors.As(err, &lim) {
		t.Fatalf("want *BlockLimitError, got %v", err)
	}
	if lim.Limit != 10 || lim.Size != 12 {
		t.Fatalf("wrong error contents: %+v", lim)
	}
	blocks, err := s.Blocks(ctx, run.Branch)
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 1 || blocks[0].Content != "fits here!" {
		t.Fatalf("failed write disturbed the block: %+v", blocks)
	}
}

// Invariant: every write is one Dolt commit on the run branch whose
// message carries the thread id and span seq. Watched failing against a
// sabotaged implementation that committed a bare "write" message.
func TestWriteCommitMessageCarriesOrigin(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "research", "thread-9")

	before := len(logMessages(t, s, run.Branch))
	res, err := s.PutBlock(ctx, run, Origin{Thread: "thread-9", Seq: 4}, "persona", "curious")
	if err != nil {
		t.Fatal(err)
	}
	if res.NoOp || res.Commit == "" {
		t.Fatalf("expected a real commit, got %+v", res)
	}
	id, res2, err := s.PutRecord(ctx, run, Origin{Thread: "thread-9", Seq: 5}, "the sky is blue")
	if err != nil {
		t.Fatal(err)
	}
	if res2.NoOp || res2.Commit == "" {
		t.Fatalf("expected a real commit, got %+v", res2)
	}

	msgs := logMessages(t, s, run.Branch)
	if len(msgs) != before+2 {
		t.Fatalf("want exactly one commit per write, log grew %d to %d", before, len(msgs))
	}
	if !contains(msgs, "put block persona (thread=thread-9 seq=4)") {
		t.Fatalf("block commit message missing origin: %q", msgs)
	}
	wantRec := "put record " + id[:12] + " (thread=thread-9 seq=5)"
	if !contains(msgs, wantRec) {
		t.Fatalf("record commit message missing origin, want %q in %q", wantRec, msgs)
	}
}

// Invariant: retrieval excludes superseded records, the superseded record
// still exists carrying a structural edge to its replacement, and nothing
// is ever deleted. Watched failing against a sabotaged implementation
// that skipped the filter and deleted the superseded row.
func TestSupersession(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "research", "t1")

	id1, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 1}, "the sky is green")
	if err != nil {
		t.Fatal(err)
	}
	id2, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 2}, "the sky is blue", id1)
	if err != nil {
		t.Fatal(err)
	}

	recs, err := s.Records(ctx, run.Branch)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 || recs[0].ID != id2 {
		t.Fatalf("retrieval must return only the live record, got %+v", recs)
	}

	old, err := s.GetRecord(ctx, run.Branch, id1)
	if err != nil {
		t.Fatalf("superseded record must still exist: %v", err)
	}
	if old.SupersededBy != id2 {
		t.Fatalf("superseded record must point at its replacement, got %q", old.SupersededBy)
	}
	if old.Content != "the sky is green" {
		t.Fatalf("superseded record content changed: %q", old.Content)
	}
}

// Supersede targets must exist and be live.
func TestSupersedeValidation(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "research", "t1")

	id1, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 1}, "v1")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 2}, "v2", "no-such-id"); err == nil {
		t.Fatal("superseding an unknown record must fail")
	}
	id2, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 3}, "v2", id1)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 4}, "v3", id1); err == nil {
		t.Fatal("superseding an already superseded record must fail")
	}
	if _, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 5}, "v3", id2, id2); err == nil {
		t.Fatal("duplicate supersede targets must fail")
	}
}

// Invariant: writes carry an idempotency key and replaying an identical
// write is a no-op, not a duplicate commit. Watched failing against a
// sabotaged implementation that committed every call with --allow-empty.
func TestIdempotentReplay(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "research", "t1")

	o := Origin{Thread: "t1", Seq: 7}
	id, first, err := s.PutRecord(ctx, run, o, "a durable fact")
	if err != nil {
		t.Fatal(err)
	}
	if first.NoOp {
		t.Fatal("first write must be real")
	}
	if _, err := s.PutBlock(ctx, run, Origin{Thread: "t1", Seq: 8}, "persona", "curious"); err != nil {
		t.Fatal(err)
	}
	before := len(logMessages(t, s, run.Branch))

	id2, replay, err := s.PutRecord(ctx, run, o, "a durable fact")
	if err != nil {
		t.Fatal(err)
	}
	if id2 != id {
		t.Fatalf("replay derived a different id: %s vs %s", id2, id)
	}
	if !replay.NoOp || replay.Commit != "" {
		t.Fatalf("record replay must no-op, got %+v", replay)
	}
	blockReplay, err := s.PutBlock(ctx, run, Origin{Thread: "t1", Seq: 8}, "persona", "curious")
	if err != nil {
		t.Fatal(err)
	}
	if !blockReplay.NoOp {
		t.Fatalf("block replay must no-op, got %+v", blockReplay)
	}

	after := len(logMessages(t, s, run.Branch))
	if after != before {
		t.Fatalf("replays must not add commits: %d grew to %d", before, after)
	}
	recs, err := s.Records(ctx, run.Branch)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 {
		t.Fatalf("replay duplicated the record: %+v", recs)
	}
}

// Invariant: merge carries the run's individual commits into the group's
// history rather than collapsing them. Watched failing against a
// sabotaged implementation that squash-merged.
func TestMergePreservesRunCommits(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "research", "t1")

	if _, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 1}, "first"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 2}, "second"); err != nil {
		t.Fatal(err)
	}
	if err := s.Merge(ctx, run); err != nil {
		t.Fatal(err)
	}

	msgs := logMessages(t, s, "research")
	var putCommits int
	for _, m := range msgs {
		if strings.HasPrefix(m, "put record ") {
			putCommits++
		}
	}
	if putCommits != 2 {
		t.Fatalf("group history must keep both run commits, got %d in %q", putCommits, msgs)
	}
	if hasBranch(t, s, run.Branch) {
		t.Fatal("merged run branch must be deleted")
	}
	recs, err := s.Records(ctx, "research")
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 {
		t.Fatalf("group must hold both records, got %+v", recs)
	}
}

// Two runs writing distinct keys merge cleanly, the second as a real
// three-way merge.
func TestConcurrentRunsCleanMerge(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	runA := testRun(t, s, "g", "ta")
	runB, err := s.Fork(ctx, "g", "tb")
	if err != nil {
		t.Fatal(err)
	}

	if _, _, err := s.PutRecord(ctx, runA, Origin{Thread: "ta", Seq: 1}, "fact from a"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutRecord(ctx, runB, Origin{Thread: "tb", Seq: 1}, "fact from b"); err != nil {
		t.Fatal(err)
	}
	if err := s.Merge(ctx, runA); err != nil {
		t.Fatal(err)
	}
	if err := s.Merge(ctx, runB); err != nil {
		t.Fatal(err)
	}
	recs, err := s.Records(ctx, "g")
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 {
		t.Fatalf("both runs' records must land, got %+v", recs)
	}
}

// Invariant: a merge conflict surfaces as a typed error carrying the
// conflicting keys, with the group untouched and the run branch kept.
// Watched failing against a sabotaged implementation that returned a
// plain formatted error.
func TestMergeConflictTypedError(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	runA := testRun(t, s, "g", "ta")
	runB, err := s.Fork(ctx, "g", "tb")
	if err != nil {
		t.Fatal(err)
	}

	if _, err := s.PutBlock(ctx, runA, Origin{Thread: "ta", Seq: 1}, "persona", "terse"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutBlock(ctx, runB, Origin{Thread: "tb", Seq: 1}, "persona", "verbose"); err != nil {
		t.Fatal(err)
	}
	if err := s.Merge(ctx, runA); err != nil {
		t.Fatal(err)
	}

	err = s.Merge(ctx, runB)
	var mc *MergeConflictError
	if !errors.As(err, &mc) {
		t.Fatalf("want *MergeConflictError, got %v", err)
	}
	if len(mc.Keys) != 1 || mc.Keys[0] != (ConflictKey{Table: "blocks", Key: "persona"}) {
		t.Fatalf("wrong conflict keys: %+v", mc.Keys)
	}
	if mc.Group != "g" || mc.Branch != runB.Branch {
		t.Fatalf("wrong conflict identity: %+v", mc)
	}

	// The group must be unwounded and the run branch still there to retry
	// or discard.
	blocks, err := s.Blocks(ctx, "g")
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 1 || blocks[0].Content != "terse" {
		t.Fatalf("conflicted merge disturbed the group: %+v", blocks)
	}
	if !hasBranch(t, s, runB.Branch) {
		t.Fatal("conflicted run branch must survive for retry or discard")
	}
	if err := s.Discard(ctx, runB); err != nil {
		t.Fatal(err)
	}
}

// Concurrent supersessions of the same record conflict on the records
// table and carry the record id as the key.
func TestConcurrentSupersedeConflict(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	seed := testRun(t, s, "g", "seed")
	id, _, err := s.PutRecord(ctx, seed, Origin{Thread: "seed", Seq: 1}, "draft fact")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Merge(ctx, seed); err != nil {
		t.Fatal(err)
	}

	runA, err := s.Fork(ctx, "g", "ta")
	if err != nil {
		t.Fatal(err)
	}
	runB, err := s.Fork(ctx, "g", "tb")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutRecord(ctx, runA, Origin{Thread: "ta", Seq: 1}, "refined by a", id); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutRecord(ctx, runB, Origin{Thread: "tb", Seq: 1}, "refined by b", id); err != nil {
		t.Fatal(err)
	}
	if err := s.Merge(ctx, runA); err != nil {
		t.Fatal(err)
	}
	err = s.Merge(ctx, runB)
	var mc *MergeConflictError
	if !errors.As(err, &mc) {
		t.Fatalf("want *MergeConflictError, got %v", err)
	}
	found := false
	for _, k := range mc.Keys {
		if k.Table == "records" && k.Key == id {
			found = true
		}
	}
	if !found {
		t.Fatalf("conflict keys must name the contested record, got %+v", mc.Keys)
	}
}

// Invariant: discard deletes the run branch and its beliefs vanish
// without touching the group. Watched failing against a sabotaged
// implementation that made Discard a no-op.
func TestDiscard(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "g", "t1")

	if _, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 1}, "doomed belief"); err != nil {
		t.Fatal(err)
	}
	if err := s.Discard(ctx, run); err != nil {
		t.Fatal(err)
	}
	if hasBranch(t, s, run.Branch) {
		t.Fatal("discarded run branch must be gone")
	}
	recs, err := s.Records(ctx, "g")
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 0 {
		t.Fatalf("discarded beliefs leaked into the group: %+v", recs)
	}
	// Idempotent: discarding again is a no-op.
	if err := s.Discard(ctx, run); err != nil {
		t.Fatal(err)
	}
}

// Invariant: forking the same thread again reuses the existing run branch
// with its commits intact, which is what lets a rerun replay against its
// own earlier writes. Watched failing against a sabotaged implementation
// that recreated the branch from the group head.
func TestForkReuse(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "g", "t1")

	if _, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 1}, "kept across refork"); err != nil {
		t.Fatal(err)
	}
	again, err := s.Fork(ctx, "g", "t1")
	if err != nil {
		t.Fatal(err)
	}
	if again != run {
		t.Fatalf("refork must return the same run, got %+v vs %+v", again, run)
	}
	recs, err := s.Records(ctx, again.Branch)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 {
		t.Fatalf("refork lost the run's writes: %+v", recs)
	}
}

// Merging a run that wrote nothing is a no-op that still cleans up the
// branch.
func TestEmptyRunMerge(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "g", "t1")
	if err := s.Merge(ctx, run); err != nil {
		t.Fatal(err)
	}
	if hasBranch(t, s, run.Branch) {
		t.Fatal("empty run branch must be deleted after merge")
	}
}

// Invariant: opening under lock contention retries with backoff instead
// of failing on first contact. The first handle closes shortly after the
// second open starts, and the second open must outlast that window.
// Watched failing against a sabotaged implementation with no backoff
// configured. One handle exists at a time here: the second open only
// succeeds once the first has released the lock.
func TestOpenWaitsForLock(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s1, err := Open(ctx, dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(700 * time.Millisecond)
		s1.Close()
	}()

	openCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	s2, err := Open(openCtx, dir, Options{})
	if err != nil {
		t.Fatalf("open must wait out the lock, got %v", err)
	}
	defer s2.Close()
	if err := s2.CreateGroup(ctx, "g"); err != nil {
		t.Fatal(err)
	}
}

// State written and merged before a clean close is all there after a
// reopen.
func TestReopenSeesCommitted(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, err := Open(ctx, dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	run := testRun(t, s, "g", "t1")
	if _, err := s.PutBlock(ctx, run, Origin{Thread: "t1", Seq: 1}, "persona", "curious"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 2}, "a fact"); err != nil {
		t.Fatal(err)
	}
	if err := s.Merge(ctx, run); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s2, err := Open(ctx, dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	blocks, err := s2.Blocks(ctx, "g")
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 1 || blocks[0].Content != "curious" {
		t.Fatalf("blocks lost across reopen: %+v", blocks)
	}
	recs, err := s2.Records(ctx, "g")
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 || recs[0].Content != "a fact" {
		t.Fatalf("records lost across reopen: %+v", recs)
	}
	if recs[0].Thread != "t1" || recs[0].Seq != 2 || recs[0].CreatedAt.IsZero() {
		t.Fatalf("record provenance lost across reopen: %+v", recs[0])
	}
}

// Free-form thread ids map onto valid, distinct, deterministic branches.
func TestRunBranchNaming(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	if err := s.CreateGroup(ctx, "g"); err != nil {
		t.Fatal(err)
	}

	weird := "thread with spaces/and:symbols!"
	r1, err := s.Fork(ctx, "g", weird)
	if err != nil {
		t.Fatalf("free-form thread id must fork: %v", err)
	}
	r2, err := s.Fork(ctx, "g", "thread with spaces/and other:symbols!")
	if err != nil {
		t.Fatal(err)
	}
	if r1.Branch == r2.Branch {
		t.Fatalf("distinct threads collided on branch %s", r1.Branch)
	}
	if r1.Branch != runBranchName("g", weird) {
		t.Fatal("branch naming must be deterministic")
	}
	if _, _, err := s.PutRecord(ctx, r1, Origin{Thread: weird, Seq: 1}, "works"); err != nil {
		t.Fatal(err)
	}
	if err := s.Merge(ctx, r1); err != nil {
		t.Fatal(err)
	}
}

// Group and label validation rejects what the branch and surface grammar
// cannot carry.
func TestNameValidation(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)

	for _, bad := range []string{"", "main", "runs", "a/b", "a`b", "-lead", ".lead"} {
		if err := s.CreateGroup(ctx, bad); err == nil {
			t.Fatalf("group %q must be rejected", bad)
		}
	}
	run := testRun(t, s, "ok", "t1")
	for _, bad := range []string{"", "a/b", "a`b", "-x"} {
		if _, err := s.PutBlock(ctx, run, Origin{Thread: "t1", Seq: 1}, bad, "c"); err == nil {
			t.Fatalf("label %q must be rejected", bad)
		}
	}
}
