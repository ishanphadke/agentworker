package memory

import (
	"context"
	"reflect"
	"sort"
	"strings"
	"testing"
)

// Invariant: any free-form thread id yields a legal Dolt branch name, so
// Fork and the whole run lifecycle work no matter what the caller uses as
// a thread id. Watched failing on the unfixed slug, which passed dots
// through and produced names Dolt's git-style ref rules reject ("..",
// trailing ".", ".lock").
func TestForkHostileThreadIDs(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	if err := s.CreateGroup(ctx, "g"); err != nil {
		t.Fatal(err)
	}

	threads := []string{
		"v1.:.final",     // consecutive dots once ":" is dropped
		"ends.",          // trailing dot
		"build.lock",     // .lock suffix
		"...",            // dots only
		"a@{b}",          // reflog syntax
		"a//b",           // empty path component
		"has\x01control", // control characters
		"-leading-dash",
		"trailing-slash/",
		"☃ pure symbols ☃",
	}
	for i, thread := range threads {
		run, err := s.Fork(ctx, "g", thread)
		if err != nil {
			t.Fatalf("Fork(%q): %v", thread, err)
		}
		if _, _, err := s.PutRecord(ctx, run, Origin{Thread: thread, Seq: 1}, "fact "+strings.Repeat("x", i+1)); err != nil {
			t.Fatalf("PutRecord on run for %q: %v", thread, err)
		}
		if err := s.Merge(ctx, run); err != nil {
			t.Fatalf("Merge of run for %q: %v", thread, err)
		}
	}
	recs, err := s.Records(ctx, "g")
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != len(threads) {
		t.Fatalf("every hostile thread's write must land, got %d of %d", len(recs), len(threads))
	}
}

// Invariant: validateGroup rejects what Dolt's ref rules reject, so a bad
// group name fails validation with a clear error instead of surfacing a
// raw Dolt error from DOLT_BRANCH. Watched failing on the unfixed
// validator, which admitted these and failed later inside CreateGroup.
func TestGroupValidationMatchesDoltRules(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)

	for _, bad := range []string{"a..b", "a.lock", "a.", "a..", "x.y.lock"} {
		err := s.CreateGroup(ctx, bad)
		if err == nil {
			t.Fatalf("group %q must be rejected", bad)
		}
		if !strings.Contains(err.Error(), "invalid group name") {
			t.Fatalf("group %q must fail validation, not surface a Dolt error: %v", bad, err)
		}
	}
	// Dots that Dolt accepts must keep working.
	if err := s.CreateGroup(ctx, "v1.2-final"); err != nil {
		t.Fatalf("legal dotted group must be accepted: %v", err)
	}
}

// Invariant: Merge is idempotent across its crash window. The commit,
// index rebuild, and branch delete are separate statements, so a crashed
// process replays Merge after the branch is gone, and that replay must
// no-op exactly like Discard does for the same state. Watched failing on
// the unfixed code, where the second Merge returned an untyped "branch
// not found" error.
func TestMergeIdempotentReplay(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "g", "t1")

	if _, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 1}, "a fact"); err != nil {
		t.Fatal(err)
	}
	if err := s.Merge(ctx, run); err != nil {
		t.Fatal(err)
	}
	if err := s.Merge(ctx, run); err != nil {
		t.Fatalf("replayed Merge of an absent run branch must no-op, got %v", err)
	}
	recs, err := s.Records(ctx, "g")
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 {
		t.Fatalf("replayed Merge disturbed the group, got %+v", recs)
	}
}

// Invariant: a Run rebuilt by hand from its group and thread works in
// Merge and Discard, because the branch name is derived deterministically
// when the handle carries none. Watched failing on the unfixed code,
// where Discard silently no-oped against the empty branch name while the
// real branch survived, and Merge failed calling DOLT_MERGE with an
// empty branch name.
func TestRebuiltRunHandles(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)

	forked := testRun(t, s, "g", "t-discard")
	if _, _, err := s.PutRecord(ctx, forked, Origin{Thread: "t-discard", Seq: 1}, "doomed"); err != nil {
		t.Fatal(err)
	}
	if err := s.Discard(ctx, Run{Group: "g", Thread: "t-discard"}); err != nil {
		t.Fatalf("Discard of a rebuilt run: %v", err)
	}
	if hasBranch(t, s, forked.Branch) {
		t.Fatal("Discard through a rebuilt handle must delete the real branch")
	}

	forked2, err := s.Fork(ctx, "g", "t-merge")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutRecord(ctx, forked2, Origin{Thread: "t-merge", Seq: 1}, "kept"); err != nil {
		t.Fatal(err)
	}
	if err := s.Merge(ctx, Run{Group: "g", Thread: "t-merge"}); err != nil {
		t.Fatalf("Merge of a rebuilt run: %v", err)
	}
	if hasBranch(t, s, forked2.Branch) {
		t.Fatal("Merge through a rebuilt handle must delete the real branch")
	}
	recs, err := s.Records(ctx, "g")
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 || recs[0].Content != "kept" {
		t.Fatalf("Merge through a rebuilt handle must land the run's writes, got %+v", recs)
	}
}

// A handle too empty to name a branch is an error, not a silent no-op.
func TestUnderspecifiedRunHandles(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	if err := s.CreateGroup(ctx, "g"); err != nil {
		t.Fatal(err)
	}

	if err := s.Discard(ctx, Run{}); err == nil {
		t.Fatal("Discard of an empty handle must error, not silently no-op")
	}
	if err := s.Discard(ctx, Run{Group: "g"}); err == nil {
		t.Fatal("Discard without a thread or branch must error")
	}
	if err := s.Merge(ctx, Run{}); err == nil {
		t.Fatal("Merge of an empty handle must error")
	}
	if err := s.Merge(ctx, Run{Group: "g"}); err == nil {
		t.Fatal("Merge without a thread or branch must error")
	}
	if err := s.Merge(ctx, Run{Thread: "t"}); err == nil {
		t.Fatal("Merge without a group must error")
	}
}

// Invariant: mergeOnce reports whether the merge fast-forwarded, so Merge
// can skip the fulltext rebuild exactly when the group adopted the run's
// root wholesale. Watched failing on the unfixed code as a compile error,
// since mergeOnce discarded the flag. The search invariant the skip
// relies on stays covered by TestSearchAfterMerge, which exercises
// keyword search after both merge shapes.
func TestMergeOnceReportsFastForward(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	runA := testRun(t, s, "g", "ta")
	runB, err := s.Fork(ctx, "g", "tb")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutRecord(ctx, runA, Origin{Thread: "ta", Seq: 1}, "from a"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutRecord(ctx, runB, Origin{Thread: "tb", Seq: 1}, "from b"); err != nil {
		t.Fatal(err)
	}

	merge := func(branch string) bool {
		t.Helper()
		conn, err := s.db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if err := useBranch(ctx, conn, "g"); err != nil {
			t.Fatal(err)
		}
		ff, conflicts, err := mergeOnce(ctx, conn, branch)
		if err != nil {
			t.Fatal(err)
		}
		if conflicts != 0 {
			t.Fatalf("unexpected conflicts merging %s", branch)
		}
		return ff
	}
	if !merge(runA.Branch) {
		t.Fatal("first merge into an unmoved group must fast-forward")
	}
	if merge(runB.Branch) {
		t.Fatal("merge into a moved group must be a three-way, not a fast-forward")
	}
}

// Invariant: the store can enumerate the run branches write-time created,
// which is the sweep a completion root needs. RunsForThread returns
// exactly the given thread's live runs across groups, and a merged run
// drops out. Watched failing on the unfixed code as a compile error,
// since the API did not exist.
func TestRunsForThread(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	thread := "job 42/step:1"

	r1 := testRun(t, s, "g1", thread)
	r2 := testRun(t, s, "g2", thread)
	other := testRun(t, s, "g1", "some other thread")

	runs, err := s.RunsForThread(ctx, thread)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 2 {
		t.Fatalf("want the thread's two runs, got %+v", runs)
	}
	if runs[0] != r1 || runs[1] != r2 {
		t.Fatalf("reconstructed runs must equal what Fork returned, got %+v and %+v, want %+v and %+v",
			runs[0], runs[1], r1, r2)
	}
	// The reconstructed handles must be live: Merge one, Discard the other.
	if _, _, err := s.PutRecord(ctx, runs[0], Origin{Thread: thread, Seq: 1}, "swept"); err != nil {
		t.Fatal(err)
	}
	if err := s.Merge(ctx, runs[0]); err != nil {
		t.Fatal(err)
	}
	if err := s.Discard(ctx, runs[1]); err != nil {
		t.Fatal(err)
	}
	runs, err = s.RunsForThread(ctx, thread)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 0 {
		t.Fatalf("merged and discarded runs must drop out of the sweep, got %+v", runs)
	}

	// The unrelated thread's run must be untouched by the sweep.
	if !hasBranch(t, s, other.Branch) {
		t.Fatal("another thread's run branch must survive")
	}
	if _, err := s.RunsForThread(ctx, ""); err == nil {
		t.Fatal("empty thread id must be rejected")
	}
}

// Runs lists every live run branch. The raw thread id is only hashed
// into the branch name, so it is not recoverable and Thread stays empty.
func TestRunsListsAll(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	r1 := testRun(t, s, "g1", "ta")
	r2 := testRun(t, s, "g2", "tb")

	runs, err := s.Runs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 2 {
		t.Fatalf("want both runs, got %+v", runs)
	}
	for _, r := range runs {
		if r.Thread != "" {
			t.Fatalf("thread id is not recoverable from a branch name, got %+v", r)
		}
	}
	if runs[0].Group != "g1" || runs[0].Branch != r1.Branch {
		t.Fatalf("wrong first run: %+v", runs[0])
	}
	if runs[1].Group != "g2" || runs[1].Branch != r2.Branch {
		t.Fatalf("wrong second run: %+v", runs[1])
	}
	// A handle from Runs still discards even without a thread, since
	// Branch is set.
	if err := s.Discard(ctx, runs[0]); err != nil {
		t.Fatal(err)
	}
	if hasBranch(t, s, r1.Branch) {
		t.Fatal("run listed by Runs must be discardable")
	}
}

// Nothing in the store ever deletes a branch except the completion that
// merges or discards it, so a run whose completion never ran leaves one
// forever. OrphanRunBranches is what a housekeeping pass asks to find
// them: every run branch no thread the caller still holds could have
// forked. The conservative half matters as much as the other: a thread
// that is still known keeps its branch, whatever state it is in,
// because that branch is the only copy of what the run wrote.
func TestOrphanRunBranches(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)

	live := testRun(t, s, "g1", "still-running")
	parked := testRun(t, s, "g2", "waiting for a person")
	dead := testRun(t, s, "g1", "killed mid-pass")
	alsoDead := testRun(t, s, "g2", "checkpoints swept away")

	orphans, err := s.OrphanRunBranches(ctx, []string{"still-running", "waiting for a person", "a thread that forked nothing"})
	if err != nil {
		t.Fatalf("OrphanRunBranches: %v", err)
	}
	want := []string{dead.Branch, alsoDead.Branch}
	sort.Strings(want)
	sort.Strings(orphans)
	if !reflect.DeepEqual(orphans, want) {
		t.Errorf("orphans = %v, want %v", orphans, want)
	}
	for _, kept := range []string{live.Branch, parked.Branch} {
		for _, got := range orphans {
			if got == kept {
				t.Errorf("%s was reported an orphan, and its thread is still in the store", kept)
			}
		}
	}

	// Discarding one is what the sweep does with it, and the handle
	// needs nothing but the name.
	if err := s.Discard(ctx, Run{Branch: dead.Branch}); err != nil {
		t.Fatalf("Discard: %v", err)
	}
	left, err := s.OrphanRunBranches(ctx, []string{"still-running", "waiting for a person"})
	if err != nil {
		t.Fatalf("OrphanRunBranches after discard: %v", err)
	}
	if len(left) != 1 || left[0] != alsoDead.Branch {
		t.Errorf("orphans after discarding one = %v, want only %s", left, alsoDead.Branch)
	}

	// No threads at all is an empty checkpoint store, where every run
	// branch really is an orphan. A caller that could not read its
	// threads must not reach this, which is why housekeeping skips the
	// sweep when the list failed to load.
	all, err := s.OrphanRunBranches(ctx, nil)
	if err != nil {
		t.Fatalf("OrphanRunBranches(nil): %v", err)
	}
	if len(all) != 3 {
		t.Errorf("orphans with no threads = %v, want all three surviving branches", all)
	}
}
