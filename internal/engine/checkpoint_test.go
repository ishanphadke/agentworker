package engine

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
)

func newCheckpoint(thread, node string, depth int) *Checkpoint {
	channels := testChannels()
	s := NewState(channels)
	_ = s.Merge(channels, map[string]Writes{node: {"draft": node}})
	return &Checkpoint{
		ThreadID: thread,
		Node:     node,
		Depth:    depth,
		Status:   StatusRunning,
		State:    s,
		Next:     []string{"next_" + node},
		Attempts: map[string]int{node: 1},
	}
}

func TestRunStatusString(t *testing.T) {
	tests := []struct {
		s    RunStatus
		want string
	}{
		{StatusRunning, "running"},
		{StatusAwaitingApproval, "awaiting_approval"},
		{StatusSucceeded, "succeeded"},
		{StatusFailed, "failed"},
		{StatusCancelled, "cancelled"},
		{StatusBudgetExhausted, "budget_exhausted"},
		{StatusApprovalAbandoned, "approval_abandoned"},
		{RunStatus(42), "RunStatus(42)"},
	}
	for _, tt := range tests {
		if got := tt.s.String(); got != tt.want {
			t.Errorf("RunStatus(%d) = %q, want %q", int(tt.s), got, tt.want)
		}
	}
}

// Retention branches on these, so the classification is worth pinning.
// Only success prunes. Everything else that stopped keeps its history.
func TestRunStatusClassification(t *testing.T) {
	tests := []struct {
		s        RunStatus
		terminal bool
		failure  bool
	}{
		{StatusRunning, false, false},
		{StatusAwaitingApproval, false, false},
		{StatusSucceeded, true, false},
		{StatusFailed, true, true},
		{StatusCancelled, true, true},
		{StatusBudgetExhausted, true, true},
		{StatusApprovalAbandoned, true, true},
	}
	for _, tt := range tests {
		t.Run(tt.s.String(), func(t *testing.T) {
			if got := tt.s.Terminal(); got != tt.terminal {
				t.Errorf("Terminal() = %v, want %v", got, tt.terminal)
			}
			if got := tt.s.Failure(); got != tt.failure {
				t.Errorf("Failure() = %v, want %v", got, tt.failure)
			}
		})
	}
}

// A run waiting on a person has not stopped, so it must never be pruned.
func TestAwaitingApprovalIsNotTerminal(t *testing.T) {
	if StatusAwaitingApproval.Terminal() {
		t.Error("a run waiting on a human is still live and its checkpoint is the pending work")
	}
}

func TestSaveAssignsSequenceNumbers(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()

	for i, node := range []string{"a", "b", "c"} {
		saved, err := cp.Save(ctx, newCheckpoint("t1", node, 0))
		if err != nil {
			t.Fatalf("Save: %v", err)
		}
		if saved.Seq != i {
			t.Errorf("seq = %d, want %d", saved.Seq, i)
		}
	}
}

// Callers never invent a sequence number, so a value set on the way in is
// replaced by the store.
func TestSaveIgnoresCallerSuppliedSeq(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()

	c := newCheckpoint("t1", "a", 0)
	c.Seq = 99
	saved, err := cp.Save(ctx, c)
	if err != nil {
		t.Fatalf("Save: %v", err)
	}
	if saved.Seq != 0 {
		t.Errorf("seq = %d, want the store's 0", saved.Seq)
	}
}

func TestSaveRejectsMissingThreadID(t *testing.T) {
	_, err := NewMemoryCheckpointer().Save(context.Background(), &Checkpoint{})
	if err == nil {
		t.Fatal("a checkpoint with no thread id should be rejected")
	}
}

func TestLatestReturnsTheNewest(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	for _, node := range []string{"a", "b", "c"} {
		if _, err := cp.Save(ctx, newCheckpoint("t1", node, 0)); err != nil {
			t.Fatalf("Save: %v", err)
		}
	}

	latest, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if latest.Node != "c" || latest.Seq != 2 {
		t.Errorf("latest = node %q seq %d, want c/2", latest.Node, latest.Seq)
	}
}

// A fresh thread is how a caller tells a new run from a resumable one, so
// the sentinel has to be recognisable.
func TestLatestReportsAnUnknownThread(t *testing.T) {
	_, err := NewMemoryCheckpointer().Latest(context.Background(), "nope")
	if !errors.Is(err, ErrNoCheckpoint) {
		t.Fatalf("err = %v, want ErrNoCheckpoint", err)
	}
}

func TestListIsOldestFirst(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	for _, node := range []string{"a", "b", "c"} {
		if _, err := cp.Save(ctx, newCheckpoint("t1", node, 0)); err != nil {
			t.Fatalf("Save: %v", err)
		}
	}

	all, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	var nodes []string
	for _, c := range all {
		nodes = append(nodes, c.Node)
	}
	if !reflect.DeepEqual(nodes, []string{"a", "b", "c"}) {
		t.Errorf("order = %v, want a b c", nodes)
	}
}

func TestGetBySeq(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	for _, node := range []string{"a", "b", "c"} {
		if _, err := cp.Save(ctx, newCheckpoint("t1", node, 0)); err != nil {
			t.Fatalf("Save: %v", err)
		}
	}

	got, err := cp.Get(ctx, "t1", 1)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Node != "b" {
		t.Errorf("node = %q, want b", got.Node)
	}
	if _, err := cp.Get(ctx, "t1", 99); !errors.Is(err, ErrNoCheckpoint) {
		t.Errorf("err = %v, want ErrNoCheckpoint", err)
	}
}

// Threads are isolated, so one run cannot read or overwrite another's
// history.
func TestThreadsAreIsolated(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()

	if _, err := cp.Save(ctx, newCheckpoint("t1", "a", 0)); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if _, err := cp.Save(ctx, newCheckpoint("t2", "z", 0)); err != nil {
		t.Fatalf("Save: %v", err)
	}

	first, _ := cp.Latest(ctx, "t1")
	second, _ := cp.Latest(ctx, "t2")
	if first.Node != "a" || second.Node != "z" {
		t.Errorf("threads bled into each other: %q and %q", first.Node, second.Node)
	}
	if first.Seq != 0 || second.Seq != 0 {
		t.Error("each thread numbers its own checkpoints from zero")
	}

	ids, err := cp.Threads(ctx)
	if err != nil {
		t.Fatalf("Threads: %v", err)
	}
	if !reflect.DeepEqual(ids, []string{"t1", "t2"}) {
		t.Errorf("threads = %v, want t1 t2", ids)
	}
}

// This is the retention shape for a successful run: drop the middle, keep
// the last so the thread can still be continued or forked.
func TestPruneKeepsTheListedSteps(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	for _, node := range []string{"a", "b", "c", "d", "e"} {
		if _, err := cp.Save(ctx, newCheckpoint("t1", node, 0)); err != nil {
			t.Fatalf("Save: %v", err)
		}
	}

	deleted, err := cp.Prune(ctx, "t1", []int{4})
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	if deleted != 4 {
		t.Errorf("deleted %d, want 4", deleted)
	}

	all, _ := cp.List(ctx, "t1")
	if len(all) != 1 || all[0].Node != "e" {
		t.Fatalf("remaining = %v, want just the final checkpoint", all)
	}
	// The survivor keeps its original number, so a reference held
	// elsewhere still points at the same step.
	if all[0].Seq != 4 {
		t.Errorf("seq = %d, want the original 4", all[0].Seq)
	}
}

func TestPruneCanKeepEverything(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	for _, node := range []string{"a", "b", "c"} {
		if _, err := cp.Save(ctx, newCheckpoint("t1", node, 0)); err != nil {
			t.Fatalf("Save: %v", err)
		}
	}

	deleted, err := cp.Prune(ctx, "t1", []int{0, 1, 2})
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	if deleted != 0 {
		t.Errorf("deleted %d, want 0", deleted)
	}
	all, _ := cp.List(ctx, "t1")
	if len(all) != 3 {
		t.Errorf("kept %d, want all 3", len(all))
	}
}

// A caller holding a checkpoint must not be able to reach into the store,
// or a later read would see mutations nobody saved.
func TestStoredCheckpointsAreIsolatedFromCallers(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()

	original := newCheckpoint("t1", "a", 0)
	saved, err := cp.Save(ctx, original)
	if err != nil {
		t.Fatalf("Save: %v", err)
	}

	// Mutating what went in must not change what was stored.
	original.Node = "mutated"
	original.Attempts["a"] = 99
	channels := testChannels()
	_ = original.State.Merge(channels, map[string]Writes{"x": {"draft": "mutated"}})

	// Mutating what came back must not either.
	saved.Node = "also mutated"
	saved.Attempts["a"] = 77

	got, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if got.Node != "a" {
		t.Errorf("node = %q, want a", got.Node)
	}
	if got.Attempts["a"] != 1 {
		t.Errorf("attempts = %d, want 1", got.Attempts["a"])
	}
	if draft, _ := got.State.Get("draft"); draft != "a" {
		t.Errorf("draft = %v, want a", draft)
	}
}

// The daemon runs jobs while the server reads sessions for the dashboard,
// so the store has to tolerate that.
func TestMemoryCheckpointerIsConcurrencySafe(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()

	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			thread := "t" + string(rune('a'+w))
			for i := 0; i < 25; i++ {
				if _, err := cp.Save(ctx, newCheckpoint(thread, "n", 0)); err != nil {
					t.Errorf("Save: %v", err)
					return
				}
				if _, err := cp.Latest(ctx, thread); err != nil {
					t.Errorf("Latest: %v", err)
					return
				}
				if _, err := cp.Threads(ctx); err != nil {
					t.Errorf("Threads: %v", err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	ids, _ := cp.Threads(ctx)
	if len(ids) != 8 {
		t.Fatalf("got %d threads, want 8", len(ids))
	}
	for _, id := range ids {
		all, _ := cp.List(ctx, id)
		if len(all) != 25 {
			t.Errorf("thread %q has %d checkpoints, want 25", id, len(all))
		}
		for i, c := range all {
			if c.Seq != i {
				t.Errorf("thread %q checkpoint %d has seq %d, so numbering raced", id, i, c.Seq)
				break
			}
		}
	}
}

// Depth is what lets the dashboard collapse an agent's inner steps under
// the graph step that owns them.
func TestCheckpointCarriesOwningNodeAndDepth(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()

	if _, err := cp.Save(ctx, newCheckpoint("t1", "research", 0)); err != nil {
		t.Fatalf("Save: %v", err)
	}
	for i := 0; i < 3; i++ {
		c := newCheckpoint("t1", "research", 1)
		if _, err := cp.Save(ctx, c); err != nil {
			t.Fatalf("Save: %v", err)
		}
	}

	all, _ := cp.List(ctx, "t1")
	if len(all) != 4 {
		t.Fatalf("got %d checkpoints, want 4", len(all))
	}
	if all[0].Depth != 0 {
		t.Errorf("first checkpoint depth = %d, want 0 for a graph step", all[0].Depth)
	}
	for _, c := range all[1:] {
		if c.Depth != 1 {
			t.Errorf("agent inner step depth = %d, want 1", c.Depth)
		}
		if c.Node != "research" {
			t.Errorf("inner step node = %q, want the owning agent", c.Node)
		}
	}
}

func TestCheckpointerHonoursContextCancellation(t *testing.T) {
	cp := NewMemoryCheckpointer()
	if _, err := cp.Save(context.Background(), newCheckpoint("t1", "a", 0)); err != nil {
		t.Fatalf("Save: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := cp.Save(ctx, newCheckpoint("t1", "b", 0)); !errors.Is(err, context.Canceled) {
		t.Errorf("Save err = %v, want context.Canceled", err)
	}
	if _, err := cp.Latest(ctx, "t1"); !errors.Is(err, context.Canceled) {
		t.Errorf("Latest err = %v, want context.Canceled", err)
	}
	if _, err := cp.List(ctx, "t1"); !errors.Is(err, context.Canceled) {
		t.Errorf("List err = %v, want context.Canceled", err)
	}
	if _, err := cp.Get(ctx, "t1", 0); !errors.Is(err, context.Canceled) {
		t.Errorf("Get err = %v, want context.Canceled", err)
	}
	if _, err := cp.Prune(ctx, "t1", nil); !errors.Is(err, context.Canceled) {
		t.Errorf("Prune err = %v, want context.Canceled", err)
	}
	if _, err := cp.Threads(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("Threads err = %v, want context.Canceled", err)
	}
}
