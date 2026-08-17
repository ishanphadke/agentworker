package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	_ "modernc.org/sqlite"
)

// A daemon runs more than one agent at a time, so more than one thread
// checkpoints into the same file at once. Save assigns its sequence number
// by reading MAX(seq) and then inserting, which starts its transaction as a
// reader that cannot upgrade once another writer has committed. That is
// SQLITE_BUSY_SNAPSHOT, which busy_timeout does not wait out, and the
// pragmas are per-connection anyway, so a second pooled connection would
// have had no busy_timeout to begin with.
//
// Losing a checkpoint is not a degraded mode for this project. It is the
// durability the whole design rests on, so this asserts every save lands
// rather than merely that most do.
func TestSQLiteSavesSurviveConcurrentThreads(t *testing.T) {
	path := filepath.Join(t.TempDir(), "checkpoints.db")
	cp, err := OpenSQLite(path)
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	t.Cleanup(func() { cp.Close() })

	const threads, each = 8, 20
	var wg sync.WaitGroup
	errs := make(chan error, threads*each)
	for g := 0; g < threads; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			id := fmt.Sprintf("thread-%d", g)
			for i := 0; i < each; i++ {
				if _, err := cp.Save(context.Background(), &Checkpoint{
					ThreadID: id,
					Status:   StatusRunning,
					State:    NewState(nil),
					Next:     []string{fmt.Sprintf("n%d", i)},
				}); err != nil {
					errs <- err
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)

	if err, ok := <-errs; ok {
		t.Fatalf("a concurrent save failed: %v", err)
	}

	for g := 0; g < threads; g++ {
		id := fmt.Sprintf("thread-%d", g)
		saved, err := cp.List(context.Background(), id)
		if err != nil {
			t.Fatalf("List(%s): %v", id, err)
		}
		if len(saved) != each {
			t.Errorf("%s stored %d checkpoints, want %d", id, len(saved), each)
		}
		seen := map[int]bool{}
		for _, c := range saved {
			if seen[c.Seq] {
				t.Errorf("%s has two checkpoints at seq %d", id, c.Seq)
			}
			seen[c.Seq] = true
		}
	}
}
