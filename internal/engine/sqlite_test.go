package engine

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	_ "modernc.org/sqlite"
)

// A store written before park_surface existed has to open, and then carry
// a surface the way a fresh one does. CREATE TABLE IF NOT EXISTS leaves
// the old table as it was, so this is the add-missing-column migration
// doing its job rather than the schema statement.
func TestSQLiteMigratesAStoreWrittenBeforeParkSurface(t *testing.T) {
	path := filepath.Join(t.TempDir(), "checkpoints.db")
	old, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	if _, err := old.Exec(`CREATE TABLE checkpoints (
		thread_id TEXT NOT NULL, seq INTEGER NOT NULL, node TEXT NOT NULL DEFAULT '',
		depth INTEGER NOT NULL DEFAULT 0, status INTEGER NOT NULL, next TEXT NOT NULL DEFAULT '[]',
		attempts TEXT NOT NULL DEFAULT '{}', settled TEXT NOT NULL DEFAULT '{}', fired TEXT NOT NULL DEFAULT '{}',
		abandoned TEXT NOT NULL DEFAULT '{}', answer TEXT NOT NULL DEFAULT 'null', park_payload TEXT NOT NULL DEFAULT '',
		created_at INTEGER NOT NULL, PRIMARY KEY (thread_id, seq))`); err != nil {
		t.Fatalf("creating the old schema: %v", err)
	}
	if err := old.Close(); err != nil {
		t.Fatalf("closing the old store: %v", err)
	}

	cp, err := OpenSQLite(path)
	if err != nil {
		t.Fatalf("OpenSQLite over the old schema: %v", err)
	}
	t.Cleanup(func() { cp.Close() })

	ctx := context.Background()
	if _, err := cp.Save(ctx, &Checkpoint{
		ThreadID:    "t1",
		Status:      StatusAwaitingApproval,
		Node:        "guarded",
		State:       NewState(nil),
		ParkSurface: "rm -rf build/",
	}); err != nil {
		t.Fatalf("Save after migration: %v", err)
	}
	got, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if got.ParkSurface != "rm -rf build/" {
		t.Errorf("ParkSurface = %q after migrating an old store, want rm -rf build/", got.ParkSurface)
	}
}

// The same for a store written before graph_name and fingerprint existed.
// It has to open, its old rows have to read back with an empty fingerprint
// rather than fail to scan, and a checkpoint saved after migration carries
// both the way a fresh store's does.
func TestSQLiteMigratesAStoreWrittenBeforeGraphIdentity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "checkpoints.db")
	old, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	if _, err := old.Exec(`CREATE TABLE checkpoints (
		thread_id TEXT NOT NULL, seq INTEGER NOT NULL, node TEXT NOT NULL DEFAULT '',
		depth INTEGER NOT NULL DEFAULT 0, status INTEGER NOT NULL, next TEXT NOT NULL DEFAULT '[]',
		attempts TEXT NOT NULL DEFAULT '{}', settled TEXT NOT NULL DEFAULT '{}', fired TEXT NOT NULL DEFAULT '{}',
		abandoned TEXT NOT NULL DEFAULT '{}', answer TEXT NOT NULL DEFAULT 'null', park_payload TEXT NOT NULL DEFAULT '',
		park_surface TEXT NOT NULL DEFAULT '',
		created_at INTEGER NOT NULL, PRIMARY KEY (thread_id, seq))`); err != nil {
		t.Fatalf("creating the old schema: %v", err)
	}
	if _, err := old.Exec(`INSERT INTO checkpoints (thread_id, seq, node, status, created_at) VALUES ('old', 0, 'guarded', ?, 1)`,
		int(StatusAwaitingApproval)); err != nil {
		t.Fatalf("writing a row under the old schema: %v", err)
	}
	if err := old.Close(); err != nil {
		t.Fatalf("closing the old store: %v", err)
	}

	cp, err := OpenSQLite(path)
	if err != nil {
		t.Fatalf("OpenSQLite over the old schema: %v", err)
	}
	t.Cleanup(func() { cp.Close() })

	ctx := context.Background()
	before, err := cp.Latest(ctx, "old")
	if err != nil {
		t.Fatalf("Latest on a row written before the columns existed: %v", err)
	}
	if before.GraphName != "" || before.Fingerprint != "" {
		t.Errorf("a pre-migration row reads back graph %q fingerprint %q, want both empty", before.GraphName, before.Fingerprint)
	}

	if _, err := cp.Save(ctx, &Checkpoint{
		ThreadID:    "t1",
		Status:      StatusAwaitingApproval,
		Node:        "guarded",
		State:       NewState(nil),
		GraphName:   "review",
		Fingerprint: "abc123",
	}); err != nil {
		t.Fatalf("Save after migration: %v", err)
	}
	got, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if got.GraphName != "review" || got.Fingerprint != "abc123" {
		t.Errorf("after migrating an old store, Latest carries graph %q fingerprint %q, want review and abc123", got.GraphName, got.Fingerprint)
	}
}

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

// Each run the daemon has going opens the store for itself, so saves meet
// across handles and not only across goroutines on one. A save reads the
// thread's newest sequence number before it writes, and a transaction that
// began as a reader is refused at once, however long the busy timeout is,
// when another handle has written since.
func TestSavesFromSeveralHandlesAllLand(t *testing.T) {
	const handles, saves = 5, 60
	path := filepath.Join(t.TempDir(), "checkpoints.db")
	var wg sync.WaitGroup
	for h := range handles {
		s, err := OpenSQLite(path)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		wg.Go(func() {
			for i := range saves {
				c, err := s.Save(context.Background(), &Checkpoint{ThreadID: fmt.Sprint("t", h), Status: StatusRunning})
				if err != nil {
					t.Errorf("handle %d, save %d: %v", h, i, err)
					return
				}
				if c.Seq != i {
					t.Errorf("handle %d, save %d landed at %d", h, i, c.Seq)
				}
			}
		})
	}
	wg.Wait()
}
