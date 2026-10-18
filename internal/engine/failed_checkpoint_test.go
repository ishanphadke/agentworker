package engine

import (
	"context"
	"database/sql"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

// The failed checkpoint keeps what failed: the error Run returned, the
// node it failed in, the attempts the failing step counted, and the time
// it failed rather than the time of the step before.
func TestExecuteFailedCheckpointKeepsWhatFailed(t *testing.T) {
	const def = `
version: v1
name: keep
entry: a
nodes:
  a: { kind: function, fn: step, routes: [next] }
  work:
    kind: tool
    tool: web_fetch
    retry: { per_entry: 2, max_entries: 1 }
edges:
  a:
    next: work
`
	for _, store := range []string{"memory", "sqlite"} {
		t.Run(store, func(t *testing.T) {
			clock := time.Date(2026, 10, 17, 9, 0, 0, 0, time.UTC)
			was := nowFunc
			nowFunc = func() time.Time { clock = clock.Add(time.Minute); return clock }
			t.Cleanup(func() { nowFunc = was })

			r := &recordingRunner{fail: map[string]int{"work": 2}, calls: map[string]int{}}
			e, _ := newExec(t, def, r)
			if store == "sqlite" {
				cp, err := OpenSQLite(filepath.Join(t.TempDir(), "checkpoints.db"))
				if err != nil {
					t.Fatalf("OpenSQLite: %v", err)
				}
				t.Cleanup(func() { cp.Close() })
				e.Checkpointer = cp
			}

			final, runErr := e.Run(context.Background(), "t1")
			if runErr == nil {
				t.Fatal("work failed both attempts with no error route, so the run should have")
			}
			got, err := e.Checkpointer.Latest(context.Background(), "t1")
			if err != nil {
				t.Fatalf("Latest: %v", err)
			}
			all, err := e.Checkpointer.List(context.Background(), "t1")
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			before := all[len(all)-2]
			if listed := all[len(all)-1]; listed.Error != runErr.Error() {
				t.Errorf("List reads the failed checkpoint's error as %q, want %q", listed.Error, runErr.Error())
			}

			if got.Status != StatusFailed {
				t.Fatalf("latest status = %v, want failed", got.Status)
			}
			if got.Error != runErr.Error() || final.Error != runErr.Error() {
				t.Errorf("failed checkpoint error = %q (returned copy %q), want the error Run returned, %q", got.Error, final.Error, runErr.Error())
			}
			if got.Node != "work" {
				t.Errorf("failed checkpoint node = %q, want work", got.Node)
			}
			if want := map[string]int{"work": 2}; !reflect.DeepEqual(got.Attempts, want) {
				t.Errorf("failed checkpoint attempts = %v, want %v", got.Attempts, want)
			}
			if !got.CreatedAt.After(before.CreatedAt) {
				t.Errorf("failed checkpoint created %v, not after the checkpoint before it at %v", got.CreatedAt, before.CreatedAt)
			}
			if before.Error != "" {
				t.Errorf("the checkpoint before the failure carries error %q", before.Error)
			}
		})
	}
}

// A write the graph does not declare is refused at the merge, after the
// node returned, so it is not a node error. With one writer in the step
// it can only be about that node, and the failed checkpoint names it,
// which the trial's first run did not.
func TestExecuteFailedMergeWithOneWriterNamesTheNode(t *testing.T) {
	const def = `
version: v1
name: undeclared
entry: design
nodes:
  design: { kind: function, fn: step }
`
	r := RunnerFunc(func(ctx context.Context, n *Node, _ *State) (Result, error) {
		return Result{Writes: Writes{"create_directory": "ok"}}, nil
	})
	e, cp := newExec(t, def, r)
	_, err := e.Run(context.Background(), "t1")
	if err == nil || !strings.Contains(err.Error(), "does not declare") {
		t.Fatalf("Run error = %v, want the undeclared channel refused", err)
	}
	got, lerr := cp.Latest(context.Background(), "t1")
	if lerr != nil {
		t.Fatalf("Latest: %v", lerr)
	}
	if got.Node != "design" || got.Error != err.Error() {
		t.Errorf("failed checkpoint node %q error %q, want design and %q", got.Node, got.Error, err)
	}
}

// v010CheckpointSchema is the checkpoints table exactly as v0.1.0 shipped
// it, before the error column.
const v010CheckpointSchema = `
CREATE TABLE checkpoints (
	thread_id  TEXT    NOT NULL,
	seq        INTEGER NOT NULL,
	node       TEXT    NOT NULL DEFAULT '',
	depth      INTEGER NOT NULL DEFAULT 0,
	status     INTEGER NOT NULL,
	next       TEXT    NOT NULL DEFAULT '[]',
	attempts   TEXT    NOT NULL DEFAULT '{}',
	settled    TEXT    NOT NULL DEFAULT '{}',
	fired      TEXT    NOT NULL DEFAULT '{}',
	abandoned  TEXT    NOT NULL DEFAULT '{}',
	answer     TEXT    NOT NULL DEFAULT 'null',
	park_payload TEXT NOT NULL DEFAULT '',
	park_surface TEXT NOT NULL DEFAULT '',
	graph_name TEXT NOT NULL DEFAULT '',
	fingerprint TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL,
	PRIMARY KEY (thread_id, seq)
);
CREATE TABLE channel_values (
	hash  TEXT PRIMARY KEY,
	value BLOB NOT NULL
);
CREATE TABLE checkpoint_channels (
	thread_id TEXT NOT NULL,
	seq       INTEGER NOT NULL,
	channel   TEXT NOT NULL,
	hash      TEXT NOT NULL REFERENCES channel_values(hash),
	PRIMARY KEY (thread_id, seq, channel)
);
CREATE INDEX checkpoint_channels_hash ON checkpoint_channels(hash);
`

// A checkpoint store written by v0.1.0 opens, its failed row reads back
// with no error rather than failing to scan, and a failure saved after the
// migration keeps its error. The trial's checkpoints.db is one of these.
func TestSQLiteOpensACheckpointStoreFromV010(t *testing.T) {
	path := filepath.Join(t.TempDir(), "checkpoints.db")
	old, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	if _, err := old.Exec(v010CheckpointSchema); err != nil {
		t.Fatalf("creating the v0.1.0 schema: %v", err)
	}
	if _, err := old.Exec(`INSERT INTO checkpoints (thread_id, seq, node, status, next, attempts, graph_name, fingerprint, created_at)
		VALUES ('old', 0, '', ?, '["design"]', '{}', 'site', 'f00d', 1), ('old', 1, '', ?, '[]', '{}', 'site', 'f00d', 1)`,
		int(StatusRunning), int(StatusFailed)); err != nil {
		t.Fatalf("writing v0.1.0 rows: %v", err)
	}
	if err := old.Close(); err != nil {
		t.Fatalf("closing the old store: %v", err)
	}

	cp, err := OpenSQLite(path)
	if err != nil {
		t.Fatalf("OpenSQLite over the v0.1.0 schema: %v", err)
	}
	t.Cleanup(func() { cp.Close() })
	ctx := context.Background()

	rows, err := cp.List(ctx, "old")
	if err != nil {
		t.Fatalf("List over v0.1.0 rows: %v", err)
	}
	if len(rows) != 2 || rows[1].Status != StatusFailed || rows[1].Error != "" || rows[1].GraphName != "site" {
		t.Fatalf("v0.1.0 rows read back as %+v, want the two rows as written with no error", rows)
	}

	if _, err := cp.Save(ctx, &Checkpoint{ThreadID: "new", Status: StatusFailed, Node: "work", Error: "attempt 1: boom", Entries: map[string]int{"work": 3}, State: NewState(nil)}); err != nil {
		t.Fatalf("Save after migration: %v", err)
	}
	got, err := cp.Latest(ctx, "new")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if got.Error != "attempt 1: boom" {
		t.Errorf("Error = %q after migrating, want attempt 1: boom", got.Error)
	}
	if want := map[string]int{"work": 3}; !reflect.DeepEqual(got.Entries, want) {
		t.Errorf("Entries = %v after migrating, want %v", got.Entries, want)
	}
	if listed, err := cp.List(ctx, "new"); err != nil || !reflect.DeepEqual(listed[0].Entries, map[string]int{"work": 3}) {
		t.Errorf("List reads Entries as %v (err %v), want work: 3", listed, err)
	}
}
