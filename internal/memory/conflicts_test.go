package memory

import (
	"context"
	"database/sql"
	"errors"
	"testing"
)

// commitOnBranch runs stmts against ref and commits them. Conflicts on
// tables outside the blocks/records write API cannot be staged any other
// way, so these tests reach past the public writers on purpose.
func commitOnBranch(t *testing.T, s *Store, ref, msg string, stmts ...string) {
	t.Helper()
	ctx := context.Background()
	err := s.withConn(ctx, func(conn *sql.Conn) error {
		if err := useBranch(ctx, conn, ref); err != nil {
			return err
		}
		for _, q := range stmts {
			if _, err := conn.ExecContext(ctx, q); err != nil {
				return err
			}
		}
		_, err := commitIfChanged(ctx, conn, msg)
		return err
	})
	if err != nil {
		t.Fatalf("commitOnBranch %s: %v", ref, err)
	}
}

// collide stages divergent writes on two runs off group and merges them
// in order, returning the *MergeConflictError the second merge owes.
func collide(t *testing.T, s *Store, group, ours, theirs string) *MergeConflictError {
	t.Helper()
	ctx := context.Background()
	runA, err := s.Fork(ctx, group, "ta")
	if err != nil {
		t.Fatal(err)
	}
	runB, err := s.Fork(ctx, group, "tb")
	if err != nil {
		t.Fatal(err)
	}
	commitOnBranch(t, s, runA.Branch, "write a", ours)
	commitOnBranch(t, s, runB.Branch, "write b", theirs)
	if err := s.Merge(ctx, runA); err != nil {
		t.Fatalf("merging the first run must succeed: %v", err)
	}
	var mc *MergeConflictError
	if err := s.Merge(ctx, runB); !errors.As(err, &mc) {
		t.Fatalf("want *MergeConflictError, got %v", err)
	}
	return mc
}

// Invariant: a conflict on a table the store's code never names still
// carries a usable key, which is what makes adding a fourth table a
// schema edit and nothing more. notes is created inside this test, so no
// per-table knowledge about it can exist anywhere in the package and the
// key can only have come from reading the table's own primary key at
// conflict time. Watched failing against the switch this replaced, which
// reported ConflictKey{Table: "notes"} with an empty key.
func TestConflictKeyForTableTheStoreNeverNames(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	if err := s.CreateGroup(ctx, "g"); err != nil {
		t.Fatal(err)
	}
	commitOnBranch(t, s, "g", "add notes", `CREATE TABLE notes (
		label varchar(64) NOT NULL,
		body text NOT NULL,
		PRIMARY KEY (label)
	)`)

	mc := collide(t, s, "g",
		"INSERT INTO notes (label, body) VALUES ('n1', 'ours')",
		"INSERT INTO notes (label, body) VALUES ('n1', 'theirs')")

	if len(mc.Keys) != 1 || mc.Keys[0] != (ConflictKey{Table: "notes", Key: "n1"}) {
		t.Fatalf("conflict on an unnamed table must name the row, got %+v", mc.Keys)
	}
}

// embedding_index is the third mergeable table and the one the old
// per-table switch forgot. Its key is an integer, so it also proves the
// derived key survives a non-string primary key.
func TestEmbeddingIndexConflictKey(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	if err := s.CreateGroup(ctx, "g"); err != nil {
		t.Fatal(err)
	}

	mc := collide(t, s, "g",
		"REPLACE INTO embedding_index (id, model, dimension) VALUES (1, 'embed-a', 3)",
		"REPLACE INTO embedding_index (id, model, dimension) VALUES (1, 'embed-b', 4)")

	if len(mc.Keys) != 1 || mc.Keys[0] != (ConflictKey{Table: "embedding_index", Key: "1"}) {
		t.Fatalf("embedding_index conflict must carry its key, got %+v", mc.Keys)
	}
}

// Invariant: a table whose key cannot be derived degrades to a bare table
// name and never costs the caller the typed error. Renaming a primary key
// column on one side leaves dolt_conflicts_notes carrying no copy of it,
// since Dolt only copies the columns both sides agree on, so the key
// query names a column that is not there and fails. Watched failing
// against the commit this fixes, where that failure escaped harvest as a
// plain error and errors.As found no conflict at all.
func TestConflictKeyDerivationFailureKeepsTypedError(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	if err := s.CreateGroup(ctx, "g"); err != nil {
		t.Fatal(err)
	}
	commitOnBranch(t, s, "g", "add notes", `CREATE TABLE notes (
		label varchar(64) NOT NULL,
		body text,
		PRIMARY KEY (label)
	)`, "INSERT INTO notes (label, body) VALUES ('n1', 'base')")

	runA, err := s.Fork(ctx, "g", "ta")
	if err != nil {
		t.Fatal(err)
	}
	runB, err := s.Fork(ctx, "g", "tb")
	if err != nil {
		t.Fatal(err)
	}
	commitOnBranch(t, s, runA.Branch, "rename the key column",
		"ALTER TABLE notes RENAME COLUMN label TO name",
		"UPDATE notes SET body = 'ours' WHERE name = 'n1'")
	commitOnBranch(t, s, runB.Branch, "write b",
		"UPDATE notes SET body = 'theirs' WHERE label = 'n1'")
	if err := s.Merge(ctx, runA); err != nil {
		t.Fatalf("merging the first run must succeed: %v", err)
	}

	var mc *MergeConflictError
	if err := s.Merge(ctx, runB); !errors.As(err, &mc) {
		t.Fatalf("want *MergeConflictError, got %v", err)
	}
	if len(mc.Keys) != 1 || mc.Keys[0].Table != "notes" {
		t.Fatalf("conflict must still name the table, got %+v", mc.Keys)
	}
}
