package memory

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// Invariant: a binary primary key holding non-UTF-8 bytes renders a
// distinct key per row. Watched failing against the cast-to-char
// rendering, where cast(x'00ff...' AS char) is NULL on this engine, so
// every coalesce arm was NULL and both rows collapsed onto the ”
// tail: keys: [{Table:hashes Key:} {Table:hashes Key:}].
func TestBinaryPrimaryKeyConflictKey(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	if err := s.CreateGroup(ctx, "g"); err != nil {
		t.Fatal(err)
	}
	commitOnBranch(t, s, "g", "add hashes", `CREATE TABLE hashes (
		k binary(16) NOT NULL,
		v text NOT NULL,
		PRIMARY KEY (k)
	)`)

	mc := collide(t, s, "g",
		"INSERT INTO hashes (k, v) VALUES"+
			" (x'00ff10ff00ff10ff00ff10ff00ff10ff', 'ours'),"+
			" (x'00ff20ff00ff20ff00ff20ff00ff20ff', 'ours')",
		"INSERT INTO hashes (k, v) VALUES"+
			" (x'00ff10ff00ff10ff00ff10ff00ff10ff', 'theirs'),"+
			" (x'00ff20ff00ff20ff00ff20ff00ff20ff', 'theirs')")

	want := []ConflictKey{
		{Table: "hashes", Key: "00FF10FF00FF10FF00FF10FF00FF10FF"},
		{Table: "hashes", Key: "00FF20FF00FF20FF00FF20FF00FF20FF"},
	}
	if len(mc.Keys) != len(want) {
		t.Fatalf("want a key per conflicted row, got %+v", mc.Keys)
	}
	for i, w := range want {
		if mc.Keys[i] != w {
			t.Fatalf("wrong binary key rendering: got %+v, want %+v", mc.Keys, want)
		}
	}
	if len(mc.KeyErrors) != 0 {
		t.Fatalf("a rendered key must record no failure, got %v", mc.KeyErrors)
	}
}

// Invariant: two composite keys whose components differ render
// differently even when a component contains the join delimiter.
// Watched failing against concat_ws(',', ...), where ('x,y','z') and
// ('x','y,z') both rendered "x,y,z":
// keys: [{Table:comp Key:x,y,z} {Table:comp Key:x,y,z}].
func TestCompositeKeyDelimiterAmbiguity(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	if err := s.CreateGroup(ctx, "g"); err != nil {
		t.Fatal(err)
	}
	commitOnBranch(t, s, "g", "add comp", `CREATE TABLE comp (
		a varchar(64) NOT NULL,
		b varchar(64) NOT NULL,
		v text NOT NULL,
		PRIMARY KEY (a, b)
	)`)

	mc := collide(t, s, "g",
		"INSERT INTO comp (a, b, v) VALUES ('x,y', 'z', 'ours'), ('x', 'y,z', 'ours')",
		"INSERT INTO comp (a, b, v) VALUES ('x,y', 'z', 'theirs'), ('x', 'y,z', 'theirs')")

	want := []ConflictKey{
		{Table: "comp", Key: `x,y\,z`}, // a = "x",   b = "y,z"
		{Table: "comp", Key: `x\,y,z`}, // a = "x,y", b = "z"
	}
	if len(mc.Keys) != len(want) {
		t.Fatalf("want a key per conflicted row, got %+v", mc.Keys)
	}
	for i, w := range want {
		if mc.Keys[i] != w {
			t.Fatalf("wrong composite key rendering: got %+v, want %+v", mc.Keys, want)
		}
	}
}

// Composite key ordering and non-string components still work, which is
// the behavior the delimiter fix had to preserve rather than introduce.
func TestCompositeKeyOrderAndTypes(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	if err := s.CreateGroup(ctx, "g"); err != nil {
		t.Fatal(err)
	}
	commitOnBranch(t, s, "g", "add mixed", `CREATE TABLE mixed (
		a varchar(64) NOT NULL,
		b int NOT NULL,
		v text NOT NULL,
		PRIMARY KEY (a, b)
	)`)

	mc := collide(t, s, "g",
		"INSERT INTO mixed (a, b, v) VALUES ('x', 7, 'ours')",
		"INSERT INTO mixed (a, b, v) VALUES ('x', 7, 'theirs')")

	if len(mc.Keys) != 1 || mc.Keys[0] != (ConflictKey{Table: "mixed", Key: "x,7"}) {
		t.Fatalf("composite key must render in key order, got %+v", mc.Keys)
	}
}

// Invariant: every single-column key renders exactly the value its column
// holds, delimiter and escape characters included. This is the guard on
// the escaping added for composite keys: it must not reach the store's
// own three tables, whose keys are all single columns. The expected
// values here were captured from the tree before the change.
func TestSingleColumnConflictKeysRenderVerbatim(t *testing.T) {
	ctx := context.Background()

	t.Run("blocks", func(t *testing.T) {
		s, _ := testStore(t)
		if err := s.CreateGroup(ctx, "g"); err != nil {
			t.Fatal(err)
		}
		mc := collide(t, s, "g",
			"INSERT INTO blocks (label, content) VALUES ('persona', 'ours')",
			"INSERT INTO blocks (label, content) VALUES ('persona', 'theirs')")
		if len(mc.Keys) != 1 || mc.Keys[0] != (ConflictKey{Table: "blocks", Key: "persona"}) {
			t.Fatalf("blocks key changed: %+v", mc.Keys)
		}
	})

	t.Run("records", func(t *testing.T) {
		s, _ := testStore(t)
		if err := s.CreateGroup(ctx, "g"); err != nil {
			t.Fatal(err)
		}
		mc := collide(t, s, "g",
			"INSERT INTO records (id, content, source_thread, source_seq, created_at)"+
				" VALUES ('rec-1', 'ours', 'ta', 1, '2026-01-01 00:00:00')",
			"INSERT INTO records (id, content, source_thread, source_seq, created_at)"+
				" VALUES ('rec-1', 'theirs', 'tb', 1, '2026-01-01 00:00:00')")
		if len(mc.Keys) != 1 || mc.Keys[0] != (ConflictKey{Table: "records", Key: "rec-1"}) {
			t.Fatalf("records key changed: %+v", mc.Keys)
		}
	})

	t.Run("embedding_index", func(t *testing.T) {
		s, _ := testStore(t)
		if err := s.CreateGroup(ctx, "g"); err != nil {
			t.Fatal(err)
		}
		mc := collide(t, s, "g",
			"REPLACE INTO embedding_index (id, model, dimension) VALUES (1, 'embed-a', 3)",
			"REPLACE INTO embedding_index (id, model, dimension) VALUES (1, 'embed-b', 4)")
		if len(mc.Keys) != 1 || mc.Keys[0] != (ConflictKey{Table: "embedding_index", Key: "1"}) {
			t.Fatalf("embedding_index key changed: %+v", mc.Keys)
		}
	})

	// A single-column key that itself contains the delimiter or the escape
	// character is still verbatim, which is the case escaping would spoil.
	t.Run("delimiter in a single-column key", func(t *testing.T) {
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
			`INSERT INTO notes (label, body) VALUES ('a,b', 'ours'), ('back\\slash', 'ours')`,
			`INSERT INTO notes (label, body) VALUES ('a,b', 'theirs'), ('back\\slash', 'theirs')`)
		want := []ConflictKey{
			{Table: "notes", Key: `a,b`},
			{Table: "notes", Key: `back\slash`},
		}
		if len(mc.Keys) != len(want) {
			t.Fatalf("want a key per conflicted row, got %+v", mc.Keys)
		}
		for i, w := range want {
			if mc.Keys[i] != w {
				t.Fatalf("single-column key was rewritten: got %+v, want %+v", mc.Keys, want)
			}
		}
	})
}

// Invariant: the three reasons a ConflictKey can carry no key are told
// apart through MergeConflictError.KeyErrors. Before this, all three
// surfaced as ConflictKey{Table: X, Key: ""} and a caller could not tell
// a table with no primary key from one whose key failed to derive from
// one whose key is legitimately empty.
func TestEmptyConflictKeyMeaningsAreDistinguishable(t *testing.T) {
	ctx := context.Background()

	// 1. The table genuinely has no primary key.
	t.Run("no primary key", func(t *testing.T) {
		s, _ := testStore(t)
		if err := s.CreateGroup(ctx, "g"); err != nil {
			t.Fatal(err)
		}
		// A keyless table has no row identity, so two inserts merge side by
		// side rather than colliding. Editing one existing row from both
		// sides is what makes Dolt call it a conflict.
		commitOnBranch(t, s, "g", "add keyless", `CREATE TABLE keyless (
			a varchar(64) NOT NULL,
			b text NOT NULL
		)`, "INSERT INTO keyless (a, b) VALUES ('one', 'base')")
		mc := collide(t, s, "g",
			"UPDATE keyless SET b = 'ours' WHERE a = 'one'",
			"UPDATE keyless SET b = 'theirs' WHERE a = 'one'")

		if len(mc.Keys) != 1 || mc.Keys[0] != (ConflictKey{Table: "keyless"}) {
			t.Fatalf("a keyless table degrades to its name, got %+v", mc.Keys)
		}
		if !errors.Is(mc.KeyErrors["keyless"], ErrNoPrimaryKey) {
			t.Fatalf("want ErrNoPrimaryKey for a keyless table, got %v", mc.KeyErrors["keyless"])
		}
	})

	// 2. The key rendered and its value is genuinely empty.
	t.Run("empty key value", func(t *testing.T) {
		s, _ := testStore(t)
		if err := s.CreateGroup(ctx, "g"); err != nil {
			t.Fatal(err)
		}
		commitOnBranch(t, s, "g", "add empties", `CREATE TABLE empties (
			label varchar(64) NOT NULL,
			body text NOT NULL,
			PRIMARY KEY (label)
		)`)
		mc := collide(t, s, "g",
			"INSERT INTO empties (label, body) VALUES ('', 'ours')",
			"INSERT INTO empties (label, body) VALUES ('', 'theirs')")

		if len(mc.Keys) != 1 || mc.Keys[0] != (ConflictKey{Table: "empties"}) {
			t.Fatalf("want one keyless-looking entry, got %+v", mc.Keys)
		}
		if err, ok := mc.KeyErrors["empties"]; ok {
			t.Fatalf("a rendered empty key must record no failure, got %v", err)
		}
	})

	// 3. Key derivation failed and was swallowed to keep the typed error.
	t.Run("derivation failed", func(t *testing.T) {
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
		if len(mc.Keys) != 1 || mc.Keys[0] != (ConflictKey{Table: "notes"}) {
			t.Fatalf("conflict must still name the table, got %+v", mc.Keys)
		}
		failure, ok := mc.KeyErrors["notes"]
		if !ok {
			t.Fatal("a failed derivation must record why")
		}
		if errors.Is(failure, ErrNoPrimaryKey) {
			t.Fatalf("a failed derivation is not a missing primary key: %v", failure)
		}
		// The reason has to reach a person, not just errors.Is.
		if !strings.Contains(mc.Error(), "key unavailable") {
			t.Fatalf("the error text must say the key is unavailable: %s", mc.Error())
		}
	})
}
