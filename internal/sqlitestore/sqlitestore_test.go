package sqlitestore

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// holdFor is how long a test's writer keeps its lock. It is far below the
// busy timeout, so a handle that waits always gets through, and far above
// what opening a file takes, so one that does not wait always collides.
const holdFor = 300 * time.Millisecond

func open(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := Open(path)
	if err != nil {
		t.Fatalf("Open(%s): %v", path, err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func exec(t *testing.T, db *sql.DB, query string) {
	t.Helper()
	if _, err := db.Exec(query); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}

func pragma(t *testing.T, db *sql.DB, name string) string {
	t.Helper()
	var value string
	if err := db.QueryRow("PRAGMA " + name).Scan(&value); err != nil {
		t.Fatalf("PRAGMA %s: %v", name, err)
	}
	return value
}

func count(t *testing.T, db *sql.DB, table string) int {
	t.Helper()
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&n); err != nil {
		t.Fatalf("counting %s: %v", table, err)
	}
	return n
}

func TestOpenSetsItsPragmas(t *testing.T) {
	db := open(t, filepath.Join(t.TempDir(), "store.db"))
	for name, want := range map[string]string{
		"journal_mode": "wal",
		"busy_timeout": "5000",
		"foreign_keys": "1",
		"synchronous":  "1",
	} {
		if got := pragma(t, db, name); got != want {
			t.Errorf("PRAGMA %s = %s, want %s", name, got, want)
		}
	}
	if got := db.Stats().MaxOpenConnections; got != 1 {
		t.Errorf("the pool allows %d connections, want 1", got)
	}
}

// A handle opened while another connection is mid-write has to wait for it.
// Setting the journal mode takes a lock, so a busy timeout set after it is
// not yet there to do the waiting (agentworker-tom).
//
// The file starts in both journal modes: the store's own files are in WAL
// already, and one in the default mode is where switching needs the most.
func TestOpenWaitsForAWriteInProgress(t *testing.T) {
	for _, mode := range []string{"WAL", "DELETE"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "store.db")
			writer, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Close()
			writer.SetMaxOpenConns(1)
			exec(t, writer, "PRAGMA journal_mode = "+mode)
			exec(t, writer, "CREATE TABLE notes (body TEXT)")
			exec(t, writer, "BEGIN EXCLUSIVE")
			exec(t, writer, "INSERT INTO notes VALUES ('from the writer')")

			type result struct {
				db  *sql.DB
				err error
			}
			opened := make(chan result, 1)
			go func() {
				db, err := Open(path)
				opened <- result{db, err}
			}()

			select {
			case r := <-opened:
				if r.err != nil {
					t.Fatalf("Open failed instead of waiting: %v", r.err)
				}
				// Nothing in Open needed the writer's lock, which is as good
				// as waiting for it.
				opened <- r
			case <-time.After(holdFor):
			}
			exec(t, writer, "COMMIT")

			r := <-opened
			if r.err != nil {
				t.Fatalf("Open after the write finished: %v", r.err)
			}
			defer r.db.Close()
			exec(t, r.db, "INSERT INTO notes VALUES ('from the second handle')")
			if got := count(t, r.db, "notes"); got != 2 {
				t.Errorf("%d notes, want both", got)
			}
		})
	}
}

// Processes that start together open the same new file at the same time.
func TestConcurrentOpensOfANewFile(t *testing.T) {
	const handles = 8
	for round := range 20 {
		path := filepath.Join(t.TempDir(), fmt.Sprintf("store-%d.db", round))
		start := make(chan struct{})
		errs := make([]error, handles)
		var wg sync.WaitGroup
		for i := range handles {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				errs[i] = func() error {
					db, err := Open(path)
					if err != nil {
						return err
					}
					defer db.Close()
					if _, err := db.Exec("CREATE TABLE IF NOT EXISTS notes (body TEXT)"); err != nil {
						return err
					}
					_, err = db.Exec("INSERT INTO notes VALUES (?)", i)
					return err
				}()
			}()
		}
		close(start)
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Errorf("round %d, handle %d: %v", round, i, err)
			}
		}
		db := open(t, path)
		if got := pragma(t, db, "integrity_check"); got != "ok" {
			t.Errorf("round %d: integrity check: %s", round, got)
		}
		if got := count(t, db, "notes"); got != handles {
			t.Errorf("round %d: %d notes, want %d", round, got, handles)
		}
		if t.Failed() {
			return
		}
	}
}

func TestMigrateColumnsAddsAMissingColumnOnce(t *testing.T) {
	db := open(t, filepath.Join(t.TempDir(), "store.db"))
	exec(t, db, "CREATE TABLE notes (body TEXT NOT NULL)")
	exec(t, db, "INSERT INTO notes VALUES ('written before the columns')")
	cols := []Column{
		{Name: "tag", Decl: "TEXT NOT NULL DEFAULT 'none'"},
		{Name: "weight", Decl: "INTEGER"},
	}

	for _, pass := range []string{"first", "second"} {
		if err := MigrateColumns(db, "notes", cols); err != nil {
			t.Fatalf("%s call: %v", pass, err)
		}
		have, err := existingColumns(db, "notes")
		if err != nil {
			t.Fatal(err)
		}
		if len(have) != 3 {
			t.Errorf("after the %s call the columns are %v, want body, tag and weight", pass, have)
		}
	}

	var body, tag string
	var weight sql.NullInt64
	if err := db.QueryRow("SELECT body, tag, weight FROM notes").Scan(&body, &tag, &weight); err != nil {
		t.Fatalf("reading the row written before the columns: %v", err)
	}
	if body != "written before the columns" || tag != "none" || weight.Valid {
		t.Errorf("the old row reads body %q, tag %q, weight %v; want its body, the default tag and no weight", body, tag, weight)
	}
}

func TestMigrateColumnsRefusesAColumnOfAnotherType(t *testing.T) {
	db := open(t, filepath.Join(t.TempDir(), "store.db"))
	exec(t, db, "CREATE TABLE notes (body TEXT, weight TEXT)")
	err := MigrateColumns(db, "notes", []Column{
		{Name: "tag", Decl: "TEXT"},
		{Name: "weight", Decl: "INTEGER NOT NULL DEFAULT 0"},
	})
	if err == nil {
		t.Fatal("a TEXT column was accepted where the schema says INTEGER")
	}
	for _, want := range []string{"notes", "weight", "TEXT", "INTEGER"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error %q does not mention %s", err, want)
		}
	}
	have, err := existingColumns(db, "notes")
	if err != nil {
		t.Fatal(err)
	}
	if _, added := have["tag"]; added {
		t.Error("a refused migration still added a column")
	}
}

// SQLite keeps a declared type as it was typed, so spelling is not a
// difference.
func TestMigrateColumnsReadsTypesTheWaySQLiteDoes(t *testing.T) {
	db := open(t, filepath.Join(t.TempDir(), "store.db"))
	exec(t, db, "CREATE TABLE notes (a integer, b VARCHAR(20) NOT NULL, c)")
	if err := MigrateColumns(db, "notes", []Column{
		{Name: "a", Decl: "INTEGER NOT NULL DEFAULT 0"},
		{Name: "b", Decl: "varchar(20) default ''"},
		{Name: "c", Decl: "DEFAULT 'x'"},
	}); err != nil {
		t.Errorf("columns that match were refused: %v", err)
	}
}
