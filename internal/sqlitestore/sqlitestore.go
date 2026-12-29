// Package sqlitestore holds the connection setup and the schema migration
// mechanics every SQLite-backed store here needs and none of them should
// have to remember. Each store keeps its own schema, its own row mapping
// and its own types: only what is genuinely common lives here.
package sqlitestore

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// busyTimeout is how long a handle waits for another connection's lock
// before it reports SQLITE_BUSY.
const busyTimeout = 5 * time.Second

// Open opens or creates a store at path. Pass ":memory:" for a throwaway
// one.
//
// WAL is enabled because the daemon writes while the server reads the same
// file for the dashboard. foreign_keys is on because SQLite leaves a
// REFERENCES clause unenforced by default, so a store that declares one
// gets nothing from it otherwise.
//
// The pool is held to one connection, and that is correctness rather than
// caution. Two things make it necessary, and both stores here lost data by
// omitting it independently. The pragmas above are per-connection, so a
// second pooled connection would be opened without them and write with no
// busy_timeout at all. And a store that reads MAX(seq) before it inserts
// starts its transaction as a reader that cannot upgrade once another
// writer has committed, which is SQLITE_BUSY_SNAPSHOT rather than a
// conflict busy_timeout waits out. Without one connection, concurrent
// writes fail outright instead of queueing behind the one in flight, and
// most of them are lost.
//
// busy_timeout comes first because the pragmas after it can meet a lock.
// Setting the journal mode takes one, and a handle opened while another
// connection is mid-write used to fail there at once, before the timeout
// that would have made it wait was in effect.
//
// A transaction takes the write lock when it begins. The pool of one keeps
// a handle's own writers in line and does nothing about another handle's,
// and the daemon has a handle per run it is running. Each store here reads
// before it writes, so a transaction left to begin as a reader is the
// SQLITE_BUSY_SNAPSHOT above as soon as another run saves in between.
// Taking the lock first makes it a wait that busy_timeout covers.
func Open(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path+"?_txlock=immediate")
	if err != nil {
		return nil, fmt.Errorf("opening %s: %w", path, err)
	}
	db.SetMaxOpenConns(1)

	pragmas := []string{
		fmt.Sprintf("PRAGMA busy_timeout = %d", busyTimeout.Milliseconds()),
		"PRAGMA journal_mode = WAL",
		"PRAGMA foreign_keys = ON",
		"PRAGMA synchronous = NORMAL",
	}
	for _, p := range pragmas {
		if err := execWaiting(db, p); err != nil {
			db.Close()
			return nil, fmt.Errorf("%s: %w", p, err)
		}
	}
	return db, nil
}

// execWaiting runs a statement and tries again while the file is locked,
// for as long as busyTimeout allows. busy_timeout does not cover this by
// itself: several handles switching one new file to WAL each hold the lock
// the others need, and SQLite answers that with an immediate SQLITE_BUSY,
// since waiting could never end it. Letting go and trying again does.
func execWaiting(db *sql.DB, statement string) error {
	deadline := time.Now().Add(busyTimeout)
	for {
		_, err := db.Exec(statement)
		if !isBusy(err) || time.Now().After(deadline) {
			return err
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// isBusy reports whether err is SQLITE_BUSY. The low byte is the primary
// code, and the rest says which kind of busy it was.
func isBusy(err error) bool {
	var e *sqlite.Error
	return errors.As(err, &e) && e.Code()&0xff == sqlite3.SQLITE_BUSY
}

// Column is a column a later version of a schema introduced: its name, and
// the rest of the declaration its CREATE TABLE gives it.
type Column struct {
	Name string
	Decl string
}

// MigrateColumns adds the columns of table that are not there yet, so a
// database written before they existed still opens. CREATE TABLE IF NOT
// EXISTS does nothing to a table that already exists, so a new column needs
// its own step, guarded on whether it is already there. Without it such a
// store opens without complaint and then fails every write against the new
// schema, which is a whole file's worth of history lost.
//
// Decl has to say what the current CREATE TABLE says. A migrated database
// and a fresh one otherwise differ in a column's type or default, and agree
// only until the first query that depends on one.
//
// A column that is already there with another type is refused, before any
// column is added. It means the file is not what this schema takes it for,
// and SQLite would otherwise store the wrong kind of value without a word.
func MigrateColumns(db *sql.DB, table string, cols []Column) error {
	have, err := existingColumns(db, table)
	if err != nil {
		return err
	}
	for _, c := range cols {
		got, ok := have[c.Name]
		if want := declaredType(c.Decl); ok && !strings.EqualFold(got, want) {
			return fmt.Errorf("%s already has a column %q of type %q, and this schema needs %q", table, c.Name, got, want)
		}
	}
	for _, c := range cols {
		if _, ok := have[c.Name]; ok {
			continue
		}
		if _, err := db.Exec(fmt.Sprintf(
			`ALTER TABLE %s ADD COLUMN %s %s`, table, c.Name, c.Decl)); err != nil {
			return fmt.Errorf("adding column %q: %w", c.Name, err)
		}
	}
	return nil
}

// declaredType is the type a column declaration names: everything before
// its first constraint, or "" for a declaration that names none.
func declaredType(decl string) string {
	words := strings.Fields(decl)
	for i, w := range words {
		switch strings.ToUpper(w) {
		case "CONSTRAINT", "PRIMARY", "NOT", "NULL", "UNIQUE", "CHECK", "DEFAULT", "COLLATE", "REFERENCES", "GENERATED", "AS":
			return strings.Join(words[:i], " ")
		}
	}
	return strings.Join(words, " ")
}

// existingColumns maps each column table has to its declared type.
func existingColumns(db *sql.DB, table string) (map[string]string, error) {
	rows, err := db.Query(fmt.Sprintf("PRAGMA table_info(%s)", table))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	have := map[string]string{}
	for rows.Next() {
		var (
			cid, notNull, pk int
			name, ctype      string
			dflt             any
		)
		if err := rows.Scan(&cid, &name, &ctype, &notNull, &dflt, &pk); err != nil {
			return nil, err
		}
		have[name] = ctype
	}
	return have, rows.Err()
}
