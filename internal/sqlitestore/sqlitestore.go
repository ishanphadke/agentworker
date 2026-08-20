// Package sqlitestore holds the connection setup and the schema migration
// mechanics every SQLite-backed store here needs and none of them should
// have to remember. Each store keeps its own schema, its own row mapping
// and its own types: only what is genuinely common lives here.
package sqlitestore

import (
	"database/sql"
	"fmt"

	_ "modernc.org/sqlite"
)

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
func Open(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("opening %s: %w", path, err)
	}
	db.SetMaxOpenConns(1)

	pragmas := []string{
		"PRAGMA journal_mode = WAL",
		"PRAGMA busy_timeout = 5000",
		"PRAGMA foreign_keys = ON",
		"PRAGMA synchronous = NORMAL",
	}
	for _, p := range pragmas {
		if _, err := db.Exec(p); err != nil {
			db.Close()
			return nil, fmt.Errorf("%s: %w", p, err)
		}
	}
	return db, nil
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
func MigrateColumns(db *sql.DB, table string, cols []Column) error {
	have, err := existingColumns(db, table)
	if err != nil {
		return err
	}
	for _, c := range cols {
		if have[c.Name] {
			continue
		}
		if _, err := db.Exec(fmt.Sprintf(
			`ALTER TABLE %s ADD COLUMN %s %s`, table, c.Name, c.Decl)); err != nil {
			return fmt.Errorf("adding column %q: %w", c.Name, err)
		}
	}
	return nil
}

func existingColumns(db *sql.DB, table string) (map[string]bool, error) {
	rows, err := db.Query(fmt.Sprintf("PRAGMA table_info(%s)", table))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	have := map[string]bool{}
	for rows.Next() {
		var (
			cid, notNull, pk int
			name, ctype      string
			dflt             any
		)
		if err := rows.Scan(&cid, &name, &ctype, &notNull, &dflt, &pk); err != nil {
			return nil, err
		}
		have[name] = true
	}
	return have, rows.Err()
}
