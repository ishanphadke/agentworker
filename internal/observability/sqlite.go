package observability

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	_ "modernc.org/sqlite"
)

// SQLiteRecorder stores spans in one SQLite file, the local-first default
// the package README names. Rule is stored as Rule.String() rather than
// its component fields: that canonical text is what the README calls out
// as the structured identity to keep, and it is the only form that
// survives a Rule built from parsed configuration (raw text such as
// "shell(rm *)") round-tripping back out unchanged.
type SQLiteRecorder struct {
	db *sql.DB
}

var _ Recorder = (*SQLiteRecorder)(nil)

// OpenSQLiteRecorder opens or creates a span store at path. Pass
// ":memory:" for a throwaway store.
//
// WAL is enabled because spans are written by dispatch while, per the
// README, a dashboard is meant to read them from the same file. SQLite
// still serializes writers, and busy_timeout means a losing writer waits
// rather than failing outright.
func OpenSQLiteRecorder(path string) (*SQLiteRecorder, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("opening %s: %w", path, err)
	}

	// One connection, for two reasons that both end in a lost span. The
	// pragmas below are per-connection, so a second pooled connection
	// writes with no busy_timeout at all. And Record reads MAX(seq) before
	// it inserts, which starts its transaction as a reader: two of those
	// racing means one cannot take the write lock its snapshot needs, and
	// SQLITE_BUSY_SNAPSHOT is not a wait that busy_timeout serves. Holding
	// the pool to one connection makes a concurrent Record queue behind the
	// one in flight instead of failing.
	db.SetMaxOpenConns(1)

	pragmas := []string{
		"PRAGMA journal_mode = WAL",
		"PRAGMA busy_timeout = 5000",
		"PRAGMA synchronous = NORMAL",
	}
	for _, p := range pragmas {
		if _, err := db.Exec(p); err != nil {
			db.Close()
			return nil, fmt.Errorf("%s: %w", p, err)
		}
	}

	if _, err := db.Exec(schemaSQL); err != nil {
		db.Close()
		return nil, fmt.Errorf("creating schema: %w", err)
	}
	if err := migrateColumns(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrating schema: %w", err)
	}
	return &SQLiteRecorder{db: db}, nil
}

// Close releases the underlying database.
func (r *SQLiteRecorder) Close() error { return r.db.Close() }

// migrateColumns adds columns a later version of the schema introduced, so
// a database written before abandoned asks were representable still works.
// CREATE TABLE IF NOT EXISTS does nothing to a table that already exists,
// so a new column needs its own step, guarded on whether it is already
// there. Without it such a store opens without complaint and then fails
// every Record, which is the whole file's worth of spans lost.
func migrateColumns(db *sql.DB) error {
	have, err := existingColumns(db, "tool_spans")
	if err != nil {
		return err
	}
	added := []struct{ name, decl string }{
		{"abandoned", "INTEGER NOT NULL DEFAULT 0"},
		{"waited_ns", "INTEGER"},
	}
	for _, c := range added {
		if have[c.name] {
			continue
		}
		if _, err := db.Exec(fmt.Sprintf(
			`ALTER TABLE tool_spans ADD COLUMN %s %s`, c.name, c.decl)); err != nil {
			return fmt.Errorf("adding column %q: %w", c.name, err)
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

const schemaSQL = `
CREATE TABLE IF NOT EXISTS tool_spans (
	session_id     TEXT    NOT NULL,
	seq            INTEGER NOT NULL,
	time           INTEGER NOT NULL,
	tool           TEXT    NOT NULL,
	surface        TEXT    NOT NULL DEFAULT '',
	verdict        INTEGER NOT NULL,
	rule           TEXT,
	ask_approved   INTEGER,
	ask_latency_ns INTEGER,
	abandoned      INTEGER NOT NULL DEFAULT 0,
	waited_ns      INTEGER,
	PRIMARY KEY (session_id, seq)
);
`

// Record implements Recorder. Sequence assignment happens inside the same
// transaction as the insert, so two calls racing on one session cannot be
// handed the same Seq.
func (r *SQLiteRecorder) Record(ctx context.Context, span Span) (Span, error) {
	if err := span.Validate(); err != nil {
		return Span{}, err
	}

	stored := span
	if stored.Time.IsZero() {
		stored.Time = nowFunc()
	}

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return Span{}, err
	}
	defer tx.Rollback()

	var next sql.NullInt64
	if err := tx.QueryRowContext(ctx,
		`SELECT MAX(seq) FROM tool_spans WHERE session_id = ?`, stored.SessionID).Scan(&next); err != nil {
		return Span{}, err
	}
	stored.Seq = 0
	if next.Valid {
		stored.Seq = int(next.Int64) + 1
	}

	var rule sql.NullString
	if stored.Rule != nil {
		rule = sql.NullString{String: stored.Rule.String(), Valid: true}
	}
	var askApproved, askLatency sql.NullInt64
	if stored.Ask != nil {
		approved := int64(0)
		if stored.Ask.Approved {
			approved = 1
		}
		askApproved = sql.NullInt64{Int64: approved, Valid: true}
		askLatency = sql.NullInt64{Int64: int64(stored.Ask.Latency), Valid: true}
	}

	abandoned := 0
	var waited sql.NullInt64
	if stored.Abandoned {
		abandoned = 1
		waited = sql.NullInt64{Int64: int64(stored.Waited), Valid: true}
	}

	if _, err := tx.ExecContext(ctx,
		`INSERT INTO tool_spans (session_id, seq, time, tool, surface, verdict, rule, ask_approved, ask_latency_ns, abandoned, waited_ns)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		stored.SessionID, stored.Seq, stored.Time.UnixNano(), stored.Tool, stored.Surface,
		int(stored.Verdict), rule, askApproved, askLatency, abandoned, waited); err != nil {
		return Span{}, err
	}

	if err := tx.Commit(); err != nil {
		return Span{}, err
	}
	return stored, nil
}

// nowFunc is the clock Record uses to fill in a zero Time, replaceable in
// tests.
var nowFunc = time.Now
