package observability

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/sqlitestore"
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

var (
	_ Recorder = (*SQLiteRecorder)(nil)
	_ Reader   = (*SQLiteRecorder)(nil)
)

// OpenSQLiteRecorder opens or creates a span store at path. Pass
// ":memory:" for a throwaway store. The connection settings, including the
// one connection Record's sequence assignment depends on, come from
// sqlitestore.Open and are explained there.
func OpenSQLiteRecorder(path string) (*SQLiteRecorder, error) {
	db, err := sqlitestore.Open(path)
	if err != nil {
		return nil, err
	}

	if _, err := db.Exec(schemaSQL); err != nil {
		db.Close()
		return nil, fmt.Errorf("creating schema: %w", err)
	}
	if err := sqlitestore.MigrateColumns(db, "tool_spans", addedColumns); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrating schema: %w", err)
	}
	return &SQLiteRecorder{db: db}, nil
}

// Close releases the underlying database.
func (r *SQLiteRecorder) Close() error { return r.db.Close() }

// addedColumns are the columns added since the table first shipped, in
// the order they arrived, so a database written before any of them still
// works. A fresh table lists them in the same order, which is what keeps
// the two shapes identical.
var addedColumns = []sqlitestore.Column{
	{Name: "abandoned", Decl: "INTEGER NOT NULL DEFAULT 0"},
	{Name: "waited_ns", Decl: "INTEGER"},
	{Name: "outcome", Decl: "TEXT NOT NULL DEFAULT ''"},
	{Name: "ref", Decl: "TEXT NOT NULL DEFAULT ''"},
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
	outcome        TEXT    NOT NULL DEFAULT '',
	ref            TEXT    NOT NULL DEFAULT '',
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
		`INSERT INTO tool_spans (session_id, seq, time, tool, surface, verdict, rule, ask_approved, ask_latency_ns, abandoned, waited_ns, outcome, ref)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		stored.SessionID, stored.Seq, stored.Time.UnixNano(), stored.Tool, stored.Surface,
		int(stored.Verdict), rule, askApproved, askLatency, abandoned, waited, string(stored.Outcome), stored.Ref); err != nil {
		return Span{}, err
	}

	if err := tx.Commit(); err != nil {
		return Span{}, err
	}
	return stored, nil
}

// Spans implements Reader. Each Filter field that is set becomes one
// clause, and the rows come back in primary key order, so the query runs
// off the index the table already has.
//
// Every span comes back as it was recorded. Each column is decoded
// strictly, and a row whose verdict, rule, outcome or ask columns do not
// form the field they feed is refused with the row named, since a value
// nothing wrote must not reach the advisor as fact. Validate is not
// re-run over the result: a row written before a column existed predates
// the rule that requires it, and refusing that row would hide recorded
// history from the one reader this package exists for.
func (r *SQLiteRecorder) Spans(ctx context.Context, f Filter) ([]Span, error) {
	if f.Limit < 0 {
		return nil, fmt.Errorf("observability: filter has a negative limit %d", f.Limit)
	}

	var where []string
	var args []any
	if f.SessionID != "" {
		where = append(where, "session_id = ?")
		args = append(args, f.SessionID)
	}
	if f.Tool != "" {
		where = append(where, "tool = ?")
		args = append(args, f.Tool)
	}
	if f.Verdict != nil {
		switch *f.Verdict {
		case permissions.VerdictDeny, permissions.VerdictAsk, permissions.VerdictAllow:
		default:
			return nil, fmt.Errorf("observability: filter has unknown verdict %v", *f.Verdict)
		}
		where = append(where, "verdict = ?")
		args = append(args, int(*f.Verdict))
	}
	if !f.Since.IsZero() {
		where = append(where, "time >= ?")
		args = append(args, f.Since.UnixNano())
	}
	if !f.Until.IsZero() {
		where = append(where, "time < ?")
		args = append(args, f.Until.UnixNano())
	}

	query := `SELECT session_id, seq, time, tool, surface, verdict, rule, ask_approved, ask_latency_ns, abandoned, waited_ns, outcome, ref FROM tool_spans`
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	query += " ORDER BY session_id, seq"
	if f.Limit > 0 {
		query += " LIMIT ?"
		args = append(args, f.Limit)
	}

	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var spans []Span
	for rows.Next() {
		s, err := scanSpan(rows)
		if err != nil {
			return nil, err
		}
		spans = append(spans, s)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return spans, nil
}

// scanSpan decodes one tool_spans row, the inverse of the INSERT in
// Record column for column. A NULL rule is a nil Rule and anything else
// goes through ParseRule, so the value handed back is the one
// configuration wrote and not a struct assembled from parts.
func scanSpan(rows *sql.Rows) (Span, error) {
	var (
		s          Span
		unixNano   int64
		verdict    int
		rule       sql.NullString
		askAppr    sql.NullInt64
		askLatency sql.NullInt64
		abandoned  int
		waited     sql.NullInt64
		outcome    string
	)
	if err := rows.Scan(&s.SessionID, &s.Seq, &unixNano, &s.Tool, &s.Surface, &verdict, &rule,
		&askAppr, &askLatency, &abandoned, &waited, &outcome, &s.Ref); err != nil {
		return Span{}, err
	}
	s.Time = time.Unix(0, unixNano)

	s.Verdict = permissions.Verdict(verdict)
	switch s.Verdict {
	case permissions.VerdictDeny, permissions.VerdictAsk, permissions.VerdictAllow:
	default:
		return Span{}, fmt.Errorf("observability: span %s seq %d has unknown verdict %v", s.SessionID, s.Seq, s.Verdict)
	}

	if rule.Valid {
		parsed, err := permissions.ParseRule(rule.String)
		if err != nil {
			return Span{}, fmt.Errorf("observability: span %s seq %d has a rule that does not parse: %w", s.SessionID, s.Seq, err)
		}
		s.Rule = &parsed
	}

	switch {
	case askAppr.Valid != askLatency.Valid:
		return Span{}, fmt.Errorf("observability: span %s seq %d has half an ask outcome: approved %v, latency %v", s.SessionID, s.Seq, askAppr, askLatency)
	case askAppr.Valid:
		s.Ask = &AskOutcome{Approved: askAppr.Int64 != 0, Latency: time.Duration(askLatency.Int64)}
	}

	s.Abandoned = abandoned != 0
	if waited.Valid {
		s.Waited = time.Duration(waited.Int64)
	}

	s.Outcome = Outcome(outcome)
	switch s.Outcome {
	case "", OutcomeRan, OutcomeFailed, OutcomeTimedOut:
	default:
		return Span{}, fmt.Errorf("observability: span %s seq %d has unknown outcome %q", s.SessionID, s.Seq, s.Outcome)
	}
	return s, nil
}

// nowFunc is the clock Record uses to fill in a zero Time, replaceable in
// tests.
var nowFunc = time.Now

// Expire deletes every span recorded before the given time and returns
// how many it deleted. It is the age-based half of what keeps this store
// bounded, and it lives here rather than in whatever runs it because the
// table is this package's: a sweep that reached into tool_spans from
// outside would be a second owner of a schema that has one.
//
// What it costs is real and is the caller's to weigh. A span is the only
// record the permission advisor will ever have of the call it describes
// (see README.md), and the per-day rollup internal/engine/DESIGN.md pairs
// with span expiry does not exist yet, so a span deleted here is gone for
// good. That is why this takes a cutoff rather than a lifetime with a
// default: the choice to expire spans at all belongs to whoever holds the
// configuration, and nothing here makes it for them.
func (r *SQLiteRecorder) Expire(ctx context.Context, before time.Time) (int, error) {
	res, err := r.db.ExecContext(ctx, `DELETE FROM tool_spans WHERE time < ?`, before.UnixNano())
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	return int(n), nil
}
