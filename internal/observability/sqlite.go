package observability

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/sqlitestore"
	"github.com/ishanphadke/agentworker/internal/textlimit"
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
//
// error defaults to the empty string, which is what Span.Error holds for
// no error. node, attempt, duration_ns, entry and step are nullable
// instead, so a row written before them reads as "not recorded" rather
// than as a node named "", an attempt 0, a call that took no time, or seq
// 0. node, attempt, entry and step are written together or not at all.
var addedColumns = []sqlitestore.Column{
	{Name: "abandoned", Decl: "INTEGER NOT NULL DEFAULT 0"},
	{Name: "waited_ns", Decl: "INTEGER"},
	{Name: "outcome", Decl: "TEXT NOT NULL DEFAULT ''"},
	{Name: "ref", Decl: "TEXT NOT NULL DEFAULT ''"},
	{Name: "error", Decl: "TEXT NOT NULL DEFAULT ''"},
	{Name: "node", Decl: "TEXT"},
	{Name: "attempt", Decl: "INTEGER"},
	{Name: "duration_ns", Decl: "INTEGER"},
	{Name: "entry", Decl: "INTEGER"},
	{Name: "step", Decl: "INTEGER"},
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
	error          TEXT    NOT NULL DEFAULT '',
	node           TEXT,
	attempt        INTEGER,
	duration_ns    INTEGER,
	entry          INTEGER,
	step           INTEGER,
	PRIMARY KEY (session_id, seq)
);
`

// Record implements Recorder. Sequence assignment happens inside the same
// transaction as the insert, so two calls racing on one session cannot be
// handed the same Seq.
//
// An Error longer than MaxErrorBytes is cut to fit, and the stored copy
// returned holds the cut text, which is what a later read hands back.
func (r *SQLiteRecorder) Record(ctx context.Context, span Span) (Span, error) {
	if err := span.Validate(); err != nil {
		return Span{}, err
	}

	stored := span
	if stored.Time.IsZero() {
		stored.Time = nowFunc()
	}
	stored.Error = textlimit.Truncate(stored.Error)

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

	var node sql.NullString
	var attempt, entry, step sql.NullInt64
	if stored.Node != "" {
		node = sql.NullString{String: stored.Node, Valid: true}
		attempt = sql.NullInt64{Int64: int64(stored.Attempt), Valid: true}
		entry = sql.NullInt64{Int64: int64(stored.Entry), Valid: true}
		step = sql.NullInt64{Int64: int64(stored.Step), Valid: true}
	}
	// A call that ran has a duration even when it was too quick to
	// measure, so the column is set on every span with an Outcome, zero
	// included, and NULL on every span without one.
	var duration sql.NullInt64
	if stored.Outcome != "" {
		duration = sql.NullInt64{Int64: int64(stored.Duration), Valid: true}
	}

	if _, err := tx.ExecContext(ctx,
		`INSERT INTO tool_spans (session_id, seq, time, tool, surface, verdict, rule, ask_approved, ask_latency_ns, abandoned, waited_ns, outcome, ref, error, node, attempt, duration_ns, entry, step)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		stored.SessionID, stored.Seq, stored.Time.UnixNano(), stored.Tool, stored.Surface,
		int(stored.Verdict), rule, askApproved, askLatency, abandoned, waited, string(stored.Outcome), stored.Ref,
		stored.Error, node, attempt, duration, entry, step); err != nil {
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
// strictly, and the decoded span is then held to the rules Validate holds
// Record to, so a row Record would have refused is refused here with the
// row named: a value nothing wrote must not reach the advisor as fact.
// The one exemption is an allow that names its rule and records no
// outcome, which is what every allowed call written before the outcome
// column existed looks like. Refusing it would hide recorded history from
// the one reader this package exists for.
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

	query := `SELECT session_id, seq, time, tool, surface, verdict, rule, ask_approved, ask_latency_ns, abandoned, waited_ns, outcome, ref, error, node, attempt, duration_ns, entry, step FROM tool_spans`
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
//
// The integer columns are read as whatever SQLite holds rather than
// scanned straight into Go integers, since SQLite keeps any value in any
// column and database/sql would otherwise either fail the scan with an
// error naming no row or turn the text "1" into 1. A flag is 0 or 1, and
// anything else is a value no build wrote.
func scanSpan(rows *sql.Rows) (Span, error) {
	var (
		s          Span
		unixNano   any
		verdict    any
		rule       sql.NullString
		askAppr    any
		askLatency any
		abandoned  any
		waited     any
		outcome    string
		node       sql.NullString
		attempt    any
		duration   any
		entry      any
		step       any
	)
	if err := rows.Scan(&s.SessionID, &s.Seq, &unixNano, &s.Tool, &s.Surface, &verdict, &rule,
		&askAppr, &askLatency, &abandoned, &waited, &outcome, &s.Ref, &s.Error, &node, &attempt, &duration, &entry, &step); err != nil {
		return Span{}, err
	}
	refuse := func(format string, a ...any) error {
		return fmt.Errorf("observability: span %s seq %d "+format, append([]any{s.SessionID, s.Seq}, a...)...)
	}
	integer := func(column string, v any) (int64, bool, error) {
		switch t := v.(type) {
		case nil:
			return 0, false, nil
		case int64:
			return t, true, nil
		}
		return 0, false, refuse("has %s %v of type %T, which is not an integer", column, v, v)
	}
	flag := func(column string, v any) (bool, bool, error) {
		n, ok, err := integer(column, v)
		if err != nil || !ok {
			return false, ok, err
		}
		if n != 0 && n != 1 {
			return false, false, refuse("has %s %d, which is neither 0 nor 1", column, n)
		}
		return n == 1, true, nil
	}

	when, ok, err := integer("time", unixNano)
	if err != nil {
		return Span{}, err
	}
	if !ok {
		return Span{}, refuse("has no time")
	}
	s.Time = time.Unix(0, when)

	v, ok, err := integer("verdict", verdict)
	if err != nil {
		return Span{}, err
	}
	if !ok {
		return Span{}, refuse("has no verdict")
	}
	s.Verdict = permissions.Verdict(v)
	switch s.Verdict {
	case permissions.VerdictDeny, permissions.VerdictAsk, permissions.VerdictAllow:
	default:
		return Span{}, refuse("has unknown verdict %v", s.Verdict)
	}

	if rule.Valid {
		parsed, err := permissions.ParseRule(rule.String)
		if err != nil {
			return Span{}, refuse("has a rule that does not parse: %w", err)
		}
		s.Rule = &parsed
	}

	approved, approvedSet, err := flag("ask_approved", askAppr)
	if err != nil {
		return Span{}, err
	}
	latency, latencySet, err := integer("ask_latency_ns", askLatency)
	if err != nil {
		return Span{}, err
	}
	switch {
	case approvedSet != latencySet:
		return Span{}, refuse("has half an ask outcome: approved %v, latency %v", askAppr, askLatency)
	case approvedSet:
		s.Ask = &AskOutcome{Approved: approved, Latency: time.Duration(latency)}
	}

	s.Abandoned, ok, err = flag("abandoned", abandoned)
	if err != nil {
		return Span{}, err
	}
	if !ok {
		return Span{}, refuse("has no abandoned flag")
	}
	wait, waitSet, err := integer("waited_ns", waited)
	if err != nil {
		return Span{}, err
	}
	// Validate cannot tell a wait of zero from no wait, and the columns
	// can: Record writes waited_ns exactly when the ask was abandoned.
	switch {
	case waitSet && !s.Abandoned:
		return Span{}, refuse("records a wait but was not abandoned")
	case !waitSet && s.Abandoned:
		return Span{}, refuse("was abandoned but records no wait")
	}
	s.Waited = time.Duration(wait)

	s.Outcome = Outcome(outcome)
	switch s.Outcome {
	case "", OutcomeRan, OutcomeFailed, OutcomeTimedOut:
	default:
		return Span{}, refuse("has unknown outcome %q", s.Outcome)
	}

	if node.Valid {
		if node.String == "" {
			return Span{}, refuse("names an empty node")
		}
		s.Node = node.String
	}
	n, attemptSet, err := integer("attempt", attempt)
	if err != nil {
		return Span{}, err
	}
	e, entrySet, err := integer("entry", entry)
	if err != nil {
		return Span{}, err
	}
	st, stepSet, err := integer("step", step)
	if err != nil {
		return Span{}, err
	}
	// Record writes the four together or not at all, and Validate cannot
	// see a NULL: an entry or step of 0 is a real seq.
	if attemptSet != node.Valid || entrySet != node.Valid || stepSet != node.Valid {
		return Span{}, refuse("has node %v, attempt %v, entry %v, step %v, but they are written together or not at all", node.Valid, attemptSet, entrySet, stepSet)
	}
	s.Attempt, s.Entry, s.Step = int(n), int(e), int(st)
	d, durationSet, err := integer("duration_ns", duration)
	if err != nil {
		return Span{}, err
	}
	// Record sets duration_ns on every span with an outcome and on no
	// other, so a zero here is a measured instant, and Validate, which
	// cannot see the difference, needs the column read for it.
	if durationSet && s.Outcome == "" {
		return Span{}, refuse("records a duration, but nothing ran")
	}
	s.Duration = time.Duration(d)
	if len(s.Error) > MaxErrorBytes {
		return Span{}, refuse("has a %d-byte error, longer than the %d Record stores", len(s.Error), MaxErrorBytes)
	}

	if err := s.validate(true); err != nil {
		return Span{}, refuse("is not a span Record would write: %w", err)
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
