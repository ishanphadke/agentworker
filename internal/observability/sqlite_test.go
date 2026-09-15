package observability

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/permissions"
)

func openTestRecorder(t *testing.T) *SQLiteRecorder {
	t.Helper()
	r, err := OpenSQLiteRecorder(filepath.Join(t.TempDir(), "spans.db"))
	if err != nil {
		t.Fatalf("OpenSQLiteRecorder: %v", err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

func TestSQLiteRecorderAssignsSequencePerSession(t *testing.T) {
	r := openTestRecorder(t)
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		got, err := r.Record(ctx, Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictAllow})
		if err != nil {
			t.Fatalf("Record: %v", err)
		}
		if got.Seq != i {
			t.Fatalf("seq = %d, want %d: the recorder assigns these, not the caller", got.Seq, i)
		}
	}

	// A second session starts its own sequence rather than continuing
	// the first's, since "what did the agent try next" is scoped to one
	// session's history.
	got, err := r.Record(ctx, Span{SessionID: "s2", Tool: "shell", Verdict: permissions.VerdictAllow})
	if err != nil {
		t.Fatalf("Record: %v", err)
	}
	if got.Seq != 0 {
		t.Errorf("second session seq = %d, want 0", got.Seq)
	}
}

func TestSQLiteRecorderRejectsMalformedSpanAndWritesNothing(t *testing.T) {
	r := openTestRecorder(t)
	ctx := context.Background()

	if _, err := r.Record(ctx, Span{Tool: "shell", Verdict: permissions.VerdictAllow}); err == nil {
		t.Fatal("Record accepted a span with no session id")
	}

	var count int
	if err := r.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM tool_spans`).Scan(&count); err != nil {
		t.Fatalf("counting rows: %v", err)
	}
	if count != 0 {
		t.Errorf("a rejected span left %d rows behind, want 0", count)
	}
}

func TestSQLiteRecorderPersistsRuleAsCanonicalString(t *testing.T) {
	r := openTestRecorder(t)
	ctx := context.Background()

	rs, err := permissions.ParseRuleSet([]string{"shell(rm *)"}, nil, nil)
	if err != nil {
		t.Fatalf("ParseRuleSet: %v", err)
	}
	decision := permissions.Evaluate(rs, permissions.ToolCall{Tool: "shell", Surface: "rm -rf /tmp"})

	if _, err := r.Record(ctx, Span{
		SessionID: "s1",
		Tool:      "shell",
		Surface:   "rm -rf /tmp",
		Verdict:   decision.Verdict,
		Rule:      decision.Rule,
	}); err != nil {
		t.Fatalf("Record: %v", err)
	}

	var rule sql.NullString
	if err := r.db.QueryRowContext(ctx,
		`SELECT rule FROM tool_spans WHERE session_id = 's1' AND seq = 0`).Scan(&rule); err != nil {
		t.Fatalf("reading back rule: %v", err)
	}
	if !rule.Valid || rule.String != "shell(rm *)" {
		t.Errorf("stored rule = %v, want %q", rule, "shell(rm *)")
	}
}

func TestSQLiteRecorderStoresNilRuleAsNull(t *testing.T) {
	r := openTestRecorder(t)
	ctx := context.Background()

	// The default-ask case: no configured rule matched, so Decision.Rule
	// (and the span's Rule) is nil.
	decision := permissions.Evaluate(permissions.RuleSet{}, permissions.ToolCall{Tool: "shell", Surface: "ls"})

	if _, err := r.Record(ctx, Span{
		SessionID: "s1",
		Tool:      "shell",
		Verdict:   decision.Verdict,
		Rule:      decision.Rule,
		Ask:       &AskOutcome{Approved: true, Latency: time.Second},
	}); err != nil {
		t.Fatalf("Record: %v", err)
	}

	var rule sql.NullString
	if err := r.db.QueryRowContext(ctx,
		`SELECT rule FROM tool_spans WHERE session_id = 's1' AND seq = 0`).Scan(&rule); err != nil {
		t.Fatalf("reading back rule: %v", err)
	}
	if rule.Valid {
		t.Errorf("stored rule = %q, want NULL for a default decision with no matching rule", rule.String)
	}
}

func TestSQLiteRecorderPersistsAskOutcome(t *testing.T) {
	r := openTestRecorder(t)
	ctx := context.Background()

	if _, err := r.Record(ctx, Span{
		SessionID: "s1",
		Tool:      "shell",
		Verdict:   permissions.VerdictAsk,
		Ask:       &AskOutcome{Approved: false, Latency: 42 * time.Second},
	}); err != nil {
		t.Fatalf("Record: %v", err)
	}

	var approved sql.NullInt64
	var latencyNS sql.NullInt64
	if err := r.db.QueryRowContext(ctx,
		`SELECT ask_approved, ask_latency_ns FROM tool_spans WHERE session_id = 's1' AND seq = 0`,
	).Scan(&approved, &latencyNS); err != nil {
		t.Fatalf("reading back ask outcome: %v", err)
	}
	if !approved.Valid || approved.Int64 != 0 {
		t.Errorf("ask_approved = %v, want 0 (false)", approved)
	}
	if !latencyNS.Valid || time.Duration(latencyNS.Int64) != 42*time.Second {
		t.Errorf("ask_latency_ns = %v, want 42s", latencyNS)
	}
}

func TestSQLiteRecorderFillsInTimeWhenZero(t *testing.T) {
	r := openTestRecorder(t)
	ctx := context.Background()

	fixed := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	orig := nowFunc
	nowFunc = func() time.Time { return fixed }
	defer func() { nowFunc = orig }()

	got, err := r.Record(ctx, Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictAllow})
	if err != nil {
		t.Fatalf("Record: %v", err)
	}
	if !got.Time.Equal(fixed) {
		t.Errorf("Time = %v, want %v", got.Time, fixed)
	}
}

func TestSQLiteRecorderPreservesExplicitTime(t *testing.T) {
	r := openTestRecorder(t)
	ctx := context.Background()

	explicit := time.Date(2020, 5, 6, 7, 8, 9, 0, time.UTC)
	got, err := r.Record(ctx, Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictAllow, Time: explicit})
	if err != nil {
		t.Fatalf("Record: %v", err)
	}
	if !got.Time.Equal(explicit) {
		t.Errorf("Time = %v, want the explicit %v preserved", got.Time, explicit)
	}
}

func TestSQLiteRecorderPersistsAbandonedAsk(t *testing.T) {
	r := openTestRecorder(t)
	ctx := context.Background()

	// The tool-call case: a permission ask that timed out. Tool is still
	// known here, since a tool call did trigger the ask, only nobody
	// answered it in time.
	if _, err := r.Record(ctx, Span{
		SessionID: "s1",
		Tool:      "shell",
		Verdict:   permissions.VerdictAsk,
		Abandoned: true,
		Waited:    90 * time.Minute,
	}); err != nil {
		t.Fatalf("Record: %v", err)
	}

	var abandoned int
	var waitedNS sql.NullInt64
	var askApproved, askLatency sql.NullInt64
	var tool string
	if err := r.db.QueryRowContext(ctx,
		`SELECT tool, abandoned, waited_ns, ask_approved, ask_latency_ns FROM tool_spans WHERE session_id = 's1' AND seq = 0`,
	).Scan(&tool, &abandoned, &waitedNS, &askApproved, &askLatency); err != nil {
		t.Fatalf("reading back abandoned ask: %v", err)
	}
	if tool != "shell" {
		t.Errorf("tool = %q, want %q", tool, "shell")
	}
	if abandoned != 1 {
		t.Errorf("abandoned = %d, want 1", abandoned)
	}
	if !waitedNS.Valid || time.Duration(waitedNS.Int64) != 90*time.Minute {
		t.Errorf("waited_ns = %v, want 90m", waitedNS)
	}
	if askApproved.Valid || askLatency.Valid {
		t.Errorf("ask_approved = %v, ask_latency_ns = %v, want both NULL for an abandoned ask", askApproved, askLatency)
	}
}

// TestSQLiteRecorderPersistsAbandonedApprovalNodeWithNoTool locks the other
// half of ExpireApprovals's two cases: an authored human review node timed
// out, so there was never a tool call, a Surface, or a permissions.Decision
// behind the ask in the first place.
func TestSQLiteRecorderPersistsAbandonedApprovalNodeWithNoTool(t *testing.T) {
	r := openTestRecorder(t)
	ctx := context.Background()

	if _, err := r.Record(ctx, Span{
		SessionID: "s1",
		Verdict:   permissions.VerdictAsk,
		Abandoned: true,
		Waited:    3 * 24 * time.Hour,
	}); err != nil {
		t.Fatalf("Record: %v", err)
	}

	var tool, surface string
	var abandoned int
	var waitedNS sql.NullInt64
	if err := r.db.QueryRowContext(ctx,
		`SELECT tool, surface, abandoned, waited_ns FROM tool_spans WHERE session_id = 's1' AND seq = 0`,
	).Scan(&tool, &surface, &abandoned, &waitedNS); err != nil {
		t.Fatalf("reading back abandoned approval node: %v", err)
	}
	if tool != "" || surface != "" {
		t.Errorf("tool = %q, surface = %q, want both empty: no tool call happened", tool, surface)
	}
	if abandoned != 1 {
		t.Errorf("abandoned = %d, want 1", abandoned)
	}
	if !waitedNS.Valid || time.Duration(waitedNS.Int64) != 72*time.Hour {
		t.Errorf("waited_ns = %v, want 72h", waitedNS)
	}
}

// The answered half of the same human review node: a person decided,
// so Ask is set, and there was still never a tool call, a Surface, or a
// permissions.Decision behind it.
func TestSQLiteRecorderPersistsAnsweredApprovalNodeWithNoTool(t *testing.T) {
	r := openTestRecorder(t)
	ctx := context.Background()

	if _, err := r.Record(ctx, Span{
		SessionID: "s1",
		Verdict:   permissions.VerdictAsk,
		Ask:       &AskOutcome{Approved: true, Latency: 36 * time.Hour},
	}); err != nil {
		t.Fatalf("Record: %v", err)
	}

	var tool, surface string
	var abandoned int
	var approved, latencyNS, waitedNS sql.NullInt64
	if err := r.db.QueryRowContext(ctx,
		`SELECT tool, surface, abandoned, ask_approved, ask_latency_ns, waited_ns FROM tool_spans WHERE session_id = 's1' AND seq = 0`,
	).Scan(&tool, &surface, &abandoned, &approved, &latencyNS, &waitedNS); err != nil {
		t.Fatalf("reading back answered approval node: %v", err)
	}
	if tool != "" || surface != "" {
		t.Errorf("tool = %q, surface = %q, want both empty: no tool call happened", tool, surface)
	}
	if abandoned != 0 || waitedNS.Valid {
		t.Errorf("abandoned = %d, waited_ns = %v, want an answered ask to carry neither", abandoned, waitedNS)
	}
	if !approved.Valid || approved.Int64 != 1 {
		t.Errorf("ask_approved = %v, want 1", approved)
	}
	if !latencyNS.Valid || time.Duration(latencyNS.Int64) != 36*time.Hour {
		t.Errorf("ask_latency_ns = %v, want 36h", latencyNS)
	}
}

// preAbandonedSchema is the table as it shipped before Abandoned and
// Waited existed, kept verbatim so the migration is tested against the
// thing that is actually on disk rather than against a re-creation of the
// current schema.
const preAbandonedSchema = `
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
	PRIMARY KEY (session_id, seq)
);
`

func openPreAbandonedDB(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "spans.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("opening a pre-abandoned database: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(preAbandonedSchema); err != nil {
		t.Fatalf("creating the pre-abandoned schema: %v", err)
	}
	return path
}

// A database written before Abandoned and Waited existed has to keep
// working. CREATE TABLE IF NOT EXISTS does nothing to a table that is
// already there, so without a migration the new columns are simply absent
// and every later Record fails on a store that opened without complaint.
func TestSQLiteRecorderMigratesADatabaseWrittenBeforeAbandonedExisted(t *testing.T) {
	path := openPreAbandonedDB(t)
	ctx := context.Background()

	old, err := OpenSQLiteRecorder(path)
	if err != nil {
		t.Fatalf("OpenSQLiteRecorder on an older database: %v", err)
	}
	defer old.Close()

	if _, err := old.Record(ctx, Span{
		SessionID: "s1",
		Tool:      "shell",
		Surface:   "rm -rf /tmp",
		Verdict:   permissions.VerdictAsk,
		Abandoned: true,
		Waited:    90 * time.Minute,
	}); err != nil {
		t.Fatalf("Record into a migrated database: %v", err)
	}

	var abandoned int
	var waitedNS sql.NullInt64
	if err := old.db.QueryRowContext(ctx,
		`SELECT abandoned, waited_ns FROM tool_spans WHERE session_id = 's1' AND seq = 0`,
	).Scan(&abandoned, &waitedNS); err != nil {
		t.Fatalf("reading back the migrated columns: %v", err)
	}
	if abandoned != 1 {
		t.Errorf("abandoned = %d, want 1", abandoned)
	}
	if !waitedNS.Valid || time.Duration(waitedNS.Int64) != 90*time.Minute {
		t.Errorf("waited_ns = %v, want 90m", waitedNS)
	}
}

// Migrating an older database and creating a fresh one have to arrive at
// the same table, or the two agree until the first query that depends on a
// column's type or default.
func TestSQLiteRecorderMigratedSchemaMatchesAFreshOne(t *testing.T) {
	migrated, err := OpenSQLiteRecorder(openPreAbandonedDB(t))
	if err != nil {
		t.Fatalf("OpenSQLiteRecorder on an older database: %v", err)
	}
	defer migrated.Close()

	fresh := openTestRecorder(t)

	want := describeToolSpans(t, fresh)
	got := describeToolSpans(t, migrated)
	if len(got) != len(want) {
		t.Fatalf("migrated table has %d columns, fresh has %d:\n%v\n%v", len(got), len(want), got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("column %d: migrated %q, fresh %q", i, got[i], want[i])
		}
	}
}

// describeToolSpans renders each column of tool_spans as name/type/not
// null/default/primary key, which is everything a later query can depend
// on.
func describeToolSpans(t *testing.T, r *SQLiteRecorder) []string {
	t.Helper()
	rows, err := r.db.Query(`PRAGMA table_info(tool_spans)`)
	if err != nil {
		t.Fatalf("table_info: %v", err)
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		var (
			cid, notNull, pk int
			name, ctype      string
			dflt             any
		)
		if err := rows.Scan(&cid, &name, &ctype, &notNull, &dflt, &pk); err != nil {
			t.Fatalf("scanning table_info: %v", err)
		}
		out = append(out, fmt.Sprintf("%s %s notnull=%d default=%v pk=%d", name, ctype, notNull, dflt, pk))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("table_info: %v", err)
	}
	return out
}

// An allowed call that hung and one that worked used to leave the same
// row. The outcome is what tells them apart, and it is what the advisor
// reads to tell a rule that allows a tool that hangs from one that
// allows a tool that works.
func TestSQLiteRecorderPersistsOutcome(t *testing.T) {
	r := openTestRecorder(t)
	ctx := context.Background()

	rs, err := permissions.ParseRuleSet(nil, nil, []string{"shell(ls*)"})
	if err != nil {
		t.Fatalf("ParseRuleSet: %v", err)
	}
	decision := permissions.Evaluate(rs, permissions.ToolCall{Tool: "shell", Surface: "ls /"})
	if decision.Verdict != permissions.VerdictAllow || decision.Rule == nil {
		t.Fatalf("decision = %+v, want an allow naming its rule", decision)
	}

	for _, outcome := range []Outcome{OutcomeRan, OutcomeFailed, OutcomeTimedOut} {
		if _, err := r.Record(ctx, Span{
			SessionID: "s1",
			Tool:      "shell",
			Surface:   "ls /",
			Verdict:   decision.Verdict,
			Rule:      decision.Rule,
			Outcome:   outcome,
		}); err != nil {
			t.Fatalf("Record(%s): %v", outcome, err)
		}
	}

	rows, err := r.db.QueryContext(ctx, `SELECT outcome, verdict, rule FROM tool_spans WHERE session_id = 's1' ORDER BY seq`)
	if err != nil {
		t.Fatalf("reading back outcomes: %v", err)
	}
	defer rows.Close()
	want := []string{"ran", "failed", "timed_out"}
	var got []string
	for rows.Next() {
		var outcome, rule string
		var verdict int
		if err := rows.Scan(&outcome, &verdict, &rule); err != nil {
			t.Fatalf("scanning: %v", err)
		}
		// The verdict and the rule are untouched by what followed: the
		// allowing rule is still recorded as having allowed the call.
		if permissions.Verdict(verdict) != permissions.VerdictAllow || rule != "shell(ls*)" {
			t.Errorf("outcome %s stored with verdict=%v rule=%q, want allow by shell(ls*)", outcome, permissions.Verdict(verdict), rule)
		}
		got = append(got, outcome)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("reading back outcomes: %v", err)
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("stored outcomes = %v, want %v", got, want)
	}
}

// The runner's read is the one span whose subject is versioned, and the
// version is what makes the delivered prompt recoverable: the trace has
// to hold it, not only the fact that a read happened.
func TestSQLiteRecorderPersistsRef(t *testing.T) {
	r := openTestRecorder(t)
	ctx := context.Background()

	const commit = "r4r4hb4o5f7h3h9bd6ii9oiku27d4p2m"
	if _, err := r.Record(ctx, Span{
		SessionID: "s1",
		Tool:      "system_prompt",
		Verdict:   permissions.VerdictAllow,
		Ref:       commit,
	}); err != nil {
		t.Fatalf("Record: %v", err)
	}

	var ref, surface string
	var rule sql.NullString
	if err := r.db.QueryRowContext(ctx,
		`SELECT ref, surface, rule FROM tool_spans WHERE session_id = 's1' AND seq = 0`).Scan(&ref, &surface, &rule); err != nil {
		t.Fatalf("reading back ref: %v", err)
	}
	if ref != commit {
		t.Errorf("ref = %q, want %q", ref, commit)
	}
	// The commit went in its own column. Surface stays what it is
	// documented to be, and nothing was matched here.
	if surface != "" || rule.Valid {
		t.Errorf("surface = %q, rule = %v, want both empty on a runner read", surface, rule)
	}
}

// preOutcomeSchema is the table as it shipped with Abandoned and Waited
// but before Outcome and Ref, kept verbatim for the same reason
// preAbandonedSchema is.
const preOutcomeSchema = `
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

// openDBWith creates a span database holding schema and nothing else, so
// a migration can be tested against the shape an older build left.
func openDBWith(t *testing.T, schema string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "spans.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("opening an older database: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(schema); err != nil {
		t.Fatalf("creating the older schema: %v", err)
	}
	return path
}

func TestSQLiteRecorderMigratesADatabaseWrittenBeforeOutcomeExisted(t *testing.T) {
	path := openDBWith(t, preOutcomeSchema)
	ctx := context.Background()

	old, err := OpenSQLiteRecorder(path)
	if err != nil {
		t.Fatalf("OpenSQLiteRecorder on an older database: %v", err)
	}
	defer old.Close()

	if _, err := old.Record(ctx, Span{
		SessionID: "s1",
		Tool:      "shell",
		Surface:   "ls",
		Verdict:   permissions.VerdictAllow,
		Rule:      &permissions.Rule{Tool: "shell", Pattern: "ls"},
		Outcome:   OutcomeTimedOut,
	}); err != nil {
		t.Fatalf("Record into a migrated database: %v", err)
	}

	if _, err := old.Record(ctx, Span{
		SessionID: "s1",
		Tool:      "system_prompt",
		Verdict:   permissions.VerdictAllow,
		Ref:       "r4r4hb4o5f7h3h9bd6ii9oiku27d4p2m",
	}); err != nil {
		t.Fatalf("Record a runner read into a migrated database: %v", err)
	}

	var outcome, ref string
	if err := old.db.QueryRowContext(ctx,
		`SELECT outcome, ref FROM tool_spans WHERE session_id = 's1' AND seq = 0`).Scan(&outcome, &ref); err != nil {
		t.Fatalf("reading back the migrated columns: %v", err)
	}
	if outcome != "timed_out" || ref != "" {
		t.Errorf("dispatched call: outcome = %q, ref = %q, want timed_out and no ref", outcome, ref)
	}
	if err := old.db.QueryRowContext(ctx,
		`SELECT outcome, ref FROM tool_spans WHERE session_id = 's1' AND seq = 1`).Scan(&outcome, &ref); err != nil {
		t.Fatalf("reading back the migrated columns: %v", err)
	}
	if outcome != "" || ref != "r4r4hb4o5f7h3h9bd6ii9oiku27d4p2m" {
		t.Errorf("runner read: outcome = %q, ref = %q, want no outcome and the commit", outcome, ref)
	}

	fresh := openTestRecorder(t)
	want := describeToolSpans(t, fresh)
	got := describeToolSpans(t, old)
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("migrated table differs from a fresh one:\n%v\n%v", got, want)
	}
}

func TestSQLiteRecorderRejectsAbandonedAskCarryingAnAnsweredOutcome(t *testing.T) {
	r := openTestRecorder(t)
	ctx := context.Background()

	if _, err := r.Record(ctx, Span{
		SessionID: "s1",
		Tool:      "shell",
		Verdict:   permissions.VerdictAsk,
		Abandoned: true,
		Ask:       &AskOutcome{Approved: true, Latency: time.Second},
	}); err == nil {
		t.Fatal("Record accepted a span marked abandoned that also carried an answered outcome")
	}

	var count int
	if err := r.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM tool_spans`).Scan(&count); err != nil {
		t.Fatalf("counting rows: %v", err)
	}
	if count != 0 {
		t.Errorf("a rejected span left %d rows behind, want 0", count)
	}
}

// Dispatch has several tool calls in flight on one session at once, so
// Record is called concurrently on it. Every one of those calls has to
// leave a row: a writer that loses the race has to wait its turn rather
// than fail, since a span dropped here is invisible to the advisor
// forever.
func TestSQLiteRecorderIsConcurrencySafeOnOneSession(t *testing.T) {
	r := openTestRecorder(t)
	ctx := context.Background()

	const writers, each = 8, 20
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				if _, err := r.Record(ctx, Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictAllow}); err != nil {
					t.Errorf("Record: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()

	rows, err := r.db.QueryContext(ctx, `SELECT seq FROM tool_spans WHERE session_id = 's1' ORDER BY seq`)
	if err != nil {
		t.Fatalf("reading back sequence numbers: %v", err)
	}
	defer rows.Close()

	var got []int
	for rows.Next() {
		var seq int
		if err := rows.Scan(&seq); err != nil {
			t.Fatalf("scanning seq: %v", err)
		}
		got = append(got, seq)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("reading back sequence numbers: %v", err)
	}

	if len(got) != writers*each {
		t.Fatalf("stored %d spans, want %d", len(got), writers*each)
	}
	for i, seq := range got {
		if seq != i {
			t.Fatalf("span %d has seq %d, so numbering raced", i, seq)
		}
	}
}

func TestSQLiteRecorderHonoursContextCancellation(t *testing.T) {
	r := openTestRecorder(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := r.Record(ctx, Span{SessionID: "s1", Tool: "shell", Verdict: permissions.VerdictAllow}); !errors.Is(err, context.Canceled) {
		t.Errorf("Record err = %v, want context.Canceled", err)
	}
}

func TestSQLiteRecorderImplementsRecorder(t *testing.T) {
	var _ Recorder = (*SQLiteRecorder)(nil)
}

// Dispatch traces every tool call, and a daemon dispatches for several
// agents at once, so concurrent Record calls on one store are the ordinary
// case rather than an edge. Record reads MAX(seq) before it inserts, which
// starts its transaction as a reader that cannot upgrade once another
// writer has committed. That is SQLITE_BUSY_SNAPSHOT, which busy_timeout
// does not wait out, and the pragmas are per-connection anyway, so a
// second pooled connection would have had none.
//
// A dropped span is permanent blindness for the permission advisor, which
// is the one thing this package's README says must not happen, so this
// asserts every span lands rather than most of them.
func TestSQLiteRecorderRecordsConcurrentlyWithoutDroppingSpans(t *testing.T) {
	r := openTestRecorder(t)

	const writers, each = 8, 20
	var wg sync.WaitGroup
	errs := make(chan error, writers*each)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < each; i++ {
				if _, err := r.Record(context.Background(), Span{
					SessionID: "s1",
					Tool:      fmt.Sprintf("tool-%d-%d", w, i),
					Verdict:   permissions.VerdictAllow,
				}); err != nil {
					errs <- err
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)

	if err, ok := <-errs; ok {
		t.Fatalf("a concurrent Record failed: %v", err)
	}

	var stored int
	if err := r.db.QueryRow(`SELECT COUNT(*) FROM tool_spans WHERE session_id = 's1'`).Scan(&stored); err != nil {
		t.Fatalf("counting spans: %v", err)
	}
	if stored != writers*each {
		t.Errorf("stored %d spans, want %d", stored, writers*each)
	}

	var distinct int
	if err := r.db.QueryRow(`SELECT COUNT(DISTINCT seq) FROM tool_spans WHERE session_id = 's1'`).Scan(&distinct); err != nil {
		t.Fatalf("counting sequence numbers: %v", err)
	}
	if distinct != stored {
		t.Errorf("%d spans share %d sequence numbers, want one each", stored, distinct)
	}
}
