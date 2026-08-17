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
