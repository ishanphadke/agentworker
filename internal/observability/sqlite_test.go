package observability

import (
	"context"
	"database/sql"
	"errors"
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
