package observability

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/permissions"
)

// recordAt writes one deny span stamped with an explicit time, so age can
// be asserted without waiting.
func recordAt(t *testing.T, r *SQLiteRecorder, session string, at time.Time) {
	t.Helper()
	if _, err := r.Record(context.Background(), Span{
		SessionID: session,
		Time:      at,
		Tool:      "shell",
		Surface:   "rm -rf /",
		Verdict:   permissions.VerdictDeny,
	}); err != nil {
		t.Fatalf("Record(%s): %v", session, err)
	}
}

// sessionsLeft reads back which sessions still have spans, in id order,
// which is the only view of what Expire kept.
func sessionsLeft(t *testing.T, r *SQLiteRecorder) []string {
	t.Helper()
	rows, err := r.db.Query(`SELECT DISTINCT session_id FROM tool_spans ORDER BY session_id`)
	if err != nil {
		t.Fatalf("reading sessions: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scanning: %v", err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("reading sessions: %v", err)
	}
	return out
}

// Expire removes exactly the spans older than the cutoff: three from ten
// days ago go, two from an hour ago stay, and a second sweep at the same
// cutoff finds nothing left to do.
func TestSQLiteRecorderExpireDeletesOnlySpansBeforeTheCutoff(t *testing.T) {
	r := openTestRecorder(t)
	ctx := context.Background()
	now := time.Now()

	for _, s := range []string{"old-a", "old-b", "old-c"} {
		recordAt(t, r, s, now.Add(-10*24*time.Hour))
	}
	recordAt(t, r, "fresh-a", now.Add(-time.Hour))
	recordAt(t, r, "fresh-b", now.Add(-time.Minute))

	n, err := r.Expire(ctx, now.Add(-7*24*time.Hour))
	if err != nil {
		t.Fatalf("Expire: %v", err)
	}
	if n != 3 {
		t.Errorf("Expire deleted %d spans, want the 3 ten-day-old ones", n)
	}
	if got := sessionsLeft(t, r); !reflect.DeepEqual(got, []string{"fresh-a", "fresh-b"}) {
		t.Errorf("sessions left = %v, want only the fresh ones", got)
	}

	again, err := r.Expire(ctx, now.Add(-7*24*time.Hour))
	if err != nil {
		t.Fatalf("second Expire: %v", err)
	}
	if again != 0 {
		t.Errorf("a second sweep at the same cutoff deleted %d spans, want 0", again)
	}
}

// The cutoff is exclusive: a span recorded at exactly that instant is not
// yet older than it and stays.
func TestSQLiteRecorderExpireKeepsASpanAtTheCutoff(t *testing.T) {
	r := openTestRecorder(t)
	cutoff := time.Now().Add(-time.Hour)

	recordAt(t, r, "at", cutoff)
	recordAt(t, r, "before", cutoff.Add(-time.Nanosecond))

	n, err := r.Expire(context.Background(), cutoff)
	if err != nil {
		t.Fatalf("Expire: %v", err)
	}
	if n != 1 {
		t.Errorf("Expire deleted %d spans, want only the one strictly before the cutoff", n)
	}
	if got := sessionsLeft(t, r); !reflect.DeepEqual(got, []string{"at"}) {
		t.Errorf("sessions left = %v, want the span at the cutoff kept", got)
	}
}
