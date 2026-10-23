package observability

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/sqlitestore"
	"github.com/ishanphadke/agentworker/internal/textlimit"
)

// v010Schema is tool_spans exactly as v0.1.0 shipped it, before error,
// node, attempt and duration_ns. The span database the studiobot trial
// left behind has this shape and is kept as evidence, so it has to keep
// opening and reading.
const v010Schema = `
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

// A database written by v0.1.0 opens with this build, every row it holds
// reads back as written with the new fields unset, and Record then writes
// the new fields into it. The rows are the shapes v0.1.0's dispatcher,
// runner and expiry sweep wrote, inserted with v0.1.0's own INSERT.
func TestSQLiteRecorderReadsADatabaseWrittenByV010(t *testing.T) {
	path := openDBWith(t, v010Schema)
	db, err := sqlitestore.Open(path)
	if err != nil {
		t.Fatalf("sqlitestore.Open: %v", err)
	}
	base := time.Date(2026, 10, 10, 12, 0, 0, 0, time.UTC)
	allow := &permissions.Rule{Tool: "write_file", Pattern: "*"}
	ask := &permissions.Rule{Tool: "start_process", Pattern: "npm *"}
	want := []Span{
		{Tool: "write_file", Surface: "src/App.jsx", Verdict: permissions.VerdictAllow, Rule: allow, Outcome: OutcomeRan},
		{Tool: "write_file", Surface: "DESIGN.md", Verdict: permissions.VerdictAllow, Rule: allow, Outcome: OutcomeFailed},
		{Tool: "start_process", Surface: "npm run build", Verdict: permissions.VerdictAllow, Rule: allow, Outcome: OutcomeTimedOut},
		{Tool: "start_process", Surface: "npm install", Verdict: permissions.VerdictAsk, Rule: ask, Ask: &AskOutcome{Approved: true, Latency: 40 * time.Second}},
		{Tool: "kill_process", Surface: "1234", Verdict: permissions.VerdictDeny},
		{Verdict: permissions.VerdictAsk, Abandoned: true, Waited: 72 * time.Hour},
		{Tool: "system_prompt", Verdict: permissions.VerdictAllow, Ref: "r4r4hb4o5f7h3h9bd6ii9oiku27d4p2m"},
	}
	for i := range want {
		s := &want[i]
		s.SessionID, s.Seq, s.Time = "trial", i, base.Add(time.Duration(i)*time.Second)
		var rule any
		if s.Rule != nil {
			rule = s.Rule.String()
		}
		var approved, latency, waited any
		if s.Ask != nil {
			approved, latency = 0, int64(s.Ask.Latency)
			if s.Ask.Approved {
				approved = 1
			}
		}
		abandoned := 0
		if s.Abandoned {
			abandoned, waited = 1, int64(s.Waited)
		}
		if _, err := db.Exec(
			`INSERT INTO tool_spans (session_id, seq, time, tool, surface, verdict, rule, ask_approved, ask_latency_ns, abandoned, waited_ns, outcome, ref)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			s.SessionID, s.Seq, s.Time.UnixNano(), s.Tool, s.Surface, int(s.Verdict), rule, approved, latency, abandoned, waited, string(s.Outcome), s.Ref); err != nil {
			t.Fatalf("writing a v0.1.0 row: %v", err)
		}
	}
	db.Close()

	r, err := OpenSQLiteRecorder(path)
	if err != nil {
		t.Fatalf("OpenSQLiteRecorder on a v0.1.0 database: %v", err)
	}
	defer r.Close()
	ctx := context.Background()

	got, err := r.Spans(ctx, Filter{})
	if err != nil {
		t.Fatalf("Spans over a v0.1.0 database: %v", err)
	}
	if len(got) != len(want) {
		t.Fatalf("Spans returned %d spans, want %d", len(got), len(want))
	}
	for i := range want {
		for _, d := range diffSpan(want[i], got[i]) {
			t.Errorf("seq %d: %s", i, d)
		}
	}

	stored, err := r.Record(ctx, Span{SessionID: "trial", Tool: "write_file", Surface: "x", Verdict: permissions.VerdictAllow, Rule: allow,
		Outcome: OutcomeFailed, Error: "boom", Node: "design", Attempt: 2, Entry: 3, Step: 5, Duration: time.Second})
	if err != nil {
		t.Fatalf("Record into a migrated v0.1.0 database: %v", err)
	}
	after, err := r.Spans(ctx, Filter{SessionID: "trial"})
	if err != nil {
		t.Fatalf("Spans after Record: %v", err)
	}
	for _, d := range diffSpan(stored, after[len(after)-1]) {
		t.Error(d)
	}
}

// The new fields round-trip through Record and Spans on every span shape
// that may carry them.
func TestSQLiteRecorderRoundTripsWhereACallFailed(t *testing.T) {
	r := openTestRecorder(t)
	ctx := context.Background()
	rule := &permissions.Rule{Tool: "write_file", Pattern: "*"}
	cases := []Span{
		{Tool: "write_file", Surface: "a", Verdict: permissions.VerdictAllow, Rule: rule, Outcome: OutcomeFailed, Error: "Retry with an explicit mode", Node: "design", Attempt: 1, Entry: 0, Step: 0, Duration: 1500 * time.Millisecond},
		{Tool: "write_file", Surface: "a", Verdict: permissions.VerdictAllow, Rule: rule, Outcome: OutcomeTimedOut, Error: "timed out after 30s", Node: "design", Attempt: 2, Entry: 0, Step: 4, Duration: 30 * time.Second},
		{Tool: "write_file", Surface: "a", Verdict: permissions.VerdictAllow, Rule: rule, Outcome: OutcomeRan, Node: "design", Attempt: 3, Entry: 7, Step: 9},
		{Tool: "write_file", Surface: "a", Verdict: permissions.VerdictAllow, Rule: rule, Outcome: OutcomeFailed},
		{Tool: "write_file", Surface: "a", Verdict: permissions.VerdictDeny, Rule: rule, Node: "review", Attempt: 1, Entry: 2, Step: 2},
		{Tool: "write_file", Surface: "a", Verdict: permissions.VerdictAsk, Ask: &AskOutcome{Approved: true, Latency: time.Second}, Node: "review", Attempt: 1, Entry: 2, Step: 3},
		{Tool: "write_file", Surface: "a", Verdict: permissions.VerdictAsk, Ask: &AskOutcome{Approved: true, Latency: time.Second}, Outcome: OutcomeFailed, Error: "disk full", Duration: time.Millisecond},
		{Tool: "write_file", Surface: "a", Verdict: permissions.VerdictAsk, Ask: &AskOutcome{Approved: true, Latency: time.Second}, Outcome: OutcomeRan, Duration: 0},
	}
	for i := range cases {
		cases[i].SessionID = "s"
		stored, err := r.Record(ctx, cases[i])
		if err != nil {
			t.Fatalf("case %d: Record: %v", i, err)
		}
		cases[i] = stored
	}
	got, err := r.Spans(ctx, Filter{SessionID: "s"})
	if err != nil {
		t.Fatalf("Spans: %v", err)
	}
	for i := range cases {
		for _, d := range diffSpan(cases[i], got[i]) {
			t.Errorf("case %d: %s", i, d)
		}
	}
}

// A server's error is cut to MaxErrorBytes, at a rune boundary, with a
// marker saying so, and the cut copy is what comes back on read.
func TestSQLiteRecorderTruncatesALongError(t *testing.T) {
	r := openTestRecorder(t)
	ctx := context.Background()
	// One byte and then two-byte runes, so the cut point lands inside a
	// rune and the cut has to back off to keep it whole.
	long := "x" + strings.Repeat("é", MaxErrorBytes)
	stored, err := r.Record(ctx, Span{SessionID: "s", Tool: "t", Verdict: permissions.VerdictAllow,
		Rule: &permissions.Rule{Tool: "t"}, Outcome: OutcomeFailed, Error: long})
	if err != nil {
		t.Fatalf("Record: %v", err)
	}
	if len(stored.Error) > MaxErrorBytes {
		t.Errorf("stored error is %d bytes, over the %d limit", len(stored.Error), MaxErrorBytes)
	}
	if len(stored.Error) < MaxErrorBytes-utf8.UTFMax {
		t.Errorf("stored error is %d bytes, cut further than a rune boundary needs", len(stored.Error))
	}
	if !utf8.ValidString(stored.Error) || !strings.HasSuffix(stored.Error, textlimit.Marker) || !strings.HasPrefix(long, strings.TrimSuffix(stored.Error, textlimit.Marker)) {
		t.Errorf("stored error %q is not a valid, marked prefix of the original", stored.Error)
	}
	got, err := r.Spans(ctx, Filter{})
	if err != nil {
		t.Fatalf("Spans: %v", err)
	}
	if got[0].Error != stored.Error {
		t.Errorf("read back a %d-byte error, want the %d-byte stored one", len(got[0].Error), len(stored.Error))
	}

	exact := strings.Repeat("x", MaxErrorBytes)
	if s, err := r.Record(ctx, Span{SessionID: "s", Tool: "t", Verdict: permissions.VerdictAllow,
		Rule: &permissions.Rule{Tool: "t"}, Outcome: OutcomeFailed, Error: exact}); err != nil || s.Error != exact {
		t.Errorf("an error of exactly MaxErrorBytes came back changed (err %v)", err)
	}
}

// Validate refuses every span the reader would refuse, the new fields'
// rules included, and Record writes none of them.
func TestSpanValidateRefusesWhatTheReaderRefuses(t *testing.T) {
	rule := &permissions.Rule{Tool: "shell", Pattern: "ls"}
	ok := Span{SessionID: "s", Tool: "shell", Surface: "ls", Verdict: permissions.VerdictAllow, Rule: rule, Outcome: OutcomeFailed}
	cases := []struct {
		name string
		edit func(*Span)
	}{
		{"zero-valued rule", func(s *Span) { s.Rule = &permissions.Rule{} }},
		{"rule with a colon in its tool name", func(s *Span) { s.Rule = &permissions.Rule{Tool: "http:get"} }},
		{"rule with a slash in its tool name", func(s *Span) { s.Rule = &permissions.Rule{Tool: "fs/read"} }},
		{"rule with a pattern and no tool", func(s *Span) { s.Rule = &permissions.Rule{Pattern: "x"} }},
		{"rule that parses back as a different rule", func(s *Span) { s.Rule = &permissions.Rule{Tool: "a(b)"} }},
		{"error on a call that ran", func(s *Span) { s.Outcome, s.Error = OutcomeRan, "boom" }},
		{"error on a deny", func(s *Span) { s.Verdict, s.Outcome, s.Error = permissions.VerdictDeny, "", "boom" }},
		{"negative attempt", func(s *Span) { s.Node, s.Attempt = "n", -1 }},
		{"attempt at no node", func(s *Span) { s.Attempt = 1 }},
		{"entry at no node", func(s *Span) { s.Entry = 1 }},
		{"step at no node", func(s *Span) { s.Step = 1 }},
		{"node with no attempt", func(s *Span) { s.Node = "n" }},
		{"negative entry", func(s *Span) { s.Node, s.Attempt, s.Entry, s.Step = "n", 1, -1, 0 }},
		{"entry after its step", func(s *Span) { s.Node, s.Attempt, s.Entry, s.Step = "n", 1, 5, 4 }},
		{"outcome on a denied ask", func(s *Span) {
			s.Verdict, s.Rule, s.Ask, s.Outcome = permissions.VerdictAsk, nil, &AskOutcome{Approved: false, Latency: time.Second}, OutcomeRan
		}},
		{"outcome on an approved human review node", func(s *Span) {
			s.Verdict, s.Rule, s.Tool, s.Surface, s.Ask, s.Outcome = permissions.VerdictAsk, nil, "", "", &AskOutcome{Approved: true, Latency: time.Second}, OutcomeRan
		}},
		{"negative duration", func(s *Span) { s.Duration = -time.Second }},
		{"duration where nothing ran", func(s *Span) { s.Verdict, s.Outcome, s.Duration = permissions.VerdictDeny, "", time.Second }},
	}
	r := openTestRecorder(t)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := ok
			c.edit(&s)
			if err := s.Validate(); err == nil {
				t.Errorf("Validate accepted %+v", s)
			}
			if stored, err := r.Record(context.Background(), s); err == nil {
				t.Errorf("Record wrote %+v", stored)
			}
		})
	}
	if err := ok.Validate(); err != nil {
		t.Fatalf("the base span is meant to be valid: %v", err)
	}
	withAll := ok
	withAll.Error, withAll.Node, withAll.Attempt, withAll.Entry, withAll.Step, withAll.Duration = "boom", "n", 1, 3, 4, time.Second
	if err := withAll.Validate(); err != nil {
		t.Errorf("Validate refused a failed call carrying every new field: %v", err)
	}
}

// Every cross-field shape agentworker-7ml lists, and every rule the new
// columns bring, is refused on read with the row named. Each starts from
// the filter fixture, whose rows Record wrote, and edits one row into a
// shape Record would refuse, the way a hand edit or a buggy build would.
//
// filterFixture's a/0 is a dispatched allow that ran, a/1 an answered
// ask on surface x, and a/2 a deny.
func TestSQLiteRecorderSpansRefusesEveryShapeRecordWouldRefuse(t *testing.T) {
	cases := []struct {
		name string
		stmt string
		row  string
	}{
		{"outcome on a deny", `UPDATE tool_spans SET outcome = 'ran' WHERE session_id = 'a' AND seq = 2`, "a seq 2"},
		{"ref on a deny", `UPDATE tool_spans SET ref = 'abc' WHERE session_id = 'a' AND seq = 2`, "a seq 2"},
		{"ref on a dispatched allow", `UPDATE tool_spans SET ref = 'abc' WHERE session_id = 'a' AND seq = 0`, "a seq 0"},
		{"ask columns on a deny", `UPDATE tool_spans SET ask_approved = 1, ask_latency_ns = 5 WHERE session_id = 'a' AND seq = 2`, "a seq 2"},
		{"abandoned on an allow", `UPDATE tool_spans SET abandoned = 1, waited_ns = 5 WHERE session_id = 'a' AND seq = 0`, "a seq 0"},
		{"waited without abandoned", `UPDATE tool_spans SET waited_ns = 5 WHERE session_id = 'a' AND seq = 1`, "a seq 1"},
		{"a zero wait without abandoned", `UPDATE tool_spans SET waited_ns = 0 WHERE session_id = 'a' AND seq = 1`, "a seq 1"},
		{"abandoned plus ask", `UPDATE tool_spans SET abandoned = 1, waited_ns = 5 WHERE session_id = 'a' AND seq = 1`, "a seq 1"},
		{"abandoned with a NULL wait", `UPDATE tool_spans SET abandoned = 1, ask_approved = NULL, ask_latency_ns = NULL WHERE session_id = 'a' AND seq = 1`, "a seq 1"},
		{"allow with no rule carrying an outcome", `UPDATE tool_spans SET rule = NULL WHERE session_id = 'a' AND seq = 0`, "a seq 0"},
		{"empty session id", `UPDATE tool_spans SET session_id = '' WHERE session_id = 'a' AND seq = 0`, " seq 0"},
		{"empty tool on a deny", `UPDATE tool_spans SET tool = '' WHERE session_id = 'a' AND seq = 2`, "a seq 2"},
		{"surface with no tool", `UPDATE tool_spans SET tool = '' WHERE session_id = 'a' AND seq = 1`, "a seq 1"},
		{"ask_approved of 2", `UPDATE tool_spans SET ask_approved = 2 WHERE session_id = 'a' AND seq = 1`, "a seq 1"},
		{"abandoned of 2", `UPDATE tool_spans SET abandoned = 2, waited_ns = 5, ask_approved = NULL, ask_latency_ns = NULL WHERE session_id = 'a' AND seq = 1`, "a seq 1"},
		{"a TEXT verdict", `UPDATE tool_spans SET verdict = 'allow' WHERE session_id = 'a' AND seq = 0`, "a seq 0"},
		{"a REAL verdict", `UPDATE tool_spans SET verdict = 2.5 WHERE session_id = 'a' AND seq = 0`, "a seq 0"},
		{"a TEXT abandoned flag", `UPDATE tool_spans SET abandoned = 'yes' WHERE session_id = 'a' AND seq = 0`, "a seq 0"},
		{"a TEXT time", `UPDATE tool_spans SET time = 'noon' WHERE session_id = 'a' AND seq = 0`, "a seq 0"},
		{"error on a call that ran", `UPDATE tool_spans SET error = 'boom' WHERE session_id = 'a' AND seq = 0`, "a seq 0"},
		{"error on a deny", `UPDATE tool_spans SET error = 'boom' WHERE session_id = 'a' AND seq = 2`, "a seq 2"},
		{"error longer than Record stores", fmt.Sprintf(`UPDATE tool_spans SET outcome = 'failed', error = '%s' WHERE session_id = 'a' AND seq = 0`, strings.Repeat("x", MaxErrorBytes+1)), "a seq 0"},
		{"attempt 0", `UPDATE tool_spans SET node = 'n', attempt = 0, entry = 0, step = 0 WHERE session_id = 'a' AND seq = 0`, "a seq 0"},
		{"negative attempt", `UPDATE tool_spans SET node = 'n', attempt = -3, entry = 0, step = 0 WHERE session_id = 'a' AND seq = 0`, "a seq 0"},
		{"attempt at no node", `UPDATE tool_spans SET attempt = 1 WHERE session_id = 'a' AND seq = 0`, "a seq 0"},
		{"entry and step at no node", `UPDATE tool_spans SET entry = 0, step = 0 WHERE session_id = 'a' AND seq = 0`, "a seq 0"},
		{"node with no entry", `UPDATE tool_spans SET node = 'n', attempt = 1, step = 0 WHERE session_id = 'a' AND seq = 0`, "a seq 0"},
		{"node with no step", `UPDATE tool_spans SET node = 'n', attempt = 1, entry = 0 WHERE session_id = 'a' AND seq = 0`, "a seq 0"},
		{"entry after its step", `UPDATE tool_spans SET node = 'n', attempt = 1, entry = 5, step = 4 WHERE session_id = 'a' AND seq = 0`, "a seq 0"},
		{"a TEXT entry", `UPDATE tool_spans SET node = 'n', attempt = 1, entry = 'first', step = 4 WHERE session_id = 'a' AND seq = 0`, "a seq 0"},
		{"outcome on a denied ask", `UPDATE tool_spans SET ask_approved = 0, outcome = 'ran', duration_ns = 0 WHERE session_id = 'a' AND seq = 1`, "a seq 1"},
		{"outcome on an approved human review node", `UPDATE tool_spans SET tool = '', surface = '', outcome = 'ran', duration_ns = 0 WHERE session_id = 'a' AND seq = 1`, "a seq 1"},
		{"an empty node", `UPDATE tool_spans SET node = '', attempt = 0, entry = 0, step = 0 WHERE session_id = 'a' AND seq = 0`, "a seq 0"},
		{"negative duration", `UPDATE tool_spans SET duration_ns = -1 WHERE session_id = 'a' AND seq = 0`, "a seq 0"},
		{"duration where nothing ran", `UPDATE tool_spans SET duration_ns = 5 WHERE session_id = 'a' AND seq = 2`, "a seq 2"},
		{"a zero duration where nothing ran", `UPDATE tool_spans SET duration_ns = 0 WHERE session_id = 'a' AND seq = 2`, "a seq 2"},
		{"a rule that does not parse", `UPDATE tool_spans SET rule = 'http:get' WHERE session_id = 'a' AND seq = 0`, "a seq 0"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := openTestRecorder(t)
			filterFixture(t, r)
			corrupt(t, r, c.stmt)

			got, err := r.Spans(context.Background(), Filter{})
			if err == nil {
				t.Fatalf("Spans returned %v, want a refusal", keys(got))
			}
			if !strings.Contains(err.Error(), "span "+c.row) {
				t.Errorf("error %q does not name the row %q", err, c.row)
			}
		})
	}
}

// Only the pre-outcome shape is exempt: an allow naming its rule with no
// outcome reads back, and the same row carrying anything else Record
// would refuse is still refused.
func TestSQLiteRecorderSpansExemptsOnlyThePreOutcomeShape(t *testing.T) {
	r := openTestRecorder(t)
	filterFixture(t, r)
	corrupt(t, r, `UPDATE tool_spans SET outcome = '', duration_ns = NULL WHERE session_id = 'a' AND seq = 0`)
	got, err := r.Spans(context.Background(), Filter{SessionID: "a"})
	if err != nil {
		t.Fatalf("Spans refused a pre-outcome allow: %v", err)
	}
	if got[0].Outcome != "" || got[0].Rule == nil {
		t.Fatalf("pre-outcome allow read back as %+v", got[0])
	}

	corrupt(t, r, `UPDATE tool_spans SET ref = 'abc' WHERE session_id = 'a' AND seq = 0`)
	if got, err := r.Spans(context.Background(), Filter{SessionID: "a"}); err == nil {
		t.Errorf("Spans returned %v for a pre-outcome allow carrying a ref, want a refusal", keys(got))
	}
}

// Sessions and tools that differ only by case, a trailing space or a
// suffix, or that a LIKE wildcard would match, are kept apart, and a
// Limit of 1 returns exactly one row. Each of the three filter mutants
// agentworker-7ml found surviving fails one case here: Limit > 0 written
// as > 1, and session_id = ? or tool = ? written as LIKE ?.
func TestSQLiteRecorderSpansFiltersMatchExactly(t *testing.T) {
	r := openTestRecorder(t)
	ctx := context.Background()
	rule := &permissions.Rule{Tool: "x", Pattern: "*"}
	for _, s := range []struct{ session, tool string }{
		{"A", "read_file"},
		{"a", "read_file"},
		{"a ", "Read_file"},
		{"ab", "readxfile"},
		{"a", "read_file "},
	} {
		if _, err := r.Record(ctx, Span{SessionID: s.session, Tool: s.tool, Surface: "x", Verdict: permissions.VerdictDeny, Rule: rule}); err != nil {
			t.Fatalf("Record(%q, %q): %v", s.session, s.tool, err)
		}
	}

	cases := []struct {
		name   string
		filter Filter
		want   []string
	}{
		{"session a is not A, a with a space, or ab", Filter{SessionID: "a"}, []string{"a/0", "a/1"}},
		{"session A is not a", Filter{SessionID: "A"}, []string{"A/0"}},
		{"session a_ is no session, not a wildcard", Filter{SessionID: "a_"}, nil},
		{"session a% is no session, not a wildcard", Filter{SessionID: "a%"}, nil},
		{"tool read_file is not Read_file, readxfile, or read_file with a space", Filter{Tool: "read_file"}, []string{"A/0", "a/0"}},
		{"Limit 1 returns one row", Filter{Limit: 1}, []string{"A/0"}},
		{"Limit 1 inside a session", Filter{SessionID: "a", Limit: 1}, []string{"a/0"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := r.Spans(ctx, c.filter)
			if err != nil {
				t.Fatalf("Spans: %v", err)
			}
			if fmt.Sprint(keys(got)) != fmt.Sprint(c.want) {
				t.Errorf("Spans(%+v) = %q, want %q", c.filter, keys(got), c.want)
			}
		})
	}
}

// duration_ns is written on every span with an Outcome, a measured zero
// included, and on no other, which is what lets the reader tell an instant
// call from a span where nothing ran. Read as a column, since Span.Duration
// is zero in both cases.
func TestSQLiteRecorderWritesDurationExactlyBesideAnOutcome(t *testing.T) {
	r := openTestRecorder(t)
	ctx := context.Background()
	rule := &permissions.Rule{Tool: "t"}
	for _, s := range []Span{
		{SessionID: "s", Tool: "t", Verdict: permissions.VerdictAllow, Rule: rule, Outcome: OutcomeRan},
		{SessionID: "s", Tool: "t", Verdict: permissions.VerdictAsk, Ask: &AskOutcome{Approved: true, Latency: time.Second}, Outcome: OutcomeRan},
		{SessionID: "s", Tool: "t", Verdict: permissions.VerdictDeny, Rule: rule},
		{SessionID: "s", Tool: "t", Verdict: permissions.VerdictAsk, Ask: &AskOutcome{Approved: true, Latency: time.Second}},
	} {
		if _, err := r.Record(ctx, s); err != nil {
			t.Fatalf("Record: %v", err)
		}
	}
	rows, err := r.db.Query(`SELECT seq, duration_ns FROM tool_spans WHERE session_id = 's' ORDER BY seq`)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	want := []string{"0:0", "1:0", "2:NULL", "3:NULL"}
	var got []string
	for rows.Next() {
		var seq int
		var d sql.NullInt64
		if err := rows.Scan(&seq, &d); err != nil {
			t.Fatalf("scan: %v", err)
		}
		v := "NULL"
		if d.Valid {
			v = fmt.Sprint(d.Int64)
		}
		got = append(got, fmt.Sprintf("%d:%s", seq, v))
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("duration_ns by seq = %v, want %v", got, want)
	}
}
