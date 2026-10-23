package observability

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/sqlitestore"
)

func TestSQLiteRecorderImplementsReader(t *testing.T) {
	var _ Reader = (*SQLiteRecorder)(nil)
}

// diffSpan lists every field on which got differs from want, by name, so
// a round-trip failure says which column lost what rather than dumping
// two structs. Rule is compared by identity (nil-ness, then the canonical
// text and the parsed fields) rather than by pointer: the read side hands
// back a fresh value built by ParseRule, and that is the round trip the
// bead asks to see end to end.
func diffSpan(want, got Span) []string {
	var diffs []string
	add := func(field string, w, g any) {
		diffs = append(diffs, fmt.Sprintf("%s: want %v, got %v", field, w, g))
	}
	if got.SessionID != want.SessionID {
		add("SessionID", want.SessionID, got.SessionID)
	}
	if got.Seq != want.Seq {
		add("Seq", want.Seq, got.Seq)
	}
	if !got.Time.Equal(want.Time) {
		add("Time", want.Time, got.Time)
	}
	if got.Tool != want.Tool {
		add("Tool", want.Tool, got.Tool)
	}
	if got.Surface != want.Surface {
		add("Surface", want.Surface, got.Surface)
	}
	if got.Verdict != want.Verdict {
		add("Verdict", want.Verdict, got.Verdict)
	}
	switch {
	case (want.Rule == nil) != (got.Rule == nil):
		add("Rule", want.Rule, got.Rule)
	case want.Rule != nil && (got.Rule.String() != want.Rule.String() || got.Rule.Tool != want.Rule.Tool || got.Rule.Pattern != want.Rule.Pattern):
		add("Rule", *want.Rule, *got.Rule)
	}
	if got.Outcome != want.Outcome {
		add("Outcome", want.Outcome, got.Outcome)
	}
	switch {
	case (want.Ask == nil) != (got.Ask == nil):
		add("Ask", want.Ask, got.Ask)
	case want.Ask != nil && *got.Ask != *want.Ask:
		add("Ask", *want.Ask, *got.Ask)
	}
	if got.Abandoned != want.Abandoned {
		add("Abandoned", want.Abandoned, got.Abandoned)
	}
	if got.Waited != want.Waited {
		add("Waited", want.Waited, got.Waited)
	}
	if got.Ref != want.Ref {
		add("Ref", want.Ref, got.Ref)
	}
	if got.Node != want.Node {
		add("Node", want.Node, got.Node)
	}
	if got.Attempt != want.Attempt {
		add("Attempt", want.Attempt, got.Attempt)
	}
	if got.Duration != want.Duration {
		add("Duration", want.Duration, got.Duration)
	}
	if got.Error != want.Error {
		add("Error", want.Error, got.Error)
	}
	if got.Entry != want.Entry {
		add("Entry", want.Entry, got.Entry)
	}
	if got.Step != want.Step {
		add("Step", want.Step, got.Step)
	}
	return diffs
}

// Every shape Validate accepts, saved through Record and read back through
// Spans. The rules come out of a real Evaluate where one applies, so the
// Rule that goes in is the one dispatch would have put there, and a nil
// rule is the engine's own default-ask fallthrough rather than a literal.
// The two runner reads and the deny with no rule are shapes Validate
// accepts that Evaluate never produces, and they are here because the
// table is over what the store can hold, not over what one producer
// writes today.
func TestSQLiteRecorderSpansRoundTripsEveryShapeValidateAccepts(t *testing.T) {
	rs, err := permissions.ParseRuleSet([]string{"shell(rm *)"}, []string{"shell(git push*)"}, []string{"shell(ls*)"})
	if err != nil {
		t.Fatalf("ParseRuleSet: %v", err)
	}
	deny := permissions.Evaluate(rs, permissions.ToolCall{Tool: "shell", Surface: "rm -rf /"})
	ask := permissions.Evaluate(rs, permissions.ToolCall{Tool: "shell", Surface: "git push origin"})
	allow := permissions.Evaluate(rs, permissions.ToolCall{Tool: "shell", Surface: "ls /"})
	dflt := permissions.Evaluate(rs, permissions.ToolCall{Tool: "shell", Surface: "cat /etc/hosts"})
	if deny.Verdict != permissions.VerdictDeny || deny.Rule == nil ||
		ask.Verdict != permissions.VerdictAsk || ask.Rule == nil ||
		allow.Verdict != permissions.VerdictAllow || allow.Rule == nil ||
		dflt.Verdict != permissions.VerdictAsk || dflt.Rule != nil {
		t.Fatalf("Evaluate did not produce the four decisions the table is built on: %+v %+v %+v %+v", deny, ask, allow, dflt)
	}

	base := time.Date(2026, 9, 14, 10, 0, 0, 123456789, time.UTC)
	cases := []struct {
		name string
		span Span
	}{
		{"deny by rule", Span{Tool: "shell", Surface: "rm -rf /", Verdict: deny.Verdict, Rule: deny.Rule}},
		{"deny with no rule", Span{Tool: "shell", Surface: "rm -rf /", Verdict: permissions.VerdictDeny}},
		{"ask approved by rule", Span{Tool: "shell", Surface: "git push origin", Verdict: ask.Verdict, Rule: ask.Rule, Ask: &AskOutcome{Approved: true, Latency: 42 * time.Second}}},
		{"ask denied on the default", Span{Tool: "shell", Surface: "cat /etc/hosts", Verdict: dflt.Verdict, Rule: dflt.Rule, Ask: &AskOutcome{Approved: false, Latency: 3 * time.Minute}}},
		{"ask answered on a human node", Span{Verdict: permissions.VerdictAsk, Ask: &AskOutcome{Approved: true, Latency: 36 * time.Hour}}},
		{"ask abandoned by rule", Span{Tool: "shell", Surface: "git push origin", Verdict: ask.Verdict, Rule: ask.Rule, Abandoned: true, Waited: 90 * time.Minute}},
		{"ask abandoned on the default", Span{Tool: "shell", Surface: "cat /etc/hosts", Verdict: dflt.Verdict, Rule: dflt.Rule, Abandoned: true, Waited: 2 * time.Hour}},
		{"ask abandoned on a human node", Span{Verdict: permissions.VerdictAsk, Abandoned: true, Waited: 72 * time.Hour}},
		{"allow ran", Span{Tool: "shell", Surface: "ls /", Verdict: allow.Verdict, Rule: allow.Rule, Outcome: OutcomeRan}},
		{"allow failed", Span{Tool: "shell", Surface: "ls /", Verdict: allow.Verdict, Rule: allow.Rule, Outcome: OutcomeFailed}},
		{"allow timed out", Span{Tool: "shell", Surface: "ls /", Verdict: allow.Verdict, Rule: allow.Rule, Outcome: OutcomeTimedOut}},
		{"runner read with ref", Span{Tool: "system_prompt", Verdict: permissions.VerdictAllow, Ref: "r4r4hb4o5f7h3h9bd6ii9oiku27d4p2m"}},
		{"runner read without ref", Span{Tool: "system_prompt", Verdict: permissions.VerdictAllow}},
	}

	r := openTestRecorder(t)
	ctx := context.Background()
	stored := make([]Span, len(cases))
	for i, c := range cases {
		c.span.SessionID = "s1"
		c.span.Time = base.Add(time.Duration(i) * time.Second)
		if err := c.span.Validate(); err != nil {
			t.Fatalf("%s: the table is meant to hold only shapes Validate accepts, but: %v", c.name, err)
		}
		stored[i], err = r.Record(ctx, c.span)
		if err != nil {
			t.Fatalf("%s: Record: %v", c.name, err)
		}
	}

	got, err := r.Spans(ctx, Filter{SessionID: "s1"})
	if err != nil {
		t.Fatalf("Spans: %v", err)
	}
	if len(got) != len(cases) {
		t.Fatalf("Spans returned %d spans, want %d", len(got), len(cases))
	}
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			for _, d := range diffSpan(stored[i], got[i]) {
				t.Error(d)
			}
		})
	}
}

// The acceptance criterion in full: a nil Rule is the default ask having
// applied with nothing configured to name, and it has to come back nil.
// A zero-valued Rule is the other thing a careless reader could hand
// back for the same row, and it would claim configuration exists that
// names no tool. Record refuses the zero-valued one outright, since
// ParseRule refuses its text and the reader would then refuse the row.
// A row holding the empty string anyway, from a build before Record
// checked or from a hand edit, is refused on read with the row named
// rather than returned as either nil or a rule.
func TestSQLiteRecorderSpansKeepsANilRuleApartFromAZeroValuedOne(t *testing.T) {
	r := openTestRecorder(t)
	ctx := context.Background()

	decision := permissions.Evaluate(permissions.RuleSet{}, permissions.ToolCall{Tool: "shell", Surface: "ls"})
	if decision.Rule != nil {
		t.Fatalf("Evaluate with no rules named a rule: %+v", decision)
	}
	if _, err := r.Record(ctx, Span{
		SessionID: "nil-rule",
		Tool:      "shell",
		Surface:   "ls",
		Verdict:   decision.Verdict,
		Rule:      decision.Rule,
		Ask:       &AskOutcome{Approved: true, Latency: time.Second},
	}); err != nil {
		t.Fatalf("Record: %v", err)
	}

	got, err := r.Spans(ctx, Filter{SessionID: "nil-rule"})
	if err != nil {
		t.Fatalf("Spans: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("Spans returned %d spans, want 1", len(got))
	}
	if got[0].Rule != nil {
		t.Errorf("Rule = %+v, want nil: no configured rule matched and the default applied", *got[0].Rule)
	}

	zero := Span{
		SessionID: "zero-rule",
		Tool:      "shell",
		Surface:   "ls",
		Verdict:   permissions.VerdictAllow,
		Rule:      &permissions.Rule{},
		Outcome:   OutcomeRan,
	}
	if stored, err := r.Record(ctx, zero); err == nil {
		t.Fatalf("Record accepted a zero-valued rule and stored %+v", stored)
	}
	zero.Rule = &permissions.Rule{Tool: "shell"}
	if _, err := r.Record(ctx, zero); err != nil {
		t.Fatalf("Record: %v", err)
	}
	corrupt(t, r, `UPDATE tool_spans SET rule = '' WHERE session_id = 'zero-rule'`)
	got, err = r.Spans(ctx, Filter{SessionID: "zero-rule"})
	if err == nil {
		t.Fatalf("Spans returned %+v for a stored zero-valued rule, want a refusal", got)
	}
	for _, want := range []string{"zero-rule", "seq 0", "rule"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}
}

// filterFixture writes a known set of spans across two sessions, tools,
// verdicts and times, and returns the time each seq was given, so the
// filter tests below can name what they expect by (session, seq).
//
//	session  seq  tool           verdict  time
//	b        0    shell          deny     t0
//	b        1    read_file      allow    t1
//	a        0    shell          allow    t2
//	a        1    shell          ask      t3
//	a        2    read_file      deny     t4
func filterFixture(t *testing.T, r *SQLiteRecorder) []time.Time {
	t.Helper()
	ctx := context.Background()
	rule := &permissions.Rule{Tool: "shell", Pattern: "*"}
	base := time.Date(2026, 9, 14, 12, 0, 0, 0, time.UTC)
	times := make([]time.Time, 5)
	for i := range times {
		times[i] = base.Add(time.Duration(i) * time.Minute)
	}
	spans := []Span{
		{SessionID: "b", Time: times[0], Tool: "shell", Surface: "x", Verdict: permissions.VerdictDeny, Rule: rule},
		{SessionID: "b", Time: times[1], Tool: "read_file", Surface: "x", Verdict: permissions.VerdictAllow, Rule: rule, Outcome: OutcomeRan},
		{SessionID: "a", Time: times[2], Tool: "shell", Surface: "x", Verdict: permissions.VerdictAllow, Rule: rule, Outcome: OutcomeRan},
		{SessionID: "a", Time: times[3], Tool: "shell", Surface: "x", Verdict: permissions.VerdictAsk, Ask: &AskOutcome{Approved: true, Latency: time.Second}},
		{SessionID: "a", Time: times[4], Tool: "read_file", Surface: "x", Verdict: permissions.VerdictDeny, Rule: rule},
	}
	for _, s := range spans {
		if _, err := r.Record(ctx, s); err != nil {
			t.Fatalf("Record(%s/%s): %v", s.SessionID, s.Tool, err)
		}
	}
	return times
}

func keys(spans []Span) []string {
	out := make([]string, len(spans))
	for i, s := range spans {
		out[i] = fmt.Sprintf("%s/%d", s.SessionID, s.Seq)
	}
	return out
}

func verdict(v permissions.Verdict) *permissions.Verdict { return &v }

// One case per Filter field, plus the combinations the advisor and the
// CLI actually ask for. Each expectation is written as (session, seq) so
// a clause that stops binding shows up as a named extra row rather than
// a count.
func TestSQLiteRecorderSpansHonoursEachFilterField(t *testing.T) {
	r := openTestRecorder(t)
	times := filterFixture(t, r)

	cases := []struct {
		name   string
		filter Filter
		want   []string
	}{
		{"empty filter returns everything in session then seq order", Filter{}, []string{"a/0", "a/1", "a/2", "b/0", "b/1"}},
		{"SessionID", Filter{SessionID: "a"}, []string{"a/0", "a/1", "a/2"}},
		{"SessionID nobody has used", Filter{SessionID: "nope"}, nil},
		{"Tool", Filter{Tool: "read_file"}, []string{"a/2", "b/1"}},
		// VerdictDeny is the zero value, so this is the case a filter
		// that compared the value instead of the pointer would get wrong
		// in both directions.
		{"Verdict deny", Filter{Verdict: verdict(permissions.VerdictDeny)}, []string{"a/2", "b/0"}},
		{"Verdict ask", Filter{Verdict: verdict(permissions.VerdictAsk)}, []string{"a/1"}},
		{"Verdict allow", Filter{Verdict: verdict(permissions.VerdictAllow)}, []string{"a/0", "b/1"}},
		{"Since is inclusive", Filter{Since: times[2]}, []string{"a/0", "a/1", "a/2"}},
		{"Until is exclusive", Filter{Until: times[2]}, []string{"b/0", "b/1"}},
		{"Since and Until bound a window", Filter{Since: times[1], Until: times[4]}, []string{"a/0", "a/1", "b/1"}},
		{"Limit caps the rows in order", Filter{Limit: 2}, []string{"a/0", "a/1"}},
		{"Limit larger than the result changes nothing", Filter{Limit: 50}, []string{"a/0", "a/1", "a/2", "b/0", "b/1"}},
		{"fields combine", Filter{SessionID: "a", Tool: "shell", Verdict: verdict(permissions.VerdictAllow)}, []string{"a/0"}},
		{"fields combine to nothing", Filter{SessionID: "b", Verdict: verdict(permissions.VerdictAsk)}, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := r.Spans(context.Background(), c.filter)
			if err != nil {
				t.Fatalf("Spans: %v", err)
			}
			if fmt.Sprint(keys(got)) != fmt.Sprint(c.want) {
				t.Errorf("Spans(%+v) = %v, want %v", c.filter, keys(got), c.want)
			}
		})
	}
}

func TestSQLiteRecorderSpansRefusesANegativeLimit(t *testing.T) {
	r := openTestRecorder(t)
	filterFixture(t, r)

	got, err := r.Spans(context.Background(), Filter{Limit: -1})
	if err == nil {
		t.Fatalf("Spans(Limit: -1) returned %v, want a refusal", keys(got))
	}
	if !strings.Contains(err.Error(), "-1") {
		t.Errorf("error %q does not name the limit", err)
	}
}

func TestSQLiteRecorderSpansRefusesAnUnknownFilterVerdict(t *testing.T) {
	r := openTestRecorder(t)
	filterFixture(t, r)

	got, err := r.Spans(context.Background(), Filter{Verdict: verdict(permissions.Verdict(7))})
	if err == nil {
		t.Fatalf("Spans(Verdict: 7) returned %v, want a refusal", keys(got))
	}
	if !strings.Contains(err.Error(), "Verdict(7)") {
		t.Errorf("error %q does not name the verdict", err)
	}
}

func TestSQLiteRecorderSpansHonoursContextCancellation(t *testing.T) {
	r := openTestRecorder(t)
	filterFixture(t, r)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := r.Spans(ctx, Filter{}); !errors.Is(err, context.Canceled) {
		t.Errorf("Spans err = %v, want context.Canceled", err)
	}
}

// corrupt applies one statement to the store behind r, the way a hand
// edit or a newer build would, so the reader can be shown refusing what
// it cannot decode rather than handing back a guess.
func corrupt(t *testing.T, r *SQLiteRecorder, stmt string) {
	t.Helper()
	if _, err := r.db.Exec(stmt); err != nil {
		t.Fatalf("corrupting the store: %v", err)
	}
}

// A column the reader cannot turn into the field it feeds is refused with
// the row named. Handing back Verdict(7), a rule that does not parse, or
// an outcome no build knows would put a span in front of the advisor
// that nothing wrote, and the row's name is what lets a person find it.
func TestSQLiteRecorderSpansRefusesARowItCannotDecode(t *testing.T) {
	cases := []struct {
		name string
		stmt string
		want string
	}{
		{"verdict outside the three", `UPDATE tool_spans SET verdict = 7 WHERE session_id = 'a' AND seq = 1`, "Verdict(7)"},
		{"rule that does not parse", `UPDATE tool_spans SET rule = 'shell(ls' WHERE session_id = 'a' AND seq = 1`, "shell(ls"},
		{"outcome no build wrote", `UPDATE tool_spans SET outcome = 'exploded' WHERE session_id = 'a' AND seq = 1`, "exploded"},
		{"half an ask outcome", `UPDATE tool_spans SET ask_latency_ns = NULL WHERE session_id = 'a' AND seq = 1`, "ask"},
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
			for _, want := range []string{"a", "seq 1", c.want} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not name %q", err, want)
				}
			}
		})
	}
}

// Rows written before Outcome and Ref existed are read back as they were
// written. Validate would refuse the first one today, since an allow that
// names its rule has to say what followed, but that rule arrived after
// the row did, and a reader that applied it would hide every allowed
// call recorded before wave 1 from the advisor: the exact blindness this
// package exists to prevent. Spans decodes each column strictly and does
// not re-run Validate over the result.
func TestSQLiteRecorderSpansReadsRowsWrittenBeforeOutcomeExisted(t *testing.T) {
	path := openDBWith(t, preOutcomeSchema)
	db, err := sqlitestore.Open(path)
	if err != nil {
		t.Fatalf("sqlitestore.Open: %v", err)
	}
	when := time.Date(2026, 8, 1, 9, 0, 0, 0, time.UTC)
	if _, err := db.Exec(
		`INSERT INTO tool_spans (session_id, seq, time, tool, surface, verdict, rule) VALUES ('old', 0, ?, 'shell', 'ls', ?, 'shell(ls*)')`,
		when.UnixNano(), int(permissions.VerdictAllow)); err != nil {
		t.Fatalf("writing an older row: %v", err)
	}
	db.Close()

	r, err := OpenSQLiteRecorder(path)
	if err != nil {
		t.Fatalf("OpenSQLiteRecorder on an older database: %v", err)
	}
	defer r.Close()

	got, err := r.Spans(context.Background(), Filter{SessionID: "old"})
	if err != nil {
		t.Fatalf("Spans: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("Spans returned %d spans, want 1", len(got))
	}
	want := Span{SessionID: "old", Seq: 0, Time: when, Tool: "shell", Surface: "ls", Verdict: permissions.VerdictAllow, Rule: &permissions.Rule{Tool: "shell", Pattern: "ls*"}}
	for _, d := range diffSpan(want, got[0]) {
		t.Error(d)
	}
}
