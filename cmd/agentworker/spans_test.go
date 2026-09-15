package main

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/sqlitestore"
)

// spansCLI drives "agent spans" the way main does, with a home of its own.
func spansCLI(t *testing.T, home string, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errs bytes.Buffer
	full := append([]string{"agent", "spans", "--home", home}, args...)
	code = run(full, &out, &errs)
	return code, out.String(), errs.String()
}

// recordSpans writes spans into home's span store through the same
// recorder a run uses, then closes it so the command opens a store
// nothing else holds.
func recordSpans(t *testing.T, home string, spans ...observability.Span) {
	t.Helper()
	r, err := observability.OpenSQLiteRecorder(filepath.Join(home, "spans.db"))
	if err != nil {
		t.Fatalf("OpenSQLiteRecorder: %v", err)
	}
	defer r.Close()
	for _, s := range spans {
		if _, err := r.Record(context.Background(), s); err != nil {
			t.Fatalf("Record: %v", err)
		}
	}
}

func TestAgentSpansWithNoStoreSaysSoAndCreatesNone(t *testing.T) {
	home := t.TempDir()

	code, stdout, stderr := spansCLI(t, home, "t1")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if stdout != "no spans recorded for thread t1\n" {
		t.Errorf("stdout = %q, want the empty report", stdout)
	}
	if _, err := os.Stat(filepath.Join(home, "spans.db")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a read created the span store (stat err = %v), want it left absent", err)
	}
}

func TestAgentSpansWithNoneForTheThreadSaysSo(t *testing.T) {
	home := t.TempDir()
	recordSpans(t, home, observability.Span{SessionID: "other", Tool: "system_prompt", Verdict: permissions.VerdictAllow})

	code, stdout, stderr := spansCLI(t, home, "t1")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if stdout != "no spans recorded for thread t1\n" {
		t.Errorf("stdout = %q, want the empty report", stdout)
	}
}

// One block per span, in the thread's own order, and only that thread's.
// Every field a span can carry is on show once here: the rule, or that
// there was none, the outcome of an allowed call, a person's answer or
// their absence, and the ref a runner read carries.
func TestAgentSpansRendersEachSpanAsABlock(t *testing.T) {
	home := t.TempDir()
	rs, err := permissions.ParseRuleSet([]string{"shell(rm *)"}, nil, []string{"shell(ls*)"})
	if err != nil {
		t.Fatalf("ParseRuleSet: %v", err)
	}
	deny := permissions.Evaluate(rs, permissions.ToolCall{Tool: "shell", Surface: "rm -rf /"})
	allow := permissions.Evaluate(rs, permissions.ToolCall{Tool: "shell", Surface: "ls /"})
	dflt := permissions.Evaluate(rs, permissions.ToolCall{Tool: "shell", Surface: "cat /etc/hosts"})
	base := time.Date(2026, 9, 14, 10, 0, 0, 0, time.UTC)

	recordSpans(t, home,
		observability.Span{SessionID: "t1", Time: base, Tool: "shell", Surface: "rm -rf /", Verdict: deny.Verdict, Rule: deny.Rule},
		observability.Span{SessionID: "t2", Time: base, Tool: "shell", Surface: "ls /", Verdict: allow.Verdict, Rule: allow.Rule, Outcome: observability.OutcomeRan},
		observability.Span{SessionID: "t1", Time: base.Add(time.Second), Tool: "shell", Surface: "cat /etc/hosts", Verdict: dflt.Verdict, Rule: dflt.Rule, Ask: &observability.AskOutcome{Approved: true, Latency: 42 * time.Second}},
		observability.Span{SessionID: "t1", Time: base.Add(2 * time.Second), Tool: "shell", Surface: "ls /", Verdict: allow.Verdict, Rule: allow.Rule, Outcome: observability.OutcomeTimedOut},
		observability.Span{SessionID: "t1", Time: base.Add(3 * time.Second), Tool: "shell", Surface: "cat /etc/hosts", Verdict: dflt.Verdict, Rule: dflt.Rule, Ask: &observability.AskOutcome{Approved: false, Latency: 3 * time.Minute}},
		observability.Span{SessionID: "t1", Time: base.Add(4 * time.Second), Verdict: permissions.VerdictAsk, Abandoned: true, Waited: 72 * time.Hour},
		observability.Span{SessionID: "t1", Time: base.Add(5 * time.Second), Tool: "system_prompt", Verdict: permissions.VerdictAllow, Ref: "r4r4hb4o5f7h3h9bd6ii9oiku27d4p2m"},
	)

	code, stdout, stderr := spansCLI(t, home, "t1")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	want := `thread t1 span 0
  time       2026-09-14T10:00:00Z
  tool       shell
  surface    rm -rf /
  verdict    deny
  rule       shell(rm *)

thread t1 span 1
  time       2026-09-14T10:00:01Z
  tool       shell
  surface    cat /etc/hosts
  verdict    ask
  rule       (none)
  answer     approved after 42s

thread t1 span 2
  time       2026-09-14T10:00:02Z
  tool       shell
  surface    ls /
  verdict    allow
  rule       shell(ls*)
  outcome    timed_out

thread t1 span 3
  time       2026-09-14T10:00:03Z
  tool       shell
  surface    cat /etc/hosts
  verdict    ask
  rule       (none)
  answer     denied after 3m0s

thread t1 span 4
  time       2026-09-14T10:00:04Z
  tool       (none)
  verdict    ask
  rule       (none)
  answer     abandoned after 72h0m0s

thread t1 span 5
  time       2026-09-14T10:00:05Z
  tool       system_prompt
  verdict    allow
  rule       (none)
  ref        r4r4hb4o5f7h3h9bd6ii9oiku27d4p2m
`
	if stdout != want {
		t.Errorf("stdout differs from the expected blocks:\n--- got\n%s--- want\n%s", stdout, want)
	}
	if strings.Contains(stdout, "t2") {
		t.Errorf("stdout shows another thread's span:\n%s", stdout)
	}
}

// A store the reader refuses is reported, not rendered as far as it got,
// since a partial trace shown as the whole is the claim a trace must
// never make. The error names the row so a person can find it.
func TestAgentSpansReportsAStoreItCannotRead(t *testing.T) {
	home := t.TempDir()
	recordSpans(t, home, observability.Span{SessionID: "t1", Tool: "shell", Surface: "ls", Verdict: permissions.VerdictAsk, Ask: &observability.AskOutcome{Approved: true, Latency: time.Second}})

	db, err := sqlitestore.Open(filepath.Join(home, "spans.db"))
	if err != nil {
		t.Fatalf("sqlitestore.Open: %v", err)
	}
	if _, err := db.Exec(`UPDATE tool_spans SET rule = 'shell(' WHERE session_id = 't1'`); err != nil {
		t.Fatalf("corrupting the store: %v", err)
	}
	db.Close()

	code, stdout, stderr := spansCLI(t, home, "t1")
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if stdout != "" {
		t.Errorf("stdout = %q, want nothing rendered from a store that was refused", stdout)
	}
	for _, want := range []string{"reading spans", "t1", "seq 0", "shell("} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr does not name %q:\n%s", want, stderr)
		}
	}
}

// The thread is the whole of the filter, so it has to be exactly one
// non-empty argument: an empty one would widen the query to every thread
// in the store, and the command would answer a question nobody asked.
func TestAgentSpansUsageErrors(t *testing.T) {
	home := t.TempDir()
	for _, args := range [][]string{
		{},
		{""},
		{"t1", "t2"},
	} {
		code, stdout, stderr := spansCLI(t, home, args...)
		if code != 2 {
			t.Errorf("agent spans %q: exit code = %d, want 2\nstdout:\n%s\nstderr:\n%s", args, code, stdout, stderr)
		}
		if !strings.Contains(stderr, "usage: agentworker agent spans") {
			t.Errorf("agent spans %q: stderr does not show usage:\n%s", args, stderr)
		}
	}
}

// valueColumn is the column a block's values start in, checked to be the
// same on every row of the block: two spaces, a label, and padding to
// one shared column, which is the shape writeWaiting prints.
func valueColumn(t *testing.T, block string) int {
	t.Helper()
	lines := strings.Split(strings.TrimRight(block, "\n"), "\n")
	if !strings.HasPrefix(lines[0], "thread t1 ") {
		t.Fatalf("block does not open by naming the thread: %q", lines[0])
	}
	col := -1
	for _, line := range lines[1:] {
		rest, ok := strings.CutPrefix(line, "  ")
		if !ok {
			t.Fatalf("row %q is not indented like a block row", line)
		}
		i := strings.IndexByte(rest, ' ')
		if i < 0 {
			t.Fatalf("row %q has a label and no value", line)
		}
		j := i
		for j < len(rest) && rest[j] == ' ' {
			j++
		}
		if col == -1 {
			col = 2 + j
		} else if 2+j != col {
			t.Fatalf("row %q starts its value in column %d, the block's other rows in %d", line, 2+j, col)
		}
	}
	return col
}

// spans shares the inbox's block: a header naming the thread, then
// indented label/value rows aligned to one column. writeWaiting is what
// the inbox and a parked run print, and this pins the two writers to the
// same shape so run, list and spans keep reading as one vocabulary.
func TestWriteSpanSharesTheInboxBlockShape(t *testing.T) {
	var inbox, spans bytes.Buffer
	writeWaiting(&inbox, "t1", "shout", "tool uppercase", "hello, world", 3, []string{"approve", "deny"}, "", "")
	writeSpan(&spans, observability.Span{
		SessionID: "t1",
		Time:      time.Date(2026, 9, 14, 10, 0, 0, 0, time.UTC),
		Tool:      "shell",
		Surface:   "ls /",
		Verdict:   permissions.VerdictAllow,
		Rule:      &permissions.Rule{Tool: "shell", Pattern: "ls*"},
		Outcome:   observability.OutcomeRan,
	})

	want := valueColumn(t, inbox.String())
	if got := valueColumn(t, spans.String()); got != want {
		t.Errorf("spans block starts its values in column %d, the inbox block in %d:\n%s\n%s", got, want, spans.String(), inbox.String())
	}
}
