package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/server"
	"github.com/ishanphadke/agentworker/internal/sqlitestore"
)

// threeStepDef asks about three surfaces in sequence: two uppercase calls
// on different words, so each parks on its own, and then the add a rules
// file can allow. It is what lets a rule one resume adds be seen applying
// on the resume after it.
const threeStepDef = `
version: v1
name: threestep
entry: first

state:
  word:   string
  other:  string
  result: string
  a:      { type: integer }
  b:      { type: integer }
  sum:    { type: integer }

nodes:
  first:  { kind: tool, tool: uppercase, args: { text: word }, routes: [next] }
  second: { kind: tool, tool: uppercase, args: { text: other }, routes: [next] }
  total:  { kind: tool, tool: add, args: { a: a, b: b } }

edges:
  first:
    next: second
  second:
    next: total
`

// allowAddFile is a rules file allowing the add call, so a run that does
// not refuse add by a flag runs it unattended. Each test that denies add
// by a flag on top of it shows the flag, not the absence of a rule, is
// what stops the call.
func allowAddFile(t *testing.T) string {
	t.Helper()
	rules := filepath.Join(t.TempDir(), "rules.yaml")
	if err := os.WriteFile(rules, []byte("allow:\n  - add\n"), 0o600); err != nil {
		t.Fatalf("writing the rules file: %v", err)
	}
	return rules
}

// optionLines returns every reported line for a flag. The rule flags print
// one line per rule, so a test asserts that some line carries the source
// and the rule together.
func optionLines(out, flag string) []string {
	var lines []string
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), flag+" ") {
			lines = append(lines, line)
		}
	}
	return lines
}

func hasOptionLine(out, flag, source, value string) bool {
	return slices.ContainsFunc(optionLines(out, flag), func(line string) bool {
		return strings.Contains(line, source) && strings.HasSuffix(line, value)
	})
}

var sumWritten = regexp.MustCompile(`sum\s+= 5`)

// The defect itself (agentworker-9n9): a run told --deny add parks on
// something else, and the resumed half still refuses add. The rules file
// allows add, so without the inherited deny the resumed half would run it.
func TestAgentResumeKeepsTheRunsDeny(t *testing.T) {
	home := t.TempDir()
	path := write(t, "twostep.yaml", twoStepDef)

	code, stdout, stderr := runCLI(t, home,
		"--permissions", allowAddFile(t),
		"--deny", "add",
		"--thread", "deny-1",
		"--set", "word=hello", "--set", "a=2", "--set", "b=3",
		path)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}

	code, stdout, stderr = resumeCLI(t, home, path, "deny-1", "approve")
	if code == 0 || sumWritten.MatchString(stdout) {
		t.Fatalf("the resumed half ran the call the run denied: exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stdout+stderr, `tool "add" denied`) {
		t.Errorf("the resume does not say add was denied:\nstdout:\n%s\nstderr:\n%s", stdout, stderr)
	}
	if !hasOptionLine(stdout, "--deny", "from the thread", "add") {
		t.Errorf("the inherited deny is not in the options block:\n%s", stdout)
	}
	if strings.Contains(stderr, "were not recorded") {
		t.Errorf("a thread that recorded its rules warns they were not:\n%s", stderr)
	}
}

// A resume's --allow is added to the thread's rules, not put in place of
// them, so it cannot override an inherited --deny for the same call: deny
// beats allow across the union. This is also the block quoted in the
// README for a resume that inherits a deny and adds an allow.
func TestAgentResumeAllowCannotOverrideAnInheritedDeny(t *testing.T) {
	home := t.TempDir()
	path := write(t, "twostep.yaml", twoStepDef)

	code, stdout, stderr := runCLI(t, home,
		"--deny", "add",
		"--thread", "deny-2",
		"--set", "word=hello", "--set", "a=2", "--set", "b=3",
		path)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}

	code, stdout, stderr = resumeCLI(t, home, "--allow", "add", path, "deny-2", "approve")
	if code == 0 || sumWritten.MatchString(stdout) || !strings.Contains(stdout+stderr, `tool "add" denied`) {
		t.Fatalf("a resumed --allow overrode the inherited --deny: exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !hasOptionLine(stdout, "--deny", "from the thread", "add") {
		t.Errorf("the inherited deny is not in the options block:\n%s", stdout)
	}
	if !hasOptionLine(stdout, "--allow", "added by this resume", "add") {
		t.Errorf("the added allow is not in the options block:\n%s", stdout)
	}
	if !hasOptionLine(stdout, "--ask", "from the thread", "(unset)") {
		t.Errorf("a verdict with no rule is not reported as such:\n%s", stdout)
	}
	t.Logf("options block:\n%s", stdout)
}

// A deny one resume adds applies to that resume's half, and is recorded so
// the resume after it inherits it as well. The rules file allows add, so
// only the inherited deny stops the third call.
func TestAgentResumeAddedDenyIsInheritedByTheNextResume(t *testing.T) {
	home := t.TempDir()
	path := write(t, "threestep.yaml", threeStepDef)

	code, stdout, stderr := runCLI(t, home,
		"--permissions", allowAddFile(t),
		"--thread", "deny-3",
		"--set", "word=hello", "--set", "other=there", "--set", "a=2", "--set", "b=3",
		path)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}

	code, stdout, stderr = resumeCLI(t, home, "--deny", "add", path, "deny-3", "approve")
	if code != exitParked {
		t.Fatalf("first resume exit code = %d, want %d (parked on the second uppercase)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}
	if !hasOptionLine(stdout, "--deny", "added by this resume", "add") {
		t.Errorf("the first resume does not report the deny it added:\n%s", stdout)
	}

	code, stdout, stderr = resumeCLI(t, home, path, "deny-3", "approve")
	if code == 0 || sumWritten.MatchString(stdout) || !strings.Contains(stdout+stderr, `tool "add" denied`) {
		t.Fatalf("the second resume dropped the deny the first added: exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !hasOptionLine(stdout, "--deny", "from the thread", "add") {
		t.Errorf("the second resume does not report the deny as inherited:\n%s", stdout)
	}
}

// Recording what a resume added keeps what the thread already had: a
// resume that adds an unrelated allow and parks again leaves the run's
// deny in force for the resume after it.
func TestAgentResumeAddingARuleKeepsTheRunsDenyForTheNextResume(t *testing.T) {
	home := t.TempDir()
	path := write(t, "threestep.yaml", threeStepDef)

	code, stdout, stderr := runCLI(t, home,
		"--permissions", allowAddFile(t),
		"--deny", "add",
		"--thread", "deny-5",
		"--set", "word=hello", "--set", "other=there", "--set", "a=2", "--set", "b=3",
		path)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}

	code, stdout, stderr = resumeCLI(t, home, "--allow", "multiply", path, "deny-5", "approve")
	if code != exitParked {
		t.Fatalf("first resume exit code = %d, want %d (parked on the second uppercase)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}

	code, stdout, stderr = resumeCLI(t, home, path, "deny-5", "approve")
	if code == 0 || sumWritten.MatchString(stdout) || !strings.Contains(stdout+stderr, `tool "add" denied`) {
		t.Fatalf("recording the first resume's allow dropped the run's deny: exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !hasOptionLine(stdout, "--deny", "from the thread", "add") || !hasOptionLine(stdout, "--allow", "from the thread", "multiply") {
		t.Errorf("the second resume does not inherit both the run's deny and the first resume's allow:\n%s", stdout)
	}
}

// A deny added by a resume applies within that same resume, not only to
// the ones after it.
func TestAgentResumeAddedDenyAppliesToItsOwnHalf(t *testing.T) {
	home := t.TempDir()
	path := write(t, "twostep.yaml", twoStepDef)

	code, stdout, stderr := runCLI(t, home,
		"--permissions", allowAddFile(t),
		"--thread", "deny-4",
		"--set", "word=hello", "--set", "a=2", "--set", "b=3",
		path)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}
	code, stdout, stderr = resumeCLI(t, home, "--deny", "add", path, "deny-4", "approve")
	if code == 0 || sumWritten.MatchString(stdout) || !strings.Contains(stdout+stderr, `tool "add" denied`) {
		t.Fatalf("the resume's own --deny did not apply: exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
}

// An inherited --ask parks the resumed half again, as an ask, rather than
// letting the rules file's allow run the call.
func TestAgentResumeInheritedAskParksAgain(t *testing.T) {
	home := t.TempDir()
	path := write(t, "twostep.yaml", twoStepDef)

	code, stdout, stderr := runCLI(t, home,
		"--permissions", allowAddFile(t),
		"--ask", "add",
		"--thread", "ask-1",
		"--set", "word=hello", "--set", "a=2", "--set", "b=3",
		path)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}

	code, stdout, stderr = resumeCLI(t, home, path, "ask-1", "approve")
	if code != exitParked || sumWritten.MatchString(stdout) {
		t.Fatalf("the inherited ask did not park the resumed half: exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, "is waiting for a person") || !strings.Contains(stdout, "total (tool add)") {
		t.Errorf("the resume did not park on the add node:\n%s", stdout)
	}
	if !hasOptionLine(stdout, "--ask", "from the thread", "add") {
		t.Errorf("the inherited ask is not in the options block:\n%s", stdout)
	}
}

// dropFlagRulesColumn rewrites thread_options as an older build left it,
// with no flag_rules column, which is how a thread parked before rule
// flags were recorded reads back.
func dropFlagRulesColumn(t *testing.T, home string) {
	t.Helper()
	db, err := sqlitestore.Open(filepath.Join(home, checkpointsName))
	if err != nil {
		t.Fatalf("opening the checkpoint store: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`ALTER TABLE thread_options DROP COLUMN flag_rules`); err != nil {
		t.Fatalf("dropping flag_rules: %v", err)
	}
}

// A thread whose row an older build wrote reads, resumes, and warns that
// the run's rule flags were not recorded, since it may have had a --deny
// nothing here knows about.
func TestAgentResumeWarnsWhenTheRunsRulesWereNotRecorded(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	code, stdout, stderr := runCLI(t, home, "--thread", "old-rules", "--set", `parts=["ok"]`, path)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}
	dropFlagRulesColumn(t, home)

	code, stdout, stderr = resumeCLI(t, home, path, "old-rules", "approve")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	want := "thread old-rules: its run's --deny, --ask and --allow rules, if it had any, were not recorded and do not apply to this resume. Pass them again to keep them"
	if !strings.Contains(stderr, want) {
		t.Errorf("stderr does not warn the rules were not recorded:\n%s", stderr)
	}
	for _, flag := range []string{"--deny", "--ask", "--allow"} {
		if !hasOptionLine(stdout, flag, "not recorded", "(unset)") {
			t.Errorf("%s is not reported as not recorded:\n%s", flag, stdout)
		}
	}
	if got := optionLine(t, stdout, "--model-url"); !strings.Contains(got, "from the thread") {
		t.Errorf("the old row's other options are not inherited: %q", got)
	}
}

// A thread with no options row at all warns the same way.
func TestAgentResumeWarnsForAThreadWithNoStoredOptions(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	code, stdout, stderr := runCLI(t, home, "--thread", "no-row", "--set", `parts=["ok"]`, path)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}
	forgetThreadOptions(t, home, "no-row")

	code, stdout, stderr = resumeCLI(t, home, "--deny", "add", path, "no-row", "approve")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "were not recorded and do not apply to this resume") {
		t.Errorf("stderr does not warn the rules were not recorded:\n%s", stderr)
	}
	if !strings.Contains(stderr, "the rules this resume added apply to this resume only") {
		t.Errorf("stderr does not say the added rules are not kept:\n%s", stderr)
	}
}

// A thread that recorded no rule flags recorded an empty set, which is not
// the old-row case: no warning.
func TestAgentResumeOfAThreadThatRecordedNoRulesDoesNotWarn(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	code, stdout, stderr := runCLI(t, home, "--thread", "no-rules", "--set", `parts=["ok"]`, path)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}
	code, stdout, stderr = resumeCLI(t, home, path, "no-rules", "approve")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if strings.Contains(stderr, "were not recorded") {
		t.Errorf("a thread that recorded an empty set warns:\n%s", stderr)
	}
	for _, flag := range []string{"--deny", "--ask", "--allow"} {
		if !hasOptionLine(stdout, flag, "from the thread", "(unset)") {
			t.Errorf("%s is not reported as inherited and empty:\n%s", flag, stdout)
		}
	}
}

// The resume line a parked run prints names no rule flag, and pasting it
// still keeps the run's deny, because the deny is inherited.
func TestResumeHintKeepsTheRunsDeny(t *testing.T) {
	userHome(t)
	rules := allowAddFile(t)
	path := write(t, "twostep.yaml", twoStepDef)

	var out, errs bytes.Buffer
	if code := run([]string{"agent", "run", "--permissions", rules, "--deny", "add", "--thread", "hint-deny",
		"--set", "word=hello", "--set", "a=2", "--set", "b=3", path}, &out, &errs); code != exitParked {
		t.Fatalf("run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, out.String(), errs.String())
	}
	hint := pastedHint(t, out.String())
	if slices.Contains(hint, "--deny") {
		t.Errorf("the hint repeats the rule flags it should inherit: %q", hint)
	}
	out.Reset()
	errs.Reset()
	if hint[len(hint)-1] != "approve" {
		t.Fatalf("the hint does not answer approve: %q", hint)
	}
	code := run(hint, &out, &errs)
	if code == 0 || sumWritten.MatchString(out.String()) || !strings.Contains(out.String()+errs.String(), `tool "add" denied`) {
		t.Fatalf("pasting the hint dropped the run's deny: exit %d\nstdout:\n%s\nstderr:\n%s", code, out.String(), errs.String())
	}
}

// The daemon's resume calls the same resumeDefinition, so a run over the
// API with a deny parks, and its resume over the API still refuses the
// denied call.
func TestUpResumeKeepsTheRunsDeny(t *testing.T) {
	home := t.TempDir()
	path := write(t, "twostep.yaml", twoStepDef)
	client := backendServer(t, home)

	var run server.Report
	client.json("POST", "/runs?wait=true", `{"definition":`+quoted(path)+`,"thread":"api-deny","permissions":`+quoted(allowAddFile(t))+`,"deny":["add"],"set":["word=hello","a=2","b=3"]}`, &run)
	if run.Exit != exitParked {
		t.Fatalf("run exit = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", run.Exit, exitParked, run.Stdout, run.Stderr)
	}

	var resumed server.Report
	client.json("POST", "/threads/api-deny/resume?wait=true", `{"definition":`+quoted(path)+`,"route":"approve"}`, &resumed)
	if resumed.Exit == 0 || sumWritten.MatchString(resumed.Stdout) || !strings.Contains(resumed.Stdout+resumed.Stderr, `tool "add" denied`) {
		t.Fatalf("the API's resume ran the call the run denied: exit %d\nstdout:\n%s\nstderr:\n%s", resumed.Exit, resumed.Stdout, resumed.Stderr)
	}
	if !hasOptionLine(resumed.Stdout, "--deny", "from the thread", "add") {
		t.Errorf("the API's resume does not report the inherited deny:\n%s", resumed.Stdout)
	}
}

// The store keeps what a run recorded and what each resume added as one
// union, never removing a rule, and a row an older build wrote reads as
// unrecorded until something is added, and still after.
func TestOptionStoreRuleFlags(t *testing.T) {
	home := t.TempDir()
	store, err := openOptions(home)
	if err != nil {
		t.Fatalf("openOptions: %v", err)
	}
	defer store.Close()
	ctx := context.Background()

	if r, row, err := store.LoadRules(ctx, "never-ran"); err != nil || row || !r.RunUnrecorded {
		t.Fatalf("LoadRules of an unknown thread = %+v, row %v, err %v, want unrecorded with no row", r, row, err)
	}
	if ok, err := store.AddRules(ctx, "never-ran", flagRules{Deny: []string{"add"}}); err != nil || ok {
		t.Fatalf("AddRules invented a row: %v, %v", ok, err)
	}

	if err := store.Save(ctx, "t1", threadOptions{}, flagRules{Deny: []string{"add"}}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if ok, err := store.AddRules(ctx, "t1", flagRules{Deny: []string{"uppercase", "add"}, Allow: []string{"add"}}); err != nil || !ok {
		t.Fatalf("AddRules = %v, %v", ok, err)
	}
	got, row, err := store.LoadRules(ctx, "t1")
	if err != nil || !row {
		t.Fatalf("LoadRules = %v, %v", row, err)
	}
	want := flagRules{Deny: []string{"add", "uppercase"}, Ask: []string{}, Allow: []string{"add"}}
	if !slices.Equal(got.Deny, want.Deny) || !slices.Equal(got.Ask, want.Ask) || !slices.Equal(got.Allow, want.Allow) || got.RunUnrecorded {
		t.Errorf("LoadRules = %+v, want %+v", got, want)
	}

	if err := store.Save(ctx, "bare", threadOptions{}, flagRules{}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if r, _, err := store.LoadRules(ctx, "bare"); err != nil || r.RunUnrecorded || !r.empty() {
		t.Errorf("a run with no rule flags reads back as %+v, %v, want an empty recorded set", r, err)
	}

	if _, err := store.db.Exec(`UPDATE thread_options SET flag_rules = NULL WHERE thread_id = 'bare'`); err != nil {
		t.Fatalf("nulling: %v", err)
	}
	if r, row, _ := store.LoadRules(ctx, "bare"); !row || !r.RunUnrecorded {
		t.Errorf("a NULL flag_rules reads as %+v (row %v), want unrecorded", r, row)
	}
	if _, err := store.AddRules(ctx, "bare", flagRules{Ask: []string{"add"}}); err != nil {
		t.Fatalf("AddRules: %v", err)
	}
	if r, _, _ := store.LoadRules(ctx, "bare"); !r.RunUnrecorded || !slices.Equal(r.Ask, []string{"add"}) {
		t.Errorf("after adding to an unrecorded row: %+v, want the ask kept and still unrecorded", r)
	}
}

// A thread_options table an older build wrote, with neither added column,
// gains flag_rules as NULL, so its rows read as unrecorded.
func TestAnOldThreadOptionsRowReadsItsRulesAsUnrecorded(t *testing.T) {
	home := t.TempDir()
	db, err := sqlitestore.Open(filepath.Join(home, checkpointsName))
	if err != nil {
		t.Fatalf("opening the checkpoint store: %v", err)
	}
	if _, err := db.Exec(`
CREATE TABLE thread_options (
	thread_id    TEXT PRIMARY KEY,
	model_url    TEXT NOT NULL DEFAULT '',
	memory_dir   TEXT NOT NULL DEFAULT '',
	memory_group TEXT NOT NULL DEFAULT '',
	rules        TEXT NOT NULL DEFAULT '',
	models       TEXT NOT NULL DEFAULT ''
);
INSERT INTO thread_options (thread_id, model_url) VALUES ('old', 'http://studio:11434/v1');
`); err != nil {
		t.Fatalf("writing the old schema: %v", err)
	}
	db.Close()

	store, err := openOptions(home)
	if err != nil {
		t.Fatalf("openOptions over the old table: %v", err)
	}
	defer store.Close()
	r, row, err := store.LoadRules(context.Background(), "old")
	if err != nil || !row || !r.RunUnrecorded {
		t.Errorf("LoadRules = %+v, row %v, err %v, want an unrecorded row", r, row, err)
	}
}
