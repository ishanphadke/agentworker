package main

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/sqlitestore"
)

// memResumeDef parks before it writes: a human gate, and only past it the
// update_memory call. It is the shape agentworker-jes's first gap is about,
// since the memory tool has to be registered by the invocation that
// resumes rather than by the one that parked.
const memResumeDef = `
version: v1
name: memresume
entry: gate

state:
  group:        string
  tier:         string
  label:        string
  content:      string
  memory_write: object
  digest:       string

nodes:
  gate:
    kind: human
    prompt: Write down what the run learned?
    routes: [keep, drop]

  remember:
    kind: tool
    tool: update_memory
    args:
      group: group
      tier: tier
      label: label
      content: content

  skip:
    kind: function
    fn: record_empty_window

edges:
  gate:
    keep: remember
    drop: skip
`

// twoStepDef asks about two different surfaces in sequence: the first is
// what the run parks on, and the second is one a rules file can allow. So
// whether the resumed half of the run is judged by the same rules the first
// half was is visible in whether it parks a second time.
const twoStepDef = `
version: v1
name: twostep
entry: shout

state:
  word:   string
  result: string
  a:      { type: integer }
  b:      { type: integer }
  sum:    { type: integer }

nodes:
  shout:
    kind: tool
    tool: uppercase
    args:
      text: word
    routes: [next]

  total:
    kind: tool
    tool: add
    args:
      a: a
      b: b

edges:
  shout:
    next: total
`

// sumsDef is one tool node writing one integer channel, which is the
// smallest graph a reducer edit can corrupt: "add" writes the value the
// channel should hold, so switching the channel to the add reducer while
// the run is parked makes that value compound with what is already there.
const sumsDef = `
version: v1
name: sums
entry: total

state:
  a:   { type: integer }
  b:   { type: integer }
  sum: { type: integer }

nodes:
  total:
    kind: tool
    tool: add
    args:
      a: a
      b: b
`

// sumsAddReducerDef is sumsDef with sum switched to the add reducer, the
// edit a person makes to the definition while the thread waits.
const sumsAddReducerDef = `
version: v1
name: sums
entry: total

state:
  a:   { type: integer }
  b:   { type: integer }
  sum: { type: integer, reducer: add }

nodes:
  total:
    kind: tool
    tool: add
    args:
      a: a
      b: b
`

// TestAgentResumeInheritsTheRunsModelURL is the agent-node half of the
// acceptance criteria: a loop that hits an Ask mid-iteration is resumed
// through the CLI and reaches the endpoint the run used, not the default.
func TestAgentResumeInheritsTheRunsModelURL(t *testing.T) {
	home := t.TempDir()
	path := write(t, "agent.yaml", agentWiringGraph)

	model := &scriptedModel{replies: []string{
		toolCallReply("call_1", "uppercase", `{"text":"hello"}`, 40, 10),
		textReply("Done: HELLO.", 60, 8),
	}}
	url := model.start(t)

	// No permission rules, so the loop's tool call is an ask and the node
	// parks mid-iteration with its conversation in the checkpoint.
	code, stdout, stderr := runCLI(t, home, "--model-url", url, "--thread", "agent-1", path)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}

	// Bare resume: nothing on the command line says where the model is,
	// so finishing the loop depends on inheriting the run's endpoint.
	code, stdout, stderr = resumeCLI(t, home, path, "agent-1", "approve")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, `"HELLO"`) {
		t.Errorf("stdout does not carry the approved tool call's write:\n%s", stdout)
	}
	if got := len(model.requests()); got != 2 {
		t.Fatalf("the run's model server was called %d times, want 2: the resumed loop asked a different endpoint", got)
	}
}

// The models file is inherited too, so the resumed half of a loop resolves
// the node's alias to the same concrete model the parked half did. The
// endpoint is passed explicitly here, which leaves the alias table as the
// only thing under test.
func TestAgentResumeInheritsTheRunsModelsFile(t *testing.T) {
	home := t.TempDir()
	path := write(t, "agent.yaml", agentWiringGraph)

	model := &scriptedModel{replies: []string{
		toolCallReply("call_1", "uppercase", `{"text":"hello"}`, 40, 10),
		textReply("Done: HELLO.", 60, 8),
	}}
	url := model.start(t)

	models := filepath.Join(t.TempDir(), "models.yaml")
	if err := os.WriteFile(models, []byte("aliases:\n  smart: scripted-model\n"), 0o600); err != nil {
		t.Fatalf("writing the models file: %v", err)
	}

	code, stdout, stderr := runCLI(t, home,
		"--model-url", url, "--models", models, "--thread", "agent-2", path)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}

	code, stdout, stderr = resumeCLI(t, home, "--model-url", url, path, "agent-2", "approve")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	reqs := model.requests()
	if len(reqs) != 2 {
		t.Fatalf("the model server was called %d times, want 2", len(reqs))
	}
	if reqs[1]["model"] != "scripted-model" {
		t.Errorf("the resumed loop asked for model %v, want %q: the run's alias table was not inherited", reqs[1]["model"], "scripted-model")
	}
}

// A flag given on the command line wins over the one the thread stored, so
// a person whose model server moved can point the rest of the run at the
// new one.
func TestAgentResumeCommandLineModelURLOverridesTheThreads(t *testing.T) {
	home := t.TempDir()
	path := write(t, "agent.yaml", agentWiringGraph)

	parked := &scriptedModel{replies: []string{
		toolCallReply("call_1", "uppercase", `{"text":"hello"}`, 40, 10),
	}}
	moved := &scriptedModel{replies: []string{
		textReply("Done: HELLO.", 60, 8),
	}}
	parkedURL, movedURL := parked.start(t), moved.start(t)

	code, stdout, stderr := runCLI(t, home, "--model-url", parkedURL, "--thread", "agent-3", path)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}

	code, stdout, stderr = resumeCLI(t, home, "--model-url", movedURL, path, "agent-3", "approve")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if got := len(moved.requests()); got != 1 {
		t.Errorf("the endpoint named on the command line was called %d times, want 1", got)
	}
	if got := len(parked.requests()); got != 1 {
		t.Errorf("the endpoint the run stored was called %d times, want 1: the override did not take", got)
	}
}

// The memory flags are inherited, so a thread parked before its memory
// call resumes with the memory tools registered and its write settles into
// the group on completion. Without inheritance this is the ordinary
// unregistered-tool failure the bug report names.
func TestAgentResumeInheritsTheRunsMemoryFlags(t *testing.T) {
	home := t.TempDir()
	memDir := t.TempDir()
	path := write(t, "memresume.yaml", memResumeDef)

	code, stdout, stderr := runCLI(t, home,
		append(memoryArgs(memDir, "memresume-1", "learned after the gate"), path)...)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}

	code, stdout, stderr = resumeCLI(t, home, path, "memresume-1", "keep")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	ctx := context.Background()
	s := openStore(t, memDir)
	blocks, err := s.Blocks(ctx, "notes")
	if err != nil {
		t.Fatalf("Blocks(group): %v", err)
	}
	if len(blocks) != 1 || blocks[0].Label != "persona" || blocks[0].Content != "learned after the gate" {
		t.Errorf("group blocks = %v, want the block the resumed run wrote and completion merged", blocks)
	}
	runs, err := s.RunsForThread(ctx, "memresume-1")
	if err != nil {
		t.Fatalf("RunsForThread: %v", err)
	}
	if len(runs) != 0 {
		t.Errorf("thread still has run branches %v, want none: the resumed run never settled its memory", runs)
	}
}

// The rules the run was judged under are the rules it finishes under: the
// file the run named is inherited, so the second ask it allows does not
// park the resumed half of the run.
func TestAgentResumeInheritsThePermissionsFile(t *testing.T) {
	home := t.TempDir()
	path := write(t, "twostep.yaml", twoStepDef)

	rules := filepath.Join(t.TempDir(), "rules.yaml")
	if err := os.WriteFile(rules, []byte("allow:\n  - add\n"), 0o600); err != nil {
		t.Fatalf("writing the rules file: %v", err)
	}

	code, stdout, stderr := runCLI(t, home,
		"--permissions", rules,
		"--thread", "two-1",
		"--set", "word=hello", "--set", "a=2", "--set", "b=3",
		path)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}

	code, stdout, stderr = resumeCLI(t, home, path, "two-1", "approve")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (the inherited rules allow the second call)\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !regexp.MustCompile(`sum\s+= 5`).MatchString(stdout) {
		t.Errorf("stdout does not carry the second tool's write:\n%s", stdout)
	}
}

// What a resume inherited is reported rather than applied silently: a
// resume that took every value from the thread still says so, flag by
// flag, because nothing said and nothing inherited must not look alike.
func TestAgentResumeReportsWhatItInherited(t *testing.T) {
	home := t.TempDir()
	memDir := t.TempDir()
	path := write(t, "memresume.yaml", memResumeDef)

	code, stdout, stderr := runCLI(t, home,
		append(memoryArgs(memDir, "report-1", "learned after the gate"),
			"--model-url", "http://127.0.0.1:9/v1",
			path)...)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}

	code, stdout, stderr = resumeCLI(t, home, path, "report-1", "drop")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	if !strings.Contains(stdout, "runtime options for thread report-1") {
		t.Errorf("stdout does not head the runtime options block:\n%s", stdout)
	}
	for _, tc := range []struct{ flag, source, value string }{
		{"--model-url", "from the thread", "http://127.0.0.1:9/v1"},
		{"--memory-dir", "from the thread", memDir},
		{"--memory-group", "from the thread", "notes"},
		{"--permissions", "from the thread", "(unset)"},
		{"--models", "from the thread", "(unset)"},
	} {
		line := optionLine(t, stdout, tc.flag)
		if !strings.Contains(line, tc.source) {
			t.Errorf("%s does not say where its value came from: %q, want %q", tc.flag, line, tc.source)
		}
		if !strings.Contains(line, tc.value) {
			t.Errorf("%s does not report its value: %q, want %q", tc.flag, line, tc.value)
		}
	}
}

// A flag from the command line is reported as that, so a person can tell
// the value they just passed from the one the run left behind.
func TestAgentResumeReportsACommandLineFlagAsSuch(t *testing.T) {
	home := t.TempDir()
	path := write(t, "twostep.yaml", twoStepDef)

	rules := filepath.Join(t.TempDir(), "rules.yaml")
	if err := os.WriteFile(rules, []byte("allow:\n  - add\n"), 0o600); err != nil {
		t.Fatalf("writing the rules file: %v", err)
	}

	code, stdout, stderr := runCLI(t, home,
		"--thread", "report-2",
		"--set", "word=hello", "--set", "a=2", "--set", "b=3",
		path)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}

	code, stdout, stderr = resumeCLI(t, home, "--permissions", rules, path, "report-2", "approve")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	line := optionLine(t, stdout, "--permissions")
	if !strings.Contains(line, "from the command line") || !strings.Contains(line, rules) {
		t.Errorf("--permissions is not reported as coming from the command line: %q", line)
	}
	if got := optionLine(t, stdout, "--model-url"); !strings.Contains(got, "from the thread") {
		t.Errorf("--model-url is not reported as inherited: %q", got)
	}
}

// A thread with no stored options is the state of every thread parked
// before this existed. The block still prints, saying per flag that there
// was nothing to inherit, rather than going silent.
func TestAgentResumeReportsAThreadWithNoStoredOptions(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	code, stdout, stderr := runCLI(t, home, "--thread", "old-1", "--set", `parts=["ok"]`, path)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}
	forgetThreadOptions(t, home, "old-1")

	code, stdout, stderr = resumeCLI(t, home, path, "old-1", "approve")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, "runtime options for thread old-1") {
		t.Errorf("stdout does not head the runtime options block:\n%s", stdout)
	}
	for _, flag := range []string{"--model-url", "--memory-dir", "--memory-group", "--permissions", "--models"} {
		line := optionLine(t, stdout, flag)
		if !strings.Contains(line, "not recorded") {
			t.Errorf("%s does not say the thread recorded nothing: %q", flag, line)
		}
	}
}

// forgetThreadOptions drops what a run stored for a thread, which is how a
// thread parked by a build without this feature reads back.
func forgetThreadOptions(t *testing.T, home, thread string) {
	t.Helper()
	db, err := sqlitestore.Open(filepath.Join(home, "checkpoints.db"))
	if err != nil {
		t.Fatalf("opening the checkpoint store: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`DELETE FROM thread_options WHERE thread_id = ?`, thread); err != nil {
		t.Fatalf("forgetting thread %q's options: %v", thread, err)
	}
}

// A channel edited while the thread waited is the corruption resume had no
// guard against: the fingerprint deliberately ignores reducers, so Approve
// admits the answer, and without a contract pass the tool's absolute write
// compounds into the add reducer. Resume refuses instead, before Approve
// records anything.
func TestAgentResumeRefusesAChangedChannelReducer(t *testing.T) {
	home := t.TempDir()
	path := write(t, "sums.yaml", sumsDef)

	code, stdout, stderr := runCLI(t, home,
		"--thread", "sum-1",
		"--set", "a=2", "--set", "b=3", "--set", "sum=5",
		path)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}

	// The edit lands while the person decides.
	if err := os.WriteFile(path, []byte(sumsAddReducerDef), 0o600); err != nil {
		t.Fatalf("editing the definition: %v", err)
	}

	code, stdout, stderr = resumeCLI(t, home, path, "sum-1", "approve")
	if code != 1 {
		t.Fatalf("exit code = %d, want 1 (refused)\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "failed contract validation") {
		t.Errorf("stderr does not report the contract failure:\n%s", stderr)
	}
	if !strings.Contains(stderr, "add reducer") {
		t.Errorf("stderr does not name the reducer the write cannot go into:\n%s", stderr)
	}

	// Nothing was written: the thread is still waiting, so the answer can
	// still be given against the definition it was asked under.
	checkpoints, err := engine.OpenSQLite(filepath.Join(home, "checkpoints.db"))
	if err != nil {
		t.Fatalf("opening the checkpoint store: %v", err)
	}
	defer checkpoints.Close()
	latest, err := checkpoints.Latest(context.Background(), "sum-1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if latest.Status != engine.StatusAwaitingApproval {
		t.Errorf("thread is %s, want still awaiting approval: the refusal wrote a checkpoint", latest.Status)
	}
	if sum, _ := latest.State.Get("sum"); sum != int64(5) {
		t.Errorf("sum = %#v, want 5 unchanged", sum)
	}
}

// Memory still takes both halves, but the pairing is judged after the
// merge: a resume naming only the directory is complete when the thread
// recorded the group, which is the ordinary way to point a resumed run at
// a store that moved.
func TestAgentResumeMemoryFlagsPairAcrossTheMerge(t *testing.T) {
	home := t.TempDir()
	memDir := t.TempDir()
	path := write(t, "memresume.yaml", memResumeDef)

	code, stdout, stderr := runCLI(t, home,
		append(memoryArgs(memDir, "pair-1", "learned after the gate"), path)...)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}

	code, stdout, stderr = resumeCLI(t, home, "--memory-dir", memDir, path, "pair-1", "keep")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0: the group should have been inherited\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if line := optionLine(t, stdout, "--memory-dir"); !strings.Contains(line, "from the command line") {
		t.Errorf("--memory-dir is not reported as passed: %q", line)
	}
	if line := optionLine(t, stdout, "--memory-group"); !strings.Contains(line, "from the thread") {
		t.Errorf("--memory-group is not reported as inherited: %q", line)
	}
}

// The other half of that pairing: a directory with no group on either side
// configures nothing, and is a usage error rather than a run with memory
// half wired.
func TestAgentResumeMemoryDirWithoutAGroupIsAUsageError(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	code, stdout, stderr := runCLI(t, home, "--thread", "pair-2", "--set", `parts=["ok"]`, path)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}

	code, stdout, stderr = resumeCLI(t, home, "--memory-dir", t.TempDir(), path, "pair-2", "approve")
	if code != 2 {
		t.Fatalf("exit code = %d, want 2 (usage)\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "--memory-dir") || !strings.Contains(stderr, "--memory-group") {
		t.Errorf("stderr does not name both memory flags:\n%s", stderr)
	}
}
