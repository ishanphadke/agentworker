package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// shoutDef is the graph the run tests drive: a function node whose write is
// the tool node's only input, the same seam cmd/agentworker's wiring test
// covers, reached here through the command line instead of through Go.
// "DEPLOY THE RELEASE" only exists if --set parsed, Start seeded, the
// function ran, its write merged, and the tool was allowed to run.
const shoutDef = `
version: v1
name: shout
entry: assemble

state:
  parts:  { type: array }
  brief:  string
  result: string

nodes:
  assemble:
    kind: function
    fn: assemble_brief
    args:
      parts: parts
    routes: [assembled]

  shout:
    kind: tool
    tool: uppercase
    args:
      text: brief

edges:
  assemble:
    assembled: shout
`

// write puts a definition in its own directory and returns the path, since
// the loader resolves subgraph sources relative to it.
func write(t *testing.T, name, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("writing %s: %v", name, err)
	}
	return path
}

// runCLI drives the command the way main does, with a home directory of its
// own so no test touches the user's real one.
func runCLI(t *testing.T, home string, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errs bytes.Buffer
	full := append([]string{"agent", "run", "--home", home}, args...)
	code = run(full, &out, &errs)
	return code, out.String(), errs.String()
}

func TestAgentRunExecutesFunctionAndToolNodes(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	code, stdout, stderr := runCLI(t, home,
		"--allow", "uppercase(ship it*)",
		"--set", `parts=["ship it","tests pass"]`,
		path)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	// JSON, so a string is visibly a string and the join the function node
	// did is visible rather than rendered away.
	if !strings.Contains(stdout, `"SHIP IT\n\nTESTS PASS"`) {
		t.Errorf("stdout does not report the tool node's write:\n%s", stdout)
	}
	if !strings.Contains(stdout, "succeeded") {
		t.Errorf("stdout does not say the run succeeded:\n%s", stdout)
	}
}

func TestAgentRunWritesItsStoresUnderHome(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	code, stdout, stderr := runCLI(t, home,
		"--allow", "uppercase",
		"--set", `parts=["ok"]`,
		path)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}

	for _, name := range []string{"checkpoints.db", "spans.db"} {
		if _, err := os.Stat(filepath.Join(home, name)); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	// Where a local-first tool put its databases is not something a user
	// should have to guess at, so the run says.
	if !strings.Contains(stdout, home) {
		t.Errorf("stdout does not say where the state went:\n%s", stdout)
	}

	// The definition's own directory stays clean: nothing about running a
	// graph should leave a database next to the file that describes it.
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatalf("reading the definition's directory: %v", err)
	}
	if len(entries) != 1 {
		t.Errorf("the definition's directory holds %d entries, want only the definition", len(entries))
	}
}

func TestAgentRunParksOnAPermissionAsk(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	// No rule matches, and no rule means ask, which parks the run.
	code, stdout, stderr := runCLI(t, home,
		"--thread", "parked-1",
		"--set", `parts=["ok"]`,
		path)

	if code != exitParked {
		t.Fatalf("exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}
	for _, want := range []string{"parked-1", "shout", "approve", "deny"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("stdout does not mention %q, which a resume needs:\n%s", want, stdout)
		}
	}
	// Approve is keyed on the checkpoint the question was rendered from, so
	// the sequence number has to be in the report or the answer is
	// unmakeable.
	if !strings.Contains(stdout, "checkpoint") {
		t.Errorf("stdout does not report the checkpoint an answer is given against:\n%s", stdout)
	}
}

const humanDef = `
version: v1
name: gate
entry: assemble

state:
  parts: { type: array }
  brief: string

nodes:
  assemble:
    kind: function
    fn: assemble_brief
    args:
      parts: parts
    routes: [assembled]

  approver:
    kind: human
    prompt: Ship the release?
    routes: [approve, reject]

  ship:
    kind: function
    fn: record_empty_window

  stop:
    kind: function
    fn: record_empty_window

edges:
  assemble:
    assembled: approver
  approver:
    approve: ship
    reject: stop
`

func TestAgentRunParksOnAHumanNode(t *testing.T) {
	home := t.TempDir()
	path := write(t, "gate.yaml", humanDef)

	code, stdout, stderr := runCLI(t, home,
		"--thread", "gate-1",
		"--set", `parts=["ok"]`,
		path)

	if code != exitParked {
		t.Fatalf("exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}
	// A human node's choices are the routes its author declared, not the
	// approve/deny a permission ask takes.
	for _, want := range []string{"gate-1", "approver", "approve", "reject", "Ship the release?"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("stdout does not mention %q:\n%s", want, stdout)
		}
	}
}

func TestAgentRunRejectsAnUndeclaredChannel(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	code, stdout, stderr := runCLI(t, home, "--set", "nowhere=1", path)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "nowhere") || !strings.Contains(stderr, "does not declare") {
		t.Errorf("stderr does not name the undeclared channel:\n%s", stderr)
	}
}

func TestAgentRunRejectsAValueOfTheWrongType(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	code, stdout, stderr := runCLI(t, home, "--set", "parts=ok", path)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "parts") || !strings.Contains(stderr, "array") {
		t.Errorf("stderr does not say what shape the channel wanted:\n%s", stderr)
	}
}

func TestAgentRunRefusesAThreadThatAlreadyExists(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	args := []string{"--thread", "twice", "--allow", "uppercase", "--set", `parts=["ok"]`, path}
	if code, _, stderr := runCLI(t, home, args...); code != 0 {
		t.Fatalf("first run exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}

	code, stdout, stderr := runCLI(t, home, args...)
	if code != 1 {
		t.Fatalf("second run exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "twice") || !strings.Contains(stderr, "already") {
		t.Errorf("stderr does not say the thread is taken:\n%s", stderr)
	}
}

func TestAgentRunReadsRulesFromTheHomeDirectory(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	rules := filepath.Join(home, "permissions.yaml")
	if err := os.WriteFile(rules, []byte("allow:\n  - uppercase\n"), 0o600); err != nil {
		t.Fatalf("writing rules: %v", err)
	}

	code, stdout, stderr := runCLI(t, home, "--set", `parts=["ok"]`, path)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0: the rules file did not allow the call\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, "OK") {
		t.Errorf("stdout does not report the tool's write:\n%s", stdout)
	}
}

func TestAgentRunDenyBeatsAnAllowFlag(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	// Precedence is by category and never by specificity, so a bare deny
	// wins over a scoped allow however exact the allow is.
	code, stdout, stderr := runCLI(t, home,
		"--deny", "uppercase",
		"--allow", "uppercase(ok)",
		"--set", `parts=["ok"]`,
		path)

	if code != 1 {
		t.Fatalf("exit code = %d, want 1: the denied call ran\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "denied") {
		t.Errorf("stderr does not say the call was denied:\n%s", stderr)
	}
}

func TestAgentRunReportsTheNodeAFailingRunStoppedAt(t *testing.T) {
	home := t.TempDir()
	// assemble_brief joins strings, so numbers fail it, and the node has no
	// error route to take.
	path := write(t, "shout.yaml", shoutDef)

	code, stdout, stderr := runCLI(t, home, "--set", "parts=[1,2]", path)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "assemble") {
		t.Errorf("stderr does not name the node the run stopped at:\n%s", stderr)
	}
}

const modelDef = `
version: v1
name: summarize
entry: think

state:
  summary: string

nodes:
  think:
    kind: model
    model: fast
    prompt: Summarize the release.
    output_schema:
      type: object
      properties:
        summary: { type: string }
      required: [summary]
    outputs:
      summary: summary
`

// TestAgentRunDispatchesModelNodes proves KindModel is wired to a real
// models.Runner and that --model-url is what points it somewhere. The
// server here is httptest, not a model: the point is the dispatch and the
// flag, and a test that needed an endpoint would be a test nobody can run.
func TestAgentRunDispatchesModelNodes(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat/completions" {
			t.Errorf("model request went to %q, want /chat/completions", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"choices":[{"message":{"content":"{\"summary\":\"shipped\"}"}}]}`))
	}))
	t.Cleanup(server.Close)

	home := t.TempDir()
	path := write(t, "summarize.yaml", modelDef)

	code, stdout, stderr := runCLI(t, home, "--model-url", server.URL, path)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, "shipped") {
		t.Errorf("stdout does not carry the model node's write:\n%s", stdout)
	}
}

func TestAgentRunReportsABadDefinitionTheWayValidateDoes(t *testing.T) {
	home := t.TempDir()
	path := write(t, "broken.yaml", "version: v1\nname: broken\nentry: nowhere\nnodes:\n  a: { kind: function, fn: step }\n")

	code, _, stderr := runCLI(t, home, path)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
	if !strings.Contains(stderr, "failed validation") {
		t.Errorf("stderr does not use validate's wording for a bad graph:\n%s", stderr)
	}
}

func TestAgentRunUsage(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{name: "no path", args: []string{"agent", "run"}},
		{name: "two paths", args: []string{"agent", "run", "a.yaml", "b.yaml"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := run(tt.args, &stdout, &stderr); code != 2 {
				t.Errorf("exit code = %d, want 2", code)
			}
			if !strings.Contains(stderr.String(), "usage: agentworker agent run") {
				t.Errorf("stderr = %q, want the usage line", stderr.String())
			}
		})
	}
}
