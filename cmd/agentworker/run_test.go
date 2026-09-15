package main

import (
	"bytes"
	"context"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/memory"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/tools"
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

// A parked ask says what the call would do, in the words the permission
// rules judged it by, so the person deciding sees the call and not only the
// node that wants to make it. A human node has a prompt instead and carries
// no surface, so its report has no line for one.
func TestAgentRunReportsTheSurfaceAParkedAskWouldRun(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	code, stdout, stderr := runCLI(t, home,
		"--thread", "parked-1",
		"--set", `parts=["hello, world"]`,
		path)
	if code != exitParked {
		t.Fatalf("exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}
	if !strings.Contains(stdout, "  surface    hello, world\n") {
		t.Errorf("stdout does not show the surface the ask would run:\n%s", stdout)
	}

	gate := write(t, "gate.yaml", humanDef)
	code, stdout, stderr = runCLI(t, home,
		"--thread", "gate-1",
		"--set", `parts=["ok"]`,
		gate)
	if code != exitParked {
		t.Fatalf("exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}
	if strings.Contains(stdout, "surface") {
		t.Errorf("stdout shows a surface line for a human node, which has none:\n%s", stdout)
	}
}

const humanDef = `
version: v1
name: gate
entry: assemble

state:
  parts:  { type: array }
  brief:  string
  digest: string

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

// parkThread writes the checkpoint an earlier invocation would have left
// behind when it parked: a thread waiting on node, stamped at parkedAt.
// It goes through the same store agent run opens, so the sweep sees
// exactly what a real parked run leaves on disk.
func parkThread(t *testing.T, home, thread, node string, parkedAt time.Time) {
	t.Helper()
	cp, err := engine.OpenSQLite(filepath.Join(home, "checkpoints.db"))
	if err != nil {
		t.Fatalf("opening the checkpoint store: %v", err)
	}
	defer cp.Close()
	_, err = cp.Save(context.Background(), &engine.Checkpoint{
		ThreadID:  thread,
		Status:    engine.StatusAwaitingApproval,
		Node:      node,
		CreatedAt: parkedAt,
	})
	if err != nil {
		t.Fatalf("parking thread %s: %v", thread, err)
	}
}

// threadStatus reads back where a thread stands after a run, from the
// same store.
func threadStatus(t *testing.T, home, thread string) engine.RunStatus {
	t.Helper()
	cp, err := engine.OpenSQLite(filepath.Join(home, "checkpoints.db"))
	if err != nil {
		t.Fatalf("opening the checkpoint store: %v", err)
	}
	defer cp.Close()
	latest, err := cp.Latest(context.Background(), thread)
	if err != nil {
		t.Fatalf("reading thread %s: %v", thread, err)
	}
	return latest.Status
}

// TestAgentRunExpiresStaleParkedThreadsOnStartup is agentworker-bo2's
// interim: nothing else runs the approval sweep yet, so agent run runs it
// against its own store before each run, and a thread parked longer than
// engine.DefaultApprovalExpiry is abandoned instead of waiting forever.
// A thread parked an hour ago is left alone, and a run that expires
// nothing says nothing about it.
func TestAgentRunExpiresStaleParkedThreadsOnStartup(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	parkThread(t, home, "stale", "shout", time.Now().Add(-4*24*time.Hour))
	parkThread(t, home, "fresh", "shout", time.Now().Add(-time.Hour))

	code, stdout, stderr := runCLI(t, home,
		"--thread", "later",
		"--allow", "uppercase",
		"--set", `parts=["ok"]`,
		path)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	if got := threadStatus(t, home, "stale"); got != engine.StatusApprovalAbandoned {
		t.Errorf("thread parked four days ago is %v after agent run started, want approval_abandoned", got)
	}
	if got := threadStatus(t, home, "fresh"); got != engine.StatusAwaitingApproval {
		t.Errorf("thread parked an hour ago is %v after agent run started, want it left awaiting_approval", got)
	}
	// What the sweep changed is reported, since a thread that was waiting
	// for a person and no longer is deserves a line.
	if !strings.Contains(stderr, "stale") {
		t.Errorf("stderr does not name the thread the sweep abandoned:\n%s", stderr)
	}
	if strings.Contains(stderr, "fresh") {
		t.Errorf("stderr names a thread the sweep left alone:\n%s", stderr)
	}

	// Nothing left to expire, so the next run has nothing to say about it.
	code, _, stderr = runCLI(t, home,
		"--thread", "later-still",
		"--allow", "uppercase",
		"--set", `parts=["ok"]`,
		path)
	if code != 0 {
		t.Fatalf("second run exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if stderr != "" {
		t.Errorf("a run that expired nothing wrote to stderr:\n%s", stderr)
	}
}

// docRootDef reads one document and stops. It is the smallest graph that
// exercises where document_extract is rooted, with no model and no memory
// in the way.
const docRootDef = `
version: v1
name: docroot
entry: read

state:
  doc:         string
  ingest_text: string

nodes:
  read:
    kind: tool
    tool: document_extract
    args:
      document: doc
`

// The file-read grant belongs to the agent definition, not to whatever
// directory a shell happened to be in: an operator asking what a
// definition may read should be able to answer it by looking at where the
// definition lives, and the answer must not change when the same
// definition is run from somewhere else. So the root is the definition's
// own directory, and running from $HOME does not hand a model-aimable
// reader every .md and .txt beneath it.
func TestDocumentExtractIsRootedAtTheDefinitionsDirectory(t *testing.T) {
	defs := t.TempDir()
	if err := os.WriteFile(filepath.Join(defs, "probe.yaml"), []byte(docRootDef), 0o600); err != nil {
		t.Fatalf("writing the definition: %v", err)
	}
	if err := os.WriteFile(filepath.Join(defs, "beside-the-definition.md"), []byte("read me\n"), 0o600); err != nil {
		t.Fatalf("writing the document: %v", err)
	}

	// The shell is somewhere else entirely, and what is under it is not
	// the definition's to read.
	shell := t.TempDir()
	if err := os.WriteFile(filepath.Join(shell, "beside-the-shell.md"), []byte("not the definition's\n"), 0o600); err != nil {
		t.Fatalf("writing the decoy: %v", err)
	}
	t.Chdir(shell)

	path := filepath.Join(defs, "probe.yaml")

	code, stdout, stderr := runCLI(t, t.TempDir(),
		"--allow", "document_extract(*)",
		"--set", "doc=beside-the-definition.md",
		path)
	if code != 0 {
		t.Errorf("reading the document next to the definition exited %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, "read me") {
		t.Errorf("stdout does not carry the document next to the definition:\n%s", stdout)
	}

	code, stdout, stderr = runCLI(t, t.TempDir(),
		"--allow", "document_extract(*)",
		"--set", "doc=beside-the-shell.md",
		path)
	if code == 0 {
		t.Errorf("reading a document under the working directory exited 0, want a refusal: the working directory is not the grant\nstdout:\n%s", stdout)
	}
	if strings.Contains(stdout, "not the definition's") {
		t.Errorf("the working directory's file was read:\n%s", stdout)
	}
	_ = stderr
}

// agent run and agent validate must agree, and for a while they did not:
// validate refused a builtin called without an arg it reads, and run
// loaded the same graph and died at that node mid-execution, which is the
// late failure contract validation exists to prevent. This pins that the
// one command that runs a graph applies the same check before it starts.
func TestAgentRunRefusesAMiscalledBuiltinBeforeItStarts(t *testing.T) {
	const def = `
version: v1
name: miscalled
entry: check
state:
  version:   string
  changelog: string
  failures:  { type: array, reducer: append }
nodes:
  check:
    kind: function
    fn: changelog_has_entry
    args:
      release: version
    routes: [present, missing]
edges:
  check:
    present: check
    missing: check
`
	home := t.TempDir()
	path := write(t, "miscalled.yaml", def)

	code, _, stderr := runCLI(t, home, "--set", "version=v1", path)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1: a miscalled builtin must be refused, not run\nstderr:\n%s", code, stderr)
	}
	if !strings.Contains(stderr, "failed contract validation") {
		t.Errorf("stderr does not say contract validation failed:\n%s", stderr)
	}
	if !strings.Contains(stderr, `does not map arg "changelog"`) {
		t.Errorf("stderr does not name the missing arg:\n%s", stderr)
	}
	if strings.Contains(stderr, "failed at node") {
		t.Errorf("the run started and died at the node, which is the late failure this exists to prevent:\n%s", stderr)
	}
}

// exactDef declares the two channel shapes --set reads as JSON, and a node
// that writes neither, so what comes back out of the store is what --set
// put in.
const exactDef = `
version: v1
name: exact
entry: note

state:
  rows:   { type: array }
  meta:   { type: object }
  digest: string

nodes:
  note:
    kind: function
    fn: record_empty_window
`

// threadState reads a thread's newest state back out of the store agent
// run wrote, which is the only view of what a checkpoint round trip kept.
func threadState(t *testing.T, home, thread string) *engine.State {
	t.Helper()
	cp, err := engine.OpenSQLite(filepath.Join(home, "checkpoints.db"))
	if err != nil {
		t.Fatalf("opening the checkpoint store: %v", err)
	}
	defer cp.Close()
	latest, err := cp.Latest(context.Background(), thread)
	if err != nil {
		t.Fatalf("reading thread %s: %v", thread, err)
	}
	return latest.State
}

// An array or object --set value is JSON, and a plain json.Unmarshal reads
// every number in it as a float64, so an integer past 2^53 was rounded to
// its neighbour at the command line, before the store ever saw it. The
// store reads a number back as the digits it was stored as, and the entry
// point now reads --set under that same rule (engine.DecodeChannelValue),
// so the id a person typed is the id the run holds.
func TestAgentRunKeepsALargeIntegerInsideAnArrayOrObjectExact(t *testing.T) {
	home := t.TempDir()
	path := write(t, "exact.yaml", exactDef)

	code, stdout, stderr := runCLI(t, home,
		"--thread", "exact-1",
		"--set", `rows=[{"id":9007199254740993}]`,
		"--set", `meta={"id":9007199254740993}`,
		path)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	const want = int64(9007199254740993)
	s := threadState(t, home, "exact-1")
	if rows, _ := s.Get("rows"); !reflect.DeepEqual(rows, []any{map[string]any{"id": want}}) {
		t.Errorf("rows read back as %#v, want the id exact at %d", rows, want)
	}
	if meta, _ := s.Get("meta"); !reflect.DeepEqual(meta, map[string]any{"id": want}) {
		t.Errorf("meta read back as %#v, want the id exact at %d", meta, want)
	}
}

// Valid JSON of the wrong shape is refused the way text that is not JSON
// is, naming the shape the channel wanted.
func TestAgentRunRejectsJSONOfTheWrongShape(t *testing.T) {
	home := t.TempDir()
	path := write(t, "exact.yaml", exactDef)

	for _, set := range []string{`rows={"id":1}`, `meta=[1]`, `rows=null`} {
		t.Run(set, func(t *testing.T) {
			code, stdout, stderr := runCLI(t, home, "--set", set, path)
			if code != 1 {
				t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
			}
			name, _, _ := strings.Cut(set, "=")
			shape := map[string]string{"rows": "array", "meta": "object"}[name]
			if !strings.Contains(stderr, name) || !strings.Contains(stderr, shape) {
				t.Errorf("stderr does not say channel %q wanted an %s:\n%s", name, shape, stderr)
			}
		})
	}
}

// keepAllDef is shoutDef under the one retention choice an author can make
// for a success: keep every step. pruneFailuresDef is the mirror, the one
// choice they can make for a failure.
const keepAllDef = shoutDef + `
retention:
  on_success: keep_all
`

const pruneFailuresDef = shoutDef + `
retention:
  on_failure: report_only
`

// threadCheckpoints counts what a thread still holds in the store agent
// run wrote, which is the only view of what retention kept.
func threadCheckpoints(t *testing.T, home, thread string) int {
	t.Helper()
	cp, err := engine.OpenSQLite(filepath.Join(home, "checkpoints.db"))
	if err != nil {
		t.Fatalf("opening the checkpoint store: %v", err)
	}
	defer cp.Close()
	saved, err := cp.List(context.Background(), thread)
	if err != nil {
		t.Fatalf("listing thread %s: %v", thread, err)
	}
	return len(saved)
}

// Every graph declares a retention policy and agent run applied none: it
// never called Retain, so six runs of a four-node graph left 24
// checkpoints. The loop both commands finish a run through applies the
// graph's policy once the run has reached its end. A success keeps its
// final checkpoint only, a failure keeps every step, an author's keep_all
// is honoured, and a run "agent resume" finishes is retained the same way
// one "agent run" finishes is.
func TestAgentRunAppliesTheGraphsRetentionPolicy(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	code, _, stderr := runCLI(t, home, "--thread", "done", "--allow", "uppercase", "--set", `parts=["ok"]`, path)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if got := threadCheckpoints(t, home, "done"); got != 1 {
		t.Errorf("a successful run holds %d checkpoints, want only its last under report_only", got)
	}

	// assemble_brief joins strings, so numbers fail it.
	code, _, stderr = runCLI(t, home, "--thread", "broken", "--set", "parts=[1,2]", path)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\nstderr:\n%s", code, stderr)
	}
	if got := threadCheckpoints(t, home, "broken"); got != 2 {
		t.Errorf("a failed run holds %d checkpoints, want both the seed and the failure kept under keep_all", got)
	}

	keep := write(t, "keep.yaml", keepAllDef)
	code, _, stderr = runCLI(t, home, "--thread", "kept", "--allow", "uppercase", "--set", `parts=["ok"]`, keep)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if got := threadCheckpoints(t, home, "kept"); got != 4 {
		t.Errorf("a successful run under keep_all holds %d checkpoints, want all 4", got)
	}

	prune := write(t, "prune.yaml", pruneFailuresDef)
	code, _, stderr = runCLI(t, home, "--thread", "pruned", "--set", "parts=[1,2]", prune)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\nstderr:\n%s", code, stderr)
	}
	if got := threadCheckpoints(t, home, "pruned"); got != 1 {
		t.Errorf("a failed run under report_only holds %d checkpoints, want only the failure", got)
	}

	// No rule matches, so the run parks at the tool node and is finished by
	// a resume, which reaches the same loop.
	code, _, stderr = runCLI(t, home, "--thread", "resumed", "--set", `parts=["ok"]`, path)
	if code != exitParked {
		t.Fatalf("exit code = %d, want %d (parked)\nstderr:\n%s", code, exitParked, stderr)
	}
	if got := threadCheckpoints(t, home, "resumed"); got != 3 {
		t.Fatalf("a parked run holds %d checkpoints, want the 3 it wrote: nothing is pruned while it waits", got)
	}
	code, _, stderr = resumeCLI(t, home, path, "resumed", "approve")
	if code != 0 {
		t.Fatalf("resume exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if got := threadCheckpoints(t, home, "resumed"); got != 1 {
		t.Errorf("a run finished by resume holds %d checkpoints, want only its last under report_only", got)
	}
}

// registryKinds reports which node kinds a registry has a backend for, by
// what it will say about a node of each without dispatching it: a backend
// that describes its kind answers Describes, and one that parks answers
// AskRoutes. A kind with no backend answers neither, which is how a
// Registry says so. Human is in the list because a Registry has no backend
// for it by design, and the two tables have to agree on that too.
func registryKinds(r *engine.Registry) map[engine.NodeKind]bool {
	out := map[engine.NodeKind]bool{}
	for _, k := range []engine.NodeKind{engine.KindFunction, engine.KindTool, engine.KindModel, engine.KindAgent, engine.KindHuman} {
		n := &engine.Node{ID: "probe", Kind: k}
		out[k] = r.Describes(n) || r.AskRoutes(n) != nil
	}
	return out
}

// registryTools reports which of the tools this build ships a registry
// dispatches, by the question engine.ValidateContracts asks of a tool
// node: a tool the registry holds answers RequiredArgs with a list, empty
// or not, and one it does not hold answers nil. The candidates are named
// by their constructors rather than as strings, so a tool renamed or
// removed from the build is a compile error here and not a probe of
// nothing.
func registryTools(r *engine.Registry) map[string]bool {
	out := map[string]bool{}
	for _, t := range []tools.Tool{
		tools.Uppercase,
		tools.Add,
		tools.DocumentExtractTool(""),
		memory.LoadMemoryTool(nil),
		memory.ReadMemoryTool(nil),
		memory.UpdateMemoryTool(nil, nil),
	} {
		n := &engine.Node{ID: "probe", Kind: engine.KindTool, Tool: &engine.ToolNode{Tool: t.Name}}
		out[t.Name] = r.RequiredArgs(n) != nil
	}
	return out
}

// agent validate and agent run have to check and dispatch against one
// table, or a graph validate passes dies at run time, which is the late
// failure contract validation exists to prevent. A run's table depends on
// one configuration choice, memory, and validate takes no memory
// configuration, so validate builds the table a run with memory configured
// dispatches against, over no store, since it dispatches nothing. This
// pins that the two agree on every kind and every tool the build ships,
// memory's included, and that agreeing is not merely agreeing on absence.
func TestValidateChecksTheTableRunDispatches(t *testing.T) {
	ctx := context.Background()
	store, err := memory.Open(ctx, t.TempDir(), memory.Options{})
	if err != nil {
		t.Fatalf("opening a memory store: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	spans, err := observability.OpenSQLiteRecorder(filepath.Join(t.TempDir(), "spans.db"))
	if err != nil {
		t.Fatalf("opening the span store: %v", err)
	}
	t.Cleanup(func() { spans.Close() })

	// The table runDefinition builds when --memory-dir and --memory-group
	// are given, through the same call it makes.
	runs, err := registryOver(permissions.RuleSet{}, spans, &models.Runner{}, store, nil, t.TempDir(), "", nil)
	if err != nil {
		t.Fatalf("registryOver: %v", err)
	}
	checks, err := validationRegistry()
	if err != nil {
		t.Fatalf("validationRegistry: %v", err)
	}

	if got, want := registryKinds(checks), registryKinds(runs); !maps.Equal(got, want) {
		t.Errorf("validate has backends for %v, run for %v", got, want)
	}
	if got, want := registryTools(checks), registryTools(runs); !maps.Equal(got, want) {
		t.Errorf("validate dispatches %v, run dispatches %v", got, want)
	}
	for name, has := range registryTools(runs) {
		if !has {
			t.Errorf("neither table dispatches %s, so agreeing on it proves nothing", name)
		}
	}
}

// memMiscalledDef calls update_memory without two of the arguments its
// schema requires. A run with memory configured refuses it at its contract
// check, before anything runs, and validate has to refuse it the same way
// rather than pass it with a warning that the tool is unimplemented.
const memMiscalledDef = `
version: v1
name: memmiscalled
entry: remember

state:
  group:        string
  memory_write: object

nodes:
  remember:
    kind: tool
    tool: update_memory
    args:
      group: group
`

func TestValidateRefusesAMiscalledMemoryTool(t *testing.T) {
	path := write(t, "miscalled.yaml", memMiscalledDef)

	var stdout, stderr bytes.Buffer
	code := validateFile(path, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1: a memory tool called wrongly must be refused, as a run with memory configured refuses it\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
	}
	for _, want := range []string{"failed contract validation", `does not map arg "tier"`, `does not map arg "content"`} {
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("stderr does not say %q:\n%s", want, stderr.String())
		}
	}
}
