package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// listCLI drives "agent list" the way main does, with a home of its own.
func listCLI(t *testing.T, home string, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errs bytes.Buffer
	full := append([]string{"agent", "list", "--home", home}, args...)
	code = run(full, &out, &errs)
	return code, out.String(), errs.String()
}

// resumeCLI drives "agent resume" the same way.
func resumeCLI(t *testing.T, home string, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errs bytes.Buffer
	full := append([]string{"agent", "resume", "--home", home}, args...)
	code = run(full, &out, &errs)
	return code, out.String(), errs.String()
}

// twiceDef asks the same surface twice: two tool nodes reading one channel,
// so both build the surface the other did. It is what shows a grant taking
// effect, since the second ask is exactly the one a grant on the first
// would cover.
const twiceDef = `
version: v1
name: twice
entry: first

state:
  word:   string
  result: string

nodes:
  first:  { kind: tool, tool: uppercase, args: { text: word }, routes: [next] }
  second: { kind: tool, tool: uppercase, args: { text: word } }

edges:
  first:
    next: second
`

func TestAgentListEmptyInboxSaysSo(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	code, stdout, stderr := listCLI(t, home, path)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if !strings.Contains(stdout, "nothing is waiting for a person") {
		t.Errorf("stdout does not report an empty inbox:\n%s", stdout)
	}
}

// list renders the same block a run prints when it parks, so what a user
// saw when the run stopped is what they see again from list.
func TestAgentListShowsAWaitingThread(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	if code, _, stderr := runCLI(t, home,
		"--thread", "parked-1",
		"--set", `parts=["hello, world"]`,
		path); code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstderr:\n%s", code, exitParked, stderr)
	}

	code, stdout, stderr := listCLI(t, home, path)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	for _, want := range []string{
		"thread parked-1 is waiting for a person",
		"node       shout (tool uppercase)",
		"surface    hello, world",
		"answer     approve | deny",
	} {
		if !strings.Contains(stdout, want) {
			t.Errorf("list output is missing %q:\n%s", want, stdout)
		}
	}
}

// A thread another definition parked is still listed, since the thread is
// still waiting whatever definition is in hand, with a note naming the
// graph that parked it so a shared store's inbox says whose each thread
// is.
//
// This is the case a checkpoint's fingerprint now catches. Since the
// fingerprint covers node ids, a stamped checkpoint whose node is missing
// here is always another graph's, and the thinner "not in the given
// definition" note is left for the parks written before the field
// existed (see TestWriteAskKeepsTheEngineNoteWhenTheNodeIsAlsoAbsent).
func TestAgentListNotesAThreadAnotherGraphParked(t *testing.T) {
	home := t.TempDir()
	shout := write(t, "shout.yaml", shoutDef)
	if code, _, stderr := runCLI(t, home,
		"--thread", "parked-1",
		"--set", `parts=["ok"]`,
		shout); code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d\nstderr:\n%s", code, exitParked, stderr)
	}

	// A different definition, whose nodes are named nothing like shout's.
	other := write(t, "gate.yaml", humanDef)
	code, stdout, stderr := listCLI(t, home, other)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if !strings.Contains(stdout, "thread parked-1 is waiting") {
		t.Errorf("list dropped a thread whose node is not in the given graph:\n%s", stdout)
	}
	if !strings.Contains(stdout, `parked by graph "shout"`) {
		t.Errorf("list does not name the graph that parked the thread:\n%s", stdout)
	}
	if !strings.Contains(stdout, "not the given definition") {
		t.Errorf("list does not note that the thread is not this definition's:\n%s", stdout)
	}
}

// The plain resume: approve a parked tool ask and the run finishes the
// call and continues to a terminal state.
func TestAgentResumeApprovesAParkedToolAsk(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	parked, _, stderr := runCLI(t, home,
		"--thread", "t1",
		"--set", `parts=["ship it"]`,
		path)
	if parked != exitParked {
		t.Fatalf("setup run exit code = %d, want %d\nstderr:\n%s", parked, exitParked, stderr)
	}

	code, stdout, stderr := resumeCLI(t, home, path, "t1", "approve")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, "succeeded") {
		t.Errorf("stdout does not say the resumed run succeeded:\n%s", stdout)
	}
	if !strings.Contains(stdout, `"SHIP IT"`) {
		t.Errorf("stdout does not carry the approved tool's write:\n%s", stdout)
	}
}

// Denying a parked ask lets the run continue too, down whatever route a
// denial routes to. shout has no error route, so a denial fails the run,
// which is the tool's own denied-call behaviour surfaced through resume.
func TestAgentResumeDeniesAParkedToolAsk(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	if code, _, stderr := runCLI(t, home, "--thread", "t1", "--set", `parts=["ok"]`, path); code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d\nstderr:\n%s", code, exitParked, stderr)
	}

	code, stdout, stderr := resumeCLI(t, home, path, "t1", "deny")
	if code != 1 {
		t.Fatalf("exit code = %d, want 1 (denied, no error route)\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "denied") {
		t.Errorf("stderr does not say the call was denied:\n%s", stderr)
	}
}

// humanResumeDef is humanDef with the channel its continuation writes
// declared, so approving it runs to a terminal state rather than failing
// on an undeclared write. humanDef itself is only ever parked on, never
// resumed, so it never needed the channel.
const humanResumeDef = `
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

// A human node's routes are the author's, and its resume takes the values
// the person supplies with --set.
func TestAgentResumeAnswersAHumanNode(t *testing.T) {
	home := t.TempDir()
	path := write(t, "gate.yaml", humanResumeDef)

	if code, _, stderr := runCLI(t, home, "--thread", "gate-1", "--set", `parts=["ok"]`, path); code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d\nstderr:\n%s", code, exitParked, stderr)
	}

	code, stdout, stderr := resumeCLI(t, home, path, "gate-1", "approve")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, "succeeded") {
		t.Errorf("stdout does not say the resumed run succeeded:\n%s", stdout)
	}
}

// --at defaults to the thread's latest, but a stale one is refused: an
// answer given against a checkpoint that is no longer current authorises a
// question the person never saw, and Approve's clause 1 rejects it.
func TestAgentResumeRefusesAStaleAt(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	if code, _, stderr := runCLI(t, home, "--thread", "t1", "--set", `parts=["ok"]`, path); code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d\nstderr:\n%s", code, exitParked, stderr)
	}

	// The thread parked at checkpoint 2, so an answer against 1 is stale.
	code, stdout, stderr := resumeCLI(t, home, "--at", "1", path, "t1", "approve")
	if code != 1 {
		t.Fatalf("exit code = %d, want 1 (stale answer refused)\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "stale") {
		t.Errorf("stderr does not say the answer was stale:\n%s", stderr)
	}
}

// --grant on a human node is a usage error: a human node has no surface to
// grant, so there is nothing for "allow this from now on" to name.
func TestAgentResumeGrantOnAHumanNodeIsAUsageError(t *testing.T) {
	home := t.TempDir()
	path := write(t, "gate.yaml", humanDef)

	if code, _, stderr := runCLI(t, home, "--thread", "gate-1", "--set", `parts=["ok"]`, path); code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d\nstderr:\n%s", code, exitParked, stderr)
	}

	code, stdout, stderr := resumeCLI(t, home, "--grant", path, "gate-1", "approve")
	if code != 2 {
		t.Fatalf("exit code = %d, want 2 (usage)\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "--grant") {
		t.Errorf("stderr does not explain the --grant misuse:\n%s", stderr)
	}
}

// The grant, end to end: approving with --grant allows the exact surface on
// this thread from now on, so the next ask for the same surface in the same
// run does not park, and the grant is written where a later resume reads it.
func TestAgentResumeGrantLetsTheNextAskThrough(t *testing.T) {
	home := t.TempDir()
	path := write(t, "twice.yaml", twiceDef)

	if code, _, stderr := runCLI(t, home, "--thread", "g1", "--set", "word=hello", path); code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d\nstderr:\n%s", code, exitParked, stderr)
	}

	code, stdout, stderr := resumeCLI(t, home, "--grant", path, "g1", "approve")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0: the granted second ask should not park\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, "granted uppercase(hello) on thread g1") {
		t.Errorf("stdout does not report the grant:\n%s", stdout)
	}
	if !strings.Contains(stdout, "succeeded") {
		t.Errorf("stdout does not say the run finished past the second ask:\n%s", stdout)
	}

	grants, err := os.ReadFile(filepath.Join(home, "grants", "g1.yaml"))
	if err != nil {
		t.Fatalf("reading the grants file: %v", err)
	}
	if !strings.Contains(string(grants), "uppercase(hello)") {
		t.Errorf("grants file does not hold the granted surface:\n%s", grants)
	}
}

// A grant is an Allow, and the engine's deny beats allow means a user's
// deny still wins over it. With a deny for the surface configured, the
// granted second ask is denied rather than run.
func TestAgentResumeDenyStillWinsOverAGrant(t *testing.T) {
	home := t.TempDir()
	path := write(t, "twice.yaml", twiceDef)

	if code, _, stderr := runCLI(t, home, "--thread", "g2", "--set", "word=hello", path); code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d\nstderr:\n%s", code, exitParked, stderr)
	}

	// The deny arrives while the thread is parked, the way a person tightens
	// a rule after seeing what a run wanted to do.
	rules := filepath.Join(home, "permissions.yaml")
	if err := os.WriteFile(rules, []byte("deny:\n  - uppercase\n"), 0o600); err != nil {
		t.Fatalf("writing rules: %v", err)
	}

	code, stdout, stderr := resumeCLI(t, home, "--grant", path, "g2", "approve")
	if code != 1 {
		t.Fatalf("exit code = %d, want 1: the deny should beat the grant\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "denied") {
		t.Errorf("stderr does not say the granted-but-denied call was denied:\n%s", stderr)
	}
}

// writeAsk has two reasons to say more than the checkpoint holds, and they
// overlap: a node the definition does not have, and a thread another graph
// parked. When both are true the engine's note is the one that explains
// it, since it names the graph the thread belongs to, and the weaker note
// must not displace it.
func TestWriteAskKeepsTheEngineNoteWhenTheNodeIsAlsoAbsent(t *testing.T) {
	g := &engine.Graph{Nodes: []engine.Node{{ID: "here", Kind: engine.KindHuman}}}

	cases := []struct {
		name string
		ask  engine.PendingAsk
		want string
		kind string
	}{
		{
			name: "own graph, node present",
			ask:  engine.PendingAsk{ThreadID: "t", Node: "here"},
			want: "",
			kind: "human",
		},
		{
			name: "own graph, node gone",
			ask:  engine.PendingAsk{ThreadID: "t", Node: "vanished"},
			want: "not in the given definition",
			kind: "unknown",
		},
		{
			name: "another graph, node name collides",
			ask:  engine.PendingAsk{ThreadID: "t", Node: "here", Note: `parked by graph "other"`},
			want: `parked by graph "other"`,
			kind: "unknown",
		},
		{
			name: "another graph, node absent too",
			ask:  engine.PendingAsk{ThreadID: "t", Node: "elsewhere", Note: `parked by graph "other"`},
			want: `parked by graph "other"`,
			kind: "unknown",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf strings.Builder
			writeAsk(&buf, g, tc.ask)
			out := buf.String()
			if tc.want != "" && !strings.Contains(out, tc.want) {
				t.Errorf("note is missing %q:\n%s", tc.want, out)
			}
			if tc.want == "" && strings.Contains(out, "note") {
				t.Errorf("wrote a note for a fully resolved ask:\n%s", out)
			}
			if !strings.Contains(out, "("+tc.kind+")") {
				t.Errorf("kind is not %q:\n%s", tc.kind, out)
			}
		})
	}
}
