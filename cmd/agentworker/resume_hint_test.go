package main

import (
	"bytes"
	"strings"
	"testing"
)

// hintArgs finds the "answer it with" line a parked run printed and turns
// it into the arguments run takes, the way a person pasting it into a
// POSIX shell would: split into words (see shellSplit), the placeholder
// filled with the definition they ran, and the home this test uses added
// after the subcommand, since the real one is the default the hint relies
// on.
func hintArgs(t *testing.T, stdout, home, path string) []string {
	t.Helper()
	const prefix = "answer it with: "
	for _, line := range strings.Split(stdout, "\n") {
		hint, ok := strings.CutPrefix(line, prefix)
		if !ok {
			continue
		}
		fields := shellSplit(t, hint)
		if len(fields) < 3 || fields[0] != "agentworker" || fields[1] != "agent" || fields[2] != "resume" {
			t.Fatalf("hint is not an agent resume line: %q", hint)
		}
		args := []string{"agent", "resume", "--home", home}
		for _, f := range fields[3:] {
			if f == "<definition>" {
				f = path
			}
			args = append(args, f)
		}
		return args
	}
	t.Fatalf("stdout has no %q line:\n%s", prefix, stdout)
	return nil
}

// shellSplit splits a line into words the way a POSIX shell does for the
// subset a hint can print: blanks separate words, single quotes keep
// everything up to the next one literally, and a backslash outside quotes
// keeps the next byte literally. Anything else a shell would expand is
// refused, since a hint holding it would not paste as printed.
func shellSplit(t *testing.T, line string) []string {
	t.Helper()
	var words []string
	var cur strings.Builder
	inWord := false
	for i := 0; i < len(line); i++ {
		c := line[i]
		switch {
		case c == ' ' || c == '\t':
			if inWord {
				words = append(words, cur.String())
				cur.Reset()
				inWord = false
			}
		case c == '\'':
			end := strings.IndexByte(line[i+1:], '\'')
			if end < 0 {
				t.Fatalf("unterminated single quote in %q", line)
			}
			cur.WriteString(line[i+1 : i+1+end])
			i += end + 1
			inWord = true
		case c == '\\':
			if i+1 == len(line) {
				t.Fatalf("trailing backslash in %q", line)
			}
			i++
			cur.WriteByte(line[i])
			inWord = true
		case strings.IndexByte("\"$`;&|()*?[]#~!{}", c) >= 0:
			t.Fatalf("hint %q holds %q unquoted, which a shell would not pass through as printed", line, c)
		default:
			cur.WriteByte(c)
			inWord = true
		}
	}
	if inWord {
		words = append(words, cur.String())
	}
	return words
}

// diagnoseDef is an agent node with routes of its own that parks mid-loop
// on a permission ask. Its answer is the ask's approve or deny, never one
// of the routes the node finishes on.
const diagnoseDef = `
version: v1
name: diagnose
entry: work

state:
  result: string
  digest: string

nodes:
  work:
    kind: agent
    model: smart
    prompt: Upper-case the word hello, then say what you found.
    tools: [uppercase]
    routes: [diagnosed, inconclusive]
    budget:
      tokens: 1000

  done:
    kind: function
    fn: record_empty_window

  shrug:
    kind: function
    fn: record_empty_window

edges:
  work:
    diagnosed: done
    inconclusive: shrug
`

// The hint a parked run prints is the line a person is told to type, so it
// has to work when typed exactly as printed.
func TestResumeHintRoundTripsThroughTheCLI(t *testing.T) {
	cases := []struct {
		name   string
		def    string
		thread string
		// args builds the run's flags beyond --thread, given the test.
		args func(t *testing.T) []string
	}{
		{name: "human node", def: humanDef, thread: "t1", args: setParts(`["ok"]`)},
		{name: "tool node", def: shoutDef, thread: "t1", args: setParts(`["hello, world"]`)},
		{name: "agent node on a permission ask", def: diagnoseDef, thread: "t1", args: func(t *testing.T) []string {
			// No rules, so the loop's uppercase call is an ask and the run
			// parks inside the agent node. The finish after the resume
			// takes one of the node's own routes.
			model := &scriptedModel{replies: []string{
				toolCallReply("call_1", "uppercase", `{"text":"hello"}`, 40, 10),
				toolCallReply("call_2", "finish", `{"route":"diagnosed"}`, 60, 8),
			}}
			return []string{"--model-url", model.start(t)}
		}},
		{name: "thread with a space and a quote", def: humanDef, thread: "night shift's run", args: setParts(`["ok"]`)},
		{name: "thread beginning with a dash", def: humanDef, thread: "-t1", args: setParts(`["ok"]`)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			path := write(t, "def.yaml", tc.def)

			runArgs := append([]string{"--thread", tc.thread}, tc.args(t)...)
			code, stdout, stderr := runCLI(t, home, append(runArgs, path)...)
			if code != exitParked {
				t.Fatalf("run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
			}

			args := hintArgs(t, stdout, home, path)
			var out, errs bytes.Buffer
			if code := run(args, &out, &errs); code != 0 {
				t.Fatalf("pasting the hint %q exited %d, want 0\nstdout:\n%s\nstderr:\n%s", args, code, out.String(), errs.String())
			}
			if !strings.Contains(out.String(), "thread "+tc.thread+" succeeded") {
				t.Errorf("the pasted hint did not finish the thread:\n%s", out.String())
			}
		})
	}
}

func setParts(value string) func(t *testing.T) []string {
	return func(*testing.T) []string { return []string{"--set", "parts=" + value} }
}

// takeoverDef ends on a human node that declares no routes: the graph's
// designed end is a person taking over, as in math-worksheet's escalate.
const takeoverDef = `
version: v1
name: takeover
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

  escalate:
    kind: human
    prompt: A person takes it from here.

edges:
  assemble:
    assembled: escalate
`

// onewayDef parks on a human node with exactly one route. It still offers
// a choice the author named, so the route cannot be left out.
const onewayDef = `
version: v1
name: oneway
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
    prompt: Seen it?
    routes: [seen]

  done:
    kind: function
    fn: record_empty_window

edges:
  assemble:
    assembled: approver
  approver:
    seen: done
`

func parkAt(t *testing.T, home, def string) (path, stdout string) {
	t.Helper()
	path = write(t, "def.yaml", def)
	code, stdout, stderr := runCLI(t, home, "--thread", "t1", "--set", `parts=["ok"]`, path)
	if code != exitParked {
		t.Fatalf("run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}
	return path, stdout
}

// A terminal human node is acknowledged by pasting the hint, which names
// no route, and the thread then reads as succeeded rather than waiting.
func TestResumeAcknowledgesATerminalHumanNode(t *testing.T) {
	home := t.TempDir()
	path, stdout := parkAt(t, home, takeoverDef)

	args := hintArgs(t, stdout, home, path)
	if last := args[len(args)-1]; last != "t1" {
		t.Fatalf("the hint for a routeless node names a route %q, want it to end at the thread: %q", last, args)
	}

	var out, errs bytes.Buffer
	if code := run(args, &out, &errs); code != 0 {
		t.Fatalf("pasting the hint %q exited %d, want 0\nstdout:\n%s\nstderr:\n%s", args, code, out.String(), errs.String())
	}
	if !strings.Contains(out.String(), "thread t1 succeeded") {
		t.Errorf("acknowledging did not finish the thread:\n%s", out.String())
	}

	code, list, stderr := listCLI(t, home, path)
	if code != 0 {
		t.Fatalf("list exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if !strings.Contains(list, "nothing is waiting for a person") {
		t.Errorf("the acknowledged thread is still in the inbox:\n%s", list)
	}
}

// A route the routeless node does not offer is still refused, by
// Approve's guard, so the empty route is the only answer it takes.
func TestResumeRefusesARouteOnATerminalHumanNode(t *testing.T) {
	home := t.TempDir()
	path, _ := parkAt(t, home, takeoverDef)

	code, stdout, stderr := resumeCLI(t, home, path, "t1", "approve")
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "does not offer") {
		t.Errorf("stderr does not say the route is not offered:\n%s", stderr)
	}
}

// Leaving the route out of an answer to a node that offers one is a usage
// error, even when it offers only one, and it leaves the thread waiting.
func TestResumeRequiresARouteWhereTheNodeOffersOne(t *testing.T) {
	cases := map[string]string{
		"two routes": humanDef,
		"one route":  onewayDef,
		// A tool node declaring no routes still parks on a question with
		// two answers, approve or deny, so it is not acknowledgeable.
		"routeless tool node": shoutDef,
	}
	for name, def := range cases {
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			path, _ := parkAt(t, home, def)

			code, stdout, stderr := resumeCLI(t, home, path, "t1")
			if code != 2 {
				t.Fatalf("exit code = %d, want 2\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
			}
			if !strings.Contains(stderr, "has to name a route") {
				t.Errorf("stderr does not say a route is needed:\n%s", stderr)
			}

			_, list, _ := listCLI(t, home, path)
			if !strings.Contains(list, "thread t1 is waiting for a person") {
				t.Errorf("the refused answer moved the thread:\n%s", list)
			}
		})
	}
}

// An answer with no route given against an older checkpoint is refused as
// stale, not as a missing route: the node read to decide whether a route
// was needed is not the one that answer was about.
func TestResumeWithoutARouteAtAStaleCheckpointIsStale(t *testing.T) {
	home := t.TempDir()
	path, _ := parkAt(t, home, humanDef)

	code, stdout, stderr := resumeCLI(t, home, "--at", "1", path, "t1")
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "stale") {
		t.Errorf("stderr does not say the answer is stale:\n%s", stderr)
	}
}
