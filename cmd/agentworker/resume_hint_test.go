package main

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// pastedHint finds the "answer it with" line a parked run printed and
// returns the arguments run gets when a person pastes it into a POSIX
// shell: the line split into words (see shellSplit) with the program name
// dropped, and nothing else changed.
func pastedHint(t *testing.T, stdout string) []string {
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
		return fields[1:]
	}
	t.Fatalf("stdout has no %q line:\n%s", prefix, stdout)
	return nil
}

// userHome points HOME at a fresh directory and returns the agentworker
// home under it, so a run and a pasted hint both find it the way a user's
// commands do, by default, with no --home on either.
func userHome(t *testing.T) string {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	home, err := homeDir("")
	if err != nil {
		t.Fatalf("homeDir: %v", err)
	}
	return home
}

// runAndPaste runs args as "agent run" with the default home, expects it
// to park, then pastes the printed hint verbatim and expects the thread to
// succeed. It returns the hint's arguments.
func runAndPaste(t *testing.T, thread string, args ...string) []string {
	t.Helper()
	var out, errs bytes.Buffer
	if code := run(append([]string{"agent", "run"}, args...), &out, &errs); code != exitParked {
		t.Fatalf("run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, out.String(), errs.String())
	}

	hint := pastedHint(t, out.String())
	out.Reset()
	errs.Reset()
	if code := run(hint, &out, &errs); code != 0 {
		t.Fatalf("pasting the hint %q exited %d, want 0\nstdout:\n%s\nstderr:\n%s", hint, code, out.String(), errs.String())
	}
	if !strings.Contains(out.String(), "thread "+thread+" succeeded") {
		t.Errorf("the pasted hint did not finish the thread:\n%s", out.String())
	}
	return hint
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
			userHome(t)
			path := write(t, "def.yaml", tc.def)

			runArgs := append([]string{"--thread", tc.thread}, tc.args(t)...)
			runAndPaste(t, tc.thread, append(runArgs, path)...)
		})
	}
}

func setParts(value string) func(t *testing.T) []string {
	return func(*testing.T) []string { return []string{"--set", "parts=" + value} }
}

// The hint names the definition exactly as the run was given it, quoted
// when it needs to be, and the line still pastes as printed.
func TestResumeHintNamesTheDefinitionAsGiven(t *testing.T) {
	cases := []struct {
		name string
		// given is the definition argument "agent run" receives, relative
		// to the directory the test runs from.
		given string
		// want is the definition the pasted hint passes on.
		want string
	}{
		{name: "relative path", given: "def.yaml", want: "def.yaml"},
		{name: "path with a space", given: "my agents/def.yaml", want: "my agents/def.yaml"},
		// A definition beginning with a dash would read as a flag, so the
		// hint makes it a path the parser cannot mistake for one.
		{name: "path beginning with a dash", given: "-def.yaml", want: "./-def.yaml"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			userHome(t)
			dir := t.TempDir()
			t.Chdir(dir)
			if err := os.MkdirAll(filepath.Dir(tc.given), 0o700); err != nil {
				t.Fatalf("creating the definition's directory: %v", err)
			}
			if err := os.WriteFile(tc.given, []byte(humanDef), 0o600); err != nil {
				t.Fatalf("writing the definition: %v", err)
			}

			hint := runAndPaste(t, "t1", "--thread", "t1", "--set", `parts=["ok"]`, "--", tc.given)
			if got, want := hint, []string{"agent", "resume", "--at", "2", tc.want, "t1", "approve"}; !slices.Equal(got, want) {
				t.Errorf("pasted hint = %q, want %q", got, want)
			}
		})
	}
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
	home := userHome(t)
	path := write(t, "def.yaml", takeoverDef)

	args := runAndPaste(t, "t1", "--thread", "t1", "--set", `parts=["ok"]`, path)
	if last := args[len(args)-1]; last != "t1" {
		t.Errorf("the hint for a routeless node names a route %q, want it to end at the thread: %q", last, args)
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

// A run started with --home keeps its thread there, so the hint has to
// name that home or the pasted line opens the default one, where the
// thread does not exist. HOME points at a fresh directory throughout, so
// the default home is never the right one by accident.
func TestResumeHintNamesTheHomeAsGiven(t *testing.T) {
	cases := []struct {
		name string
		// home is the --home "agent run" receives, relative to the
		// directory the test runs from, and empty for none.
		home func(t *testing.T) string
		// named reports whether the pasted hint passes that home on.
		named bool
	}{
		{name: "absolute home with a space", home: func(t *testing.T) string { return filepath.Join(t.TempDir(), "my home") }, named: true},
		// Relative stays relative: it is right when pasted from the
		// directory the run was started in.
		{name: "relative home with a space", home: func(*testing.T) string { return "agent homes/night shift's" }, named: true},
		{name: "no home", home: func(*testing.T) string { return "" }},
		// The default spelled out resolves where no --home would, so the
		// line leaves it out as it does for no --home.
		{name: "the default home spelled out", home: func(t *testing.T) string { return userHome(t) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			t.Chdir(t.TempDir())
			path := write(t, "def.yaml", humanDef)

			home := tc.home(t)
			args := []string{"--thread", "t1", "--set", `parts=["ok"]`, path}
			if home != "" {
				args = append([]string{"--home", home}, args...)
			}
			hint := runAndPaste(t, "t1", args...)

			want := []string{"agent", "resume", "--at", "2"}
			if tc.named {
				want = append(want, "--home", home)
			}
			want = append(want, path, "t1", "approve")
			if !slices.Equal(hint, want) {
				t.Errorf("pasted hint = %q, want %q", hint, want)
			}
		})
	}
}

// A resume that parks again prints a hint of its own, and it names the
// home the resume was given, so the second answer pastes as the first did.
func TestResumeHintAfterAReparkNamesTheHome(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	home := filepath.Join(t.TempDir(), "my home")
	path := write(t, "def.yaml", twiceDef)

	var out, errs bytes.Buffer
	if code := run([]string{"agent", "run", "--home", home, "--thread", "t1", "--set", `word="hi"`, path}, &out, &errs); code != exitParked {
		t.Fatalf("run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, out.String(), errs.String())
	}
	first := pastedHint(t, out.String())

	out.Reset()
	errs.Reset()
	if code := run(first, &out, &errs); code != exitParked {
		t.Fatalf("pasting %q exited %d, want %d (parked again)\nstdout:\n%s\nstderr:\n%s", first, code, exitParked, out.String(), errs.String())
	}
	second := pastedHint(t, out.String())
	if want := []string{"agent", "resume", "--at", "4", "--home", home, path, "t1", "approve"}; !slices.Equal(second, want) {
		t.Errorf("the re-park's hint = %q, want %q", second, want)
	}

	out.Reset()
	errs.Reset()
	if code := run(second, &out, &errs); code != 0 {
		t.Fatalf("pasting %q exited %d, want 0\nstdout:\n%s\nstderr:\n%s", second, code, out.String(), errs.String())
	}
	if !strings.Contains(out.String(), "thread t1 succeeded") {
		t.Errorf("the second pasted hint did not finish the thread:\n%s", out.String())
	}
}
