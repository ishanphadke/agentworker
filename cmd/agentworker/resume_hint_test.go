package main

import (
	"bytes"
	"strings"
	"testing"
)

// hintArgs finds the "answer it with" line a parked run printed and turns
// it into the arguments run takes, the way a person pasting it into a
// shell would: split on whitespace, the placeholder filled with the
// definition they ran, and the home this test uses added after the
// subcommand, since the real one is the default the hint relies on.
func hintArgs(t *testing.T, stdout, home, path string) []string {
	t.Helper()
	const prefix = "answer it with: "
	for _, line := range strings.Split(stdout, "\n") {
		hint, ok := strings.CutPrefix(line, prefix)
		if !ok {
			continue
		}
		fields := strings.Fields(hint)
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

// The hint a parked run prints is the line a person is told to type, so it
// has to work when typed exactly as printed.
func TestResumeHintRoundTripsThroughTheCLI(t *testing.T) {
	cases := []struct {
		name string
		def  string
		set  string
	}{
		{name: "human node", def: humanDef, set: `parts=["ok"]`},
		{name: "tool node", def: shoutDef, set: `parts=["hello, world"]`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			path := write(t, "def.yaml", tc.def)

			code, stdout, stderr := runCLI(t, home, "--thread", "t1", "--set", tc.set, path)
			if code != exitParked {
				t.Fatalf("run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
			}

			args := hintArgs(t, stdout, home, path)
			var out, errs bytes.Buffer
			if code := run(args, &out, &errs); code != 0 {
				t.Fatalf("pasting the hint %q exited %d, want 0\nstdout:\n%s\nstderr:\n%s", args, code, out.String(), errs.String())
			}
			if !strings.Contains(out.String(), "thread t1 succeeded") {
				t.Errorf("the pasted hint did not finish the thread:\n%s", out.String())
			}
		})
	}
}
