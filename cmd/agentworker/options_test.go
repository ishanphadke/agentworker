package main

import (
	"context"
	"strings"
	"testing"
)

// optionLine returns the one reported line for a runtime flag, so a test
// can assert on the source and the value together rather than on two
// substrings that could have come from different lines.
func optionLine(t *testing.T, out, flag string) string {
	t.Helper()
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, flag+" ") || strings.HasSuffix(line, flag) {
			return line
		}
	}
	t.Fatalf("no reported line for %s in:\n%s", flag, out)
	return ""
}

// A run's runtime flags are recorded beside its thread, in the checkpoint
// database, and read back as they were given.
func TestAgentRunRecordsItsRuntimeOptions(t *testing.T) {
	home := t.TempDir()
	memDir := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	code, stdout, stderr := runCLI(t, home,
		"--thread", "opts-1",
		"--model-url", "http://127.0.0.1:9/v1",
		"--memory-dir", memDir,
		"--memory-group", "notes",
		"--allow", "uppercase",
		"--set", `parts=["ok"]`,
		path)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	store, err := openOptions(home)
	if err != nil {
		t.Fatalf("openOptions: %v", err)
	}
	defer store.Close()

	got, recorded, err := store.Load(context.Background(), "opts-1")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !recorded {
		t.Fatal("the run recorded no options for its thread")
	}
	want := threadOptions{ModelURL: "http://127.0.0.1:9/v1", MemoryDir: memDir, MemoryGroup: "notes"}
	if got != want {
		t.Errorf("stored options = %+v, want %+v", got, want)
	}
}

// A thread nothing recorded reads back as nothing recorded rather than as
// a set of empty flags, since a resume reports the two differently.
func TestOptionStoreSeparatesUnrecordedFromEmpty(t *testing.T) {
	home := t.TempDir()
	store, err := openOptions(home)
	if err != nil {
		t.Fatalf("openOptions: %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	if _, recorded, err := store.Load(ctx, "never-ran"); err != nil || recorded {
		t.Fatalf("Load of an unknown thread = (recorded %v, err %v), want (false, nil)", recorded, err)
	}
	if err := store.Save(ctx, "ran-bare", threadOptions{}, flagRules{}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	got, recorded, err := store.Load(ctx, "ran-bare")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !recorded {
		t.Error("a run that passed no runtime flags reads back as unrecorded")
	}
	if (got != threadOptions{}) {
		t.Errorf("stored options = %+v, want the zero value", got)
	}
}

func TestResolveOptions(t *testing.T) {
	cli := threadOptions{ModelURL: "cli-url", MemoryDir: "cli-dir", Rules: "cli-rules"}
	stored := threadOptions{ModelURL: "run-url", MemoryDir: "run-dir", MemoryGroup: "run-group"}

	tests := []struct {
		name     string
		given    map[string]bool
		recorded bool
		want     threadOptions
		sources  map[string]optionSource
	}{
		{
			name:     "nothing passed inherits every flag",
			given:    nil,
			recorded: true,
			want:     stored,
			sources: map[string]optionSource{
				"--model-url": fromThread, "--memory-dir": fromThread, "--memory-group": fromThread,
				"--permissions": fromThread, "--models": fromThread,
			},
		},
		{
			name:     "a passed flag wins and the rest still inherit",
			given:    map[string]bool{"--model-url": true},
			recorded: true,
			want:     threadOptions{ModelURL: "cli-url", MemoryDir: "run-dir", MemoryGroup: "run-group"},
			sources: map[string]optionSource{
				"--model-url": fromCommandLine, "--memory-dir": fromThread, "--memory-group": fromThread,
				"--permissions": fromThread, "--models": fromThread,
			},
		},
		{
			name:     "a flag passed empty overrides rather than inheriting",
			given:    map[string]bool{"--memory-group": true},
			recorded: true,
			want:     threadOptions{ModelURL: "run-url", MemoryDir: "run-dir", MemoryGroup: ""},
			sources: map[string]optionSource{
				"--model-url": fromThread, "--memory-dir": fromThread, "--memory-group": fromCommandLine,
				"--permissions": fromThread, "--models": fromThread,
			},
		},
		{
			name:     "an unrecorded thread inherits nothing",
			given:    map[string]bool{"--permissions": true},
			recorded: false,
			want:     threadOptions{Rules: "cli-rules"},
			sources: map[string]optionSource{
				"--model-url": fromNothing, "--memory-dir": fromNothing, "--memory-group": fromNothing,
				"--permissions": fromCommandLine, "--models": fromNothing,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, report := resolveOptions(tt.given, cli, stored, tt.recorded)
			if got != tt.want {
				t.Errorf("resolved options = %+v, want %+v", got, tt.want)
			}
			if len(report) != len(runtimeFlags) {
				t.Fatalf("report covers %d flags, want all %d", len(report), len(runtimeFlags))
			}
			for _, r := range report {
				if want, ok := tt.sources[r.flag]; !ok {
					t.Errorf("report names unexpected flag %q", r.flag)
				} else if r.source != want {
					t.Errorf("%s came %v, want %v", r.flag, r.source, want)
				}
			}
		})
	}
}

// The report says something for every flag whatever happened, because a
// resume that inherited everything and one that inherited nothing must not
// print the same silence.
func TestReportOptionsCoversEveryFlag(t *testing.T) {
	var out strings.Builder
	_, report := resolveOptions(nil, threadOptions{}, threadOptions{}, false)
	reportOptions(&out, "t1", report)

	got := out.String()
	if !strings.Contains(got, "runtime options for thread t1") {
		t.Errorf("no heading:\n%s", got)
	}
	for _, f := range runtimeFlags {
		line := optionLine(t, got, f.name)
		if !strings.Contains(line, "not recorded") || !strings.Contains(line, "(unset)") {
			t.Errorf("%s is not reported as unrecorded and unset: %q", f.name, line)
		}
	}
}

// A second record for one thread replaces the first rather than failing.
// Start's own uniqueness means a run never writes twice, so this is about
// a store somebody pruned or edited by hand: bookkeeping a run can simply
// correct is not worth refusing the run over.
func TestOptionStoreReplacesAThreadsRecord(t *testing.T) {
	store, err := openOptions(t.TempDir())
	if err != nil {
		t.Fatalf("openOptions: %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	if err := store.Save(ctx, "t1", threadOptions{ModelURL: "first"}, flagRules{}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if err := store.Save(ctx, "t1", threadOptions{ModelURL: "second"}, flagRules{}); err != nil {
		t.Fatalf("second Save: %v", err)
	}
	got, _, err := store.Load(ctx, "t1")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.ModelURL != "second" {
		t.Errorf("stored model URL = %q, want %q", got.ModelURL, "second")
	}
}

// The record is written after Start, so a run refused for a thread id
// already in use leaves that thread's record alone. Overwriting it would
// re-aim a parked thread's resume at a runtime that never ran it, on the
// way to failing anyway.
func TestAgentRunRefusedForADuplicateThreadKeepsTheOriginalOptions(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	code, stdout, stderr := runCLI(t, home,
		"--thread", "dup-1", "--model-url", "http://first.invalid/v1",
		"--allow", "uppercase", "--set", `parts=["ok"]`, path)
	if code != 0 {
		t.Fatalf("first run exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	code, stdout, stderr = runCLI(t, home,
		"--thread", "dup-1", "--model-url", "http://second.invalid/v1",
		"--allow", "uppercase", "--set", `parts=["ok"]`, path)
	if code != 1 {
		t.Fatalf("second run exit code = %d, want 1 (thread already ran)\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	store, err := openOptions(home)
	if err != nil {
		t.Fatalf("openOptions: %v", err)
	}
	defer store.Close()
	got, recorded, err := store.Load(context.Background(), "dup-1")
	if err != nil || !recorded {
		t.Fatalf("Load = (recorded %v, err %v), want the first run's record", recorded, err)
	}
	if got.ModelURL != "http://first.invalid/v1" {
		t.Errorf("stored model URL = %q, want the first run's: the refused run overwrote it", got.ModelURL)
	}
}
