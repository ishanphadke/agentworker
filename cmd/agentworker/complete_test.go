package main

import (
	"bytes"
	"context"
	"io"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/memory"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
)

// memCrashDef writes one block and then fails: assemble_brief joins
// strings, so an array of numbers fails it, and the node has no error
// route to take. The write lands on the run branch before the failure,
// which is exactly the state completion must make vanish.
const memCrashDef = `
version: v1
name: memcrash
entry: remember

state:
  group:        string
  tier:         string
  label:        string
  content:      string
  memory_write: object
  parts:        { type: array }
  brief:        string

nodes:
  remember:
    kind: tool
    tool: update_memory
    args:
      group: group
      tier: tier
      label: label
      content: content
    routes: [done]

  crash:
    kind: function
    fn: assemble_brief
    args:
      parts: parts

edges:
  remember:
    done: crash
`

// memGateDef writes one block and then parks on a human node, leaving a
// live run mid-flight: the state the park tests freeze and the conflict
// test uses to keep a branch alive across invocations.
const memGateDef = `
version: v1
name: memgate
entry: remember

state:
  group:        string
  tier:         string
  label:        string
  content:      string
  memory_write: object
  digest:       string

nodes:
  remember:
    kind: tool
    tool: update_memory
    args:
      group: group
      tier: tier
      label: label
      content: content
    routes: [done]

  gate:
    kind: human
    prompt: Keep what the run learned?
    routes: [approve, reject]

  keep:
    kind: function
    fn: record_empty_window

  drop:
    kind: function
    fn: record_empty_window

edges:
  remember:
    done: gate
  gate:
    approve: keep
    reject: drop
`

// memoryArgs is the flag block every completion test passes: the store,
// the group, and the --set values the memory graphs read their tool
// arguments from.
func memoryArgs(memDir, thread, content string) []string {
	return []string{
		"--memory-dir", memDir,
		"--memory-group", "notes",
		"--thread", thread,
		"--set", "group=notes",
		"--set", "tier=block",
		"--set", "label=persona",
		"--set", "content=" + content,
	}
}

// openStore reopens the store a CLI run wrote, after that run released
// the directory lock.
func openStore(t *testing.T, memDir string) *memory.Store {
	t.Helper()
	s, err := memory.Open(context.Background(), memDir, memory.Options{})
	if err != nil {
		t.Fatalf("reopening the memory store: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestAgentRunFailureDiscardsMemory(t *testing.T) {
	home := t.TempDir()
	memDir := t.TempDir()
	path := write(t, "memcrash.yaml", memCrashDef)

	code, stdout, stderr := runCLI(t, home,
		append(memoryArgs(memDir, "memfail-1", "a belief the failure retracts"),
			"--set", "parts=[1,2]",
			path)...)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "crash") {
		t.Errorf("stderr does not name the failing node:\n%s", stderr)
	}

	ctx := context.Background()
	s := openStore(t, memDir)

	// A failed run's beliefs vanish: the branch its write forked is gone
	// and the group never saw the block.
	runs, err := s.RunsForThread(ctx, "memfail-1")
	if err != nil {
		t.Fatalf("RunsForThread: %v", err)
	}
	if len(runs) != 0 {
		t.Errorf("thread still has run branches %v, want none after a failed run", runs)
	}
	blocks, err := s.Blocks(ctx, "notes")
	if err != nil {
		t.Fatalf("Blocks(group): %v", err)
	}
	if len(blocks) != 0 {
		t.Errorf("group blocks = %v, want none: a failed run's write reached the group", blocks)
	}
}

func TestAgentRunParkPreservesMemoryAndCompletionAfterApproveMergesIt(t *testing.T) {
	home := t.TempDir()
	memDir := t.TempDir()
	path := write(t, "memgate.yaml", memGateDef)

	code, stdout, stderr := runCLI(t, home,
		append(memoryArgs(memDir, "memgate-1", "learned during the run"), path)...)
	if code != exitParked {
		t.Fatalf("exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}

	ctx := context.Background()
	s := openStore(t, memDir)

	// Parked is neither success nor failure, so completion left the run
	// branch exactly as the write made it and the group untouched.
	runs, err := s.RunsForThread(ctx, "memgate-1")
	if err != nil {
		t.Fatalf("RunsForThread: %v", err)
	}
	if len(runs) != 1 {
		t.Fatalf("parked thread has %d run branches, want 1: the branch must survive the park", len(runs))
	}
	branchBlocks, err := s.Blocks(ctx, runs[0].Branch)
	if err != nil {
		t.Fatalf("Blocks(run): %v", err)
	}
	if len(branchBlocks) != 1 || branchBlocks[0].Label != "persona" || branchBlocks[0].Content != "learned during the run" {
		t.Errorf("run branch blocks = %v, want the persona block the run wrote", branchBlocks)
	}
	if blocks, err := s.Blocks(ctx, "notes"); err != nil || len(blocks) != 0 {
		t.Errorf("group blocks = %v (err %v), want none while the run is parked", blocks, err)
	}

	// Approve the gate and run the thread to its real end, the way a
	// resuming invocation will, then complete it: the surviving branch
	// merges and the group finally advances.
	g, ok := loadDefinition(path, io.Discard)
	if !ok {
		t.Fatal("loading the definition back failed")
	}
	checkpoints, err := engine.OpenSQLite(filepath.Join(home, "checkpoints.db"))
	if err != nil {
		t.Fatalf("opening the checkpoint store: %v", err)
	}
	t.Cleanup(func() { checkpoints.Close() })
	rec, err := observability.OpenSQLiteRecorder(filepath.Join(home, "spans.db"))
	if err != nil {
		t.Fatalf("opening the span store: %v", err)
	}
	t.Cleanup(func() { rec.Close() })
	reg, err := newRegistry(permissions.RuleSet{}, rec, "", s, nil)
	if err != nil {
		t.Fatalf("newRegistry: %v", err)
	}
	e := &engine.Executor{Graph: g, Runner: reg, Checkpointer: checkpoints}

	latest, err := checkpoints.Latest(ctx, "memgate-1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if _, err := e.Approve(ctx, "memgate-1", latest.Seq, "approve", nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	final, err := e.Run(ctx, "memgate-1")
	if err != nil {
		t.Fatalf("resuming the approved run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("resumed run ended %s, want succeeded", final.Status)
	}

	var report bytes.Buffer
	if code := mergeRunMemory(ctx, s, "memgate-1", &report); code != 0 {
		t.Fatalf("mergeRunMemory = %d, want 0\nreport:\n%s", code, report.String())
	}
	blocks, err := s.Blocks(ctx, "notes")
	if err != nil {
		t.Fatalf("Blocks(group): %v", err)
	}
	if len(blocks) != 1 || blocks[0].Label != "persona" || blocks[0].Content != "learned during the run" {
		t.Errorf("group blocks = %v, want the block the approved run wrote", blocks)
	}
	runs, err = s.RunsForThread(ctx, "memgate-1")
	if err != nil {
		t.Fatalf("RunsForThread: %v", err)
	}
	if len(runs) != 0 {
		t.Errorf("thread still has run branches %v, want none after completion", runs)
	}
}

func TestAgentRunWithoutMemoryToolUseCompletesWithoutTouchingTheStore(t *testing.T) {
	home := t.TempDir()
	memDir := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	// The memory flags are set but the graph never calls a memory tool,
	// so Fork never ran and completion has nothing to sweep.
	code, stdout, stderr := runCLI(t, home,
		"--memory-dir", memDir,
		"--memory-group", "notes",
		"--allow", "uppercase",
		"--set", `parts=["ok"]`,
		path)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	ctx := context.Background()
	s := openStore(t, memDir)
	runs, err := s.Runs(ctx)
	if err != nil {
		t.Fatalf("Runs: %v", err)
	}
	if len(runs) != 0 {
		t.Errorf("store holds run branches %v, want none for a run that used no memory tools", runs)
	}
	blocks, err := s.Blocks(ctx, "notes")
	if err != nil {
		t.Fatalf("Blocks(group): %v", err)
	}
	if len(blocks) != 0 {
		t.Errorf("group blocks = %v, want none", blocks)
	}
	records, err := s.Records(ctx, "notes")
	if err != nil {
		t.Fatalf("Records(group): %v", err)
	}
	if len(records) != 0 {
		t.Errorf("group records = %v, want none", records)
	}
}

func TestAgentRunMemoryMergeConflictPreservesTheBranchAndExitsDistinctly(t *testing.T) {
	memDir := t.TempDir()
	homeA := t.TempDir()
	gatePath := write(t, "memgate.yaml", memGateDef)
	updatePath := write(t, "memupdate.yaml", memUpdateDef)

	// The first thread writes its belief and parks, so its branch
	// outlives the invocation while the group is free to move on.
	code, stdout, stderr := runCLI(t, homeA,
		append(memoryArgs(memDir, "clash-a", "the cautious one"), gatePath)...)
	if code != exitParked {
		t.Fatalf("first run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}

	// The second thread writes the same label with different content and
	// completes first, advancing the group past the first thread's base.
	code, stdout, stderr = runCLI(t, homeA,
		append(memoryArgs(memDir, "clash-b", "the bold one"), updatePath)...)
	if code != 0 {
		t.Fatalf("second run exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	// The first thread again, in a fresh home so the checkpoint store
	// accepts the id: Fork reuses the surviving branch, the graph
	// succeeds, and completion walks into the conflict.
	homeB := t.TempDir()
	code, stdout, stderr = runCLI(t, homeB,
		append(memoryArgs(memDir, "clash-a", "the cautious one"), updatePath)...)
	if code != exitMemoryConflict {
		t.Fatalf("conflicted run exit code = %d, want %d\nstdout:\n%s\nstderr:\n%s", code, exitMemoryConflict, stdout, stderr)
	}
	if !strings.Contains(stdout, "succeeded") {
		t.Errorf("stdout does not say the graph itself succeeded:\n%s", stdout)
	}

	ctx := context.Background()
	s := openStore(t, memDir)

	// Nothing clobbered, nothing discarded: the branch survives with its
	// belief and the group keeps the belief that merged first.
	runs, err := s.RunsForThread(ctx, "clash-a")
	if err != nil {
		t.Fatalf("RunsForThread: %v", err)
	}
	if len(runs) != 1 {
		t.Fatalf("conflicted thread has %d run branches, want 1: the branch must survive", len(runs))
	}
	blocks, err := s.Blocks(ctx, "notes")
	if err != nil {
		t.Fatalf("Blocks(group): %v", err)
	}
	if len(blocks) != 1 || blocks[0].Content != "the bold one" {
		t.Errorf("group blocks = %v, want only the belief that merged first", blocks)
	}

	// The report names everything a person needs: the group, the
	// surviving branch, and the conflicting key.
	for _, want := range []string{"conflict", "notes", runs[0].Branch, "persona"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr does not mention %q:\n%s", want, stderr)
		}
	}
}
