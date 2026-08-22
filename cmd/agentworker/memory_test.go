package main

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/memory"
	"github.com/ishanphadke/agentworker/internal/sqlitestore"
)

// memLoadDef is the acceptance shape of agentworker-aeu: a graph whose
// entry tool node calls load_memory, feeding the group's blocks into
// channels as data. The group arrives through a channel like any other
// tool argument, so --set carries it the same way it carries everything
// else.
const memLoadDef = `
version: v1
name: memload
entry: load

state:
  group:         string
  memory_blocks: object
  memory_index:  object

nodes:
  load:
    kind: tool
    tool: load_memory
    args:
      group: group
`

// memUpdateDef writes one block through update_memory, the graph the
// write-path tests drive end to end.
const memUpdateDef = `
version: v1
name: memupdate
entry: remember

state:
  group:        string
  tier:         string
  label:        string
  content:      string
  memory_write: object

nodes:
  remember:
    kind: tool
    tool: update_memory
    args:
      group: group
      tier: tier
      label: label
      content: content
`

// memReadDef recalls records by query through read_memory, driving the
// Searcher adapter the composition root wires over the store's keyword
// search.
const memReadDef = `
version: v1
name: memread
entry: recall

state:
  group:          string
  query:          string
  memory_results: array

nodes:
  recall:
    kind: tool
    tool: read_memory
    args:
      group: group
      query: query
`

// seedMemory creates a store under dir whose group holds one merged
// block and one merged record, then closes it, because embedded Dolt
// holds an exclusive lock on the directory and the CLI under test has to
// be able to take it.
func seedMemory(t *testing.T, dir, group string) {
	t.Helper()
	ctx := context.Background()
	s, err := memory.Open(ctx, dir, memory.Options{})
	if err != nil {
		t.Fatalf("opening the memory store to seed it: %v", err)
	}
	if err := s.CreateGroup(ctx, group); err != nil {
		s.Close()
		t.Fatalf("CreateGroup: %v", err)
	}
	run, err := s.Fork(ctx, group, "seeder")
	if err != nil {
		s.Close()
		t.Fatalf("Fork: %v", err)
	}
	if _, err := s.PutBlock(ctx, run, memory.Origin{Thread: "seeder"}, "persona", "knows the release drill"); err != nil {
		s.Close()
		t.Fatalf("PutBlock: %v", err)
	}
	if _, _, err := s.PutRecord(ctx, run, memory.Origin{Thread: "seeder"}, "the deploy needs a canary window"); err != nil {
		s.Close()
		t.Fatalf("PutRecord: %v", err)
	}
	if err := s.Merge(ctx, run); err != nil {
		s.Close()
		t.Fatalf("Merge: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("closing the seeded store: %v", err)
	}
}

// spanTools reads which tools the run traced for thread out of the span
// store the CLI wrote. The CLI builds its Recorder internally, so there
// is no seam to interpose a recording double on the way wiring_test
// does, and reading the file back is the only view of what a whole run
// recorded.
func spanTools(t *testing.T, home, thread string) []string {
	t.Helper()
	db, err := sqlitestore.Open(filepath.Join(home, "spans.db"))
	if err != nil {
		t.Fatalf("opening the span store: %v", err)
	}
	defer db.Close()
	rows, err := db.Query("SELECT tool FROM tool_spans WHERE session_id = ? ORDER BY seq", thread)
	if err != nil {
		t.Fatalf("reading spans: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var tool string
		if err := rows.Scan(&tool); err != nil {
			t.Fatalf("scanning a span: %v", err)
		}
		out = append(out, tool)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("reading spans: %v", err)
	}
	return out
}

func TestAgentRunMemoryLoadReadsBlocks(t *testing.T) {
	home := t.TempDir()
	memDir := t.TempDir()
	seedMemory(t, memDir, "notes")
	path := write(t, "memload.yaml", memLoadDef)

	// No --allow anywhere: memory.DefaultRules for the configured group
	// is the only thing standing between this run and a default-ask park.
	code, stdout, stderr := runCLI(t, home,
		"--memory-dir", memDir,
		"--memory-group", "notes",
		"--thread", "memload-1",
		"--set", "group=notes",
		path)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, "knows the release drill") {
		t.Errorf("stdout does not carry the seeded block:\n%s", stdout)
	}
	if tools := spanTools(t, home, "memload-1"); !slices.Contains(tools, "load_memory") {
		t.Errorf("spans for the run = %v, want a load_memory span", tools)
	}
}

func TestAgentRunMemoryReadSearchesRecords(t *testing.T) {
	home := t.TempDir()
	memDir := t.TempDir()
	seedMemory(t, memDir, "notes")
	path := write(t, "memread.yaml", memReadDef)

	code, stdout, stderr := runCLI(t, home,
		"--memory-dir", memDir,
		"--memory-group", "notes",
		"--thread", "memread-1",
		"--set", "group=notes",
		"--set", "query=canary",
		path)

	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, "the deploy needs a canary window") {
		t.Errorf("stdout does not carry the seeded record the query matches:\n%s", stdout)
	}
	if tools := spanTools(t, home, "memread-1"); !slices.Contains(tools, "read_memory") {
		t.Errorf("spans for the run = %v, want a read_memory span", tools)
	}
}

func TestAgentRunMemoryUpdateWritesOnRunBranchNotGroup(t *testing.T) {
	home := t.TempDir()
	memDir := t.TempDir()
	path := write(t, "memupdate.yaml", memUpdateDef)

	// The group is not seeded: naming it with --memory-group is what
	// creates it, and the bundled default rules are what let the
	// own-group write run unattended.
	code, stdout, stderr := runCLI(t, home,
		"--memory-dir", memDir,
		"--memory-group", "notes",
		"--thread", "memwrite-1",
		"--set", "group=notes",
		"--set", "tier=block",
		"--set", "label=persona",
		"--set", "content=curious and careful",
		path)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	ctx := context.Background()
	s, err := memory.Open(ctx, memDir, memory.Options{})
	if err != nil {
		t.Fatalf("reopening the store the CLI wrote: %v", err)
	}
	t.Cleanup(func() { s.Close() })

	runs, err := s.RunsForThread(ctx, "memwrite-1")
	if err != nil {
		t.Fatalf("RunsForThread: %v", err)
	}
	if len(runs) != 1 {
		t.Fatalf("thread has %d run branches, want 1: the write did not fork off the group", len(runs))
	}
	blocks, err := s.Blocks(ctx, runs[0].Branch)
	if err != nil {
		t.Fatalf("Blocks(run): %v", err)
	}
	if len(blocks) != 1 || blocks[0].Label != "persona" || blocks[0].Content != "curious and careful" {
		t.Errorf("run branch blocks = %v, want the persona block", blocks)
	}

	// The group did not advance: merging or discarding a run branch is
	// run completion, agentworker-19o, and this change must not do it.
	groupBlocks, err := s.Blocks(ctx, "notes")
	if err != nil {
		t.Fatalf("Blocks(group): %v", err)
	}
	if len(groupBlocks) != 0 {
		t.Errorf("group blocks = %v, want none before any completion merges the run", groupBlocks)
	}

	if tools := spanTools(t, home, "memwrite-1"); !slices.Contains(tools, "update_memory") {
		t.Errorf("spans for the run = %v, want an update_memory span", tools)
	}
}

func TestAgentRunMemoryUserDenyBeatsTheBundledAllow(t *testing.T) {
	home := t.TempDir()
	memDir := t.TempDir()
	path := write(t, "memupdate.yaml", memUpdateDef)

	// Category precedence is the permission engine's own semantics: the
	// bundled allow for the own group sits in the allow group, so a user
	// deny wins over it exactly as it wins over any other allow.
	code, stdout, stderr := runCLI(t, home,
		"--memory-dir", memDir,
		"--memory-group", "notes",
		"--thread", "memdeny-1",
		"--deny", "update_memory(*)",
		"--set", "group=notes",
		"--set", "tier=block",
		"--set", "label=persona",
		"--set", "content=curious and careful",
		path)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1: the denied call ran\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "denied") {
		t.Errorf("stderr does not say the call was denied:\n%s", stderr)
	}

	ctx := context.Background()
	s, err := memory.Open(ctx, memDir, memory.Options{})
	if err != nil {
		t.Fatalf("reopening the store the CLI created: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	runs, err := s.RunsForThread(ctx, "memdeny-1")
	if err != nil {
		t.Fatalf("RunsForThread: %v", err)
	}
	if len(runs) != 0 {
		t.Errorf("thread has run branches %v, want none: the handler ran despite the deny", runs)
	}
}

func TestAgentRunWithoutMemoryFlagsLeavesMemoryToolsUnregistered(t *testing.T) {
	home := t.TempDir()
	path := write(t, "memupdate.yaml", memUpdateDef)

	// No memory flags, so the tools are simply absent and the graph fails
	// with the registry's ordinary unregistered-tool error, not anything
	// memory-specific.
	code, stdout, stderr := runCLI(t, home,
		"--set", "group=notes",
		"--set", "tier=block",
		"--set", "label=persona",
		"--set", "content=curious and careful",
		path)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, `no tool registered as "update_memory"`) {
		t.Errorf("stderr does not report the ordinary unregistered-tool error:\n%s", stderr)
	}
}

func TestAgentRunWithoutMemoryFlagsIsUnchanged(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	code, stdout, stderr := runCLI(t, home,
		"--allow", "uppercase",
		"--set", `parts=["ok"]`,
		path)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if !strings.Contains(stdout, "succeeded") {
		t.Errorf("stdout does not say the run succeeded:\n%s", stdout)
	}

	// An unconfigured run never opens a memory store, so the home holds
	// exactly the two SQLite files it holds today and nothing Dolt-shaped
	// appears anywhere.
	entries, err := os.ReadDir(home)
	if err != nil {
		t.Fatalf("reading the home directory: %v", err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	slices.Sort(names)
	if want := []string{"checkpoints.db", "spans.db"}; !slices.Equal(names, want) {
		t.Errorf("home holds %v, want exactly %v", names, want)
	}
}

func TestAgentRunMemoryFlagsGoTogether(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)

	tests := []struct {
		name string
		args []string
	}{
		{name: "dir without group", args: []string{"--memory-dir", t.TempDir()}},
		{name: "group without dir", args: []string{"--memory-group", "notes"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code, stdout, stderr := runCLI(t, home, append(tt.args, path)...)
			if code != 2 {
				t.Fatalf("exit code = %d, want 2\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
			}
			if !strings.Contains(stderr, "--memory-dir") || !strings.Contains(stderr, "--memory-group") {
				t.Errorf("stderr does not name both memory flags:\n%s", stderr)
			}
		})
	}
}
