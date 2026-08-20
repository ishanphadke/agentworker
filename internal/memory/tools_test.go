package memory

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// toolSpyRecorder keeps every span in memory so a test can count what
// dispatch traced, mirroring internal/tools' own test recorder.
type toolSpyRecorder struct {
	mu    sync.Mutex
	spans []observability.Span
}

func (r *toolSpyRecorder) Record(ctx context.Context, span observability.Span) (observability.Span, error) {
	if err := span.Validate(); err != nil {
		return observability.Span{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	span.Seq = len(r.spans)
	if span.Time.IsZero() {
		span.Time = time.Now()
	}
	r.spans = append(r.spans, span)
	return span, nil
}

func (r *toolSpyRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.spans)
}

var _ observability.Recorder = (*toolSpyRecorder)(nil)

// stubSearcher stands in for the search slice, which is built
// concurrently. It records what read_memory asked for and answers with
// canned records.
type stubSearcher struct {
	group, query string
	limit        int
	results      []Record
	err          error
}

func (s *stubSearcher) Search(ctx context.Context, group, query string, limit int) ([]Record, error) {
	s.group, s.query, s.limit = group, query, limit
	return s.results, s.err
}

// memToolRunner registers all three memory tools in a real Registry and
// wraps them in a real ToolRunner, the same dispatch chokepoint
// production uses.
func memToolRunner(t *testing.T, s *Store, search Searcher, rules permissions.RuleSet, rec observability.Recorder) *tools.ToolRunner {
	t.Helper()
	reg := tools.NewRegistry()
	for _, tool := range []tools.Tool{LoadMemoryTool(s), ReadMemoryTool(search), UpdateMemoryTool(s)} {
		if err := reg.Register(tool); err != nil {
			t.Fatalf("Register(%s): %v", tool.Name, err)
		}
	}
	tr, err := tools.NewToolRunner(reg, rules, rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}
	return tr
}

func memExecutor(t *testing.T, def string, tr *tools.ToolRunner) (*engine.Executor, *engine.Graph, engine.Checkpointer) {
	t.Helper()
	g, err := engine.Load([]byte(def), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	cp := engine.NewMemoryCheckpointer()
	return &engine.Executor{Graph: g, Runner: tr, Checkpointer: cp}, g, cp
}

// seedThread checkpoints a fresh thread with values written into the
// graph's channels, so tool args resolve from state the way they do in a
// real run.
func seedThread(t *testing.T, cp engine.Checkpointer, g *engine.Graph, thread string, values map[string]any) {
	t.Helper()
	st := engine.NewState(g.Channels)
	if len(values) > 0 {
		if err := st.Merge(g.Channels, map[string]engine.Writes{"seed": values}); err != nil {
			t.Fatalf("seeding state: %v", err)
		}
	}
	if _, err := cp.Save(context.Background(), &engine.Checkpoint{
		ThreadID: thread,
		Status:   engine.StatusRunning,
		State:    st,
		Next:     []string{g.Entry},
	}); err != nil {
		t.Fatalf("seeding checkpoint: %v", err)
	}
}

func mustDefaultRules(t *testing.T, group string) permissions.RuleSet {
	t.Helper()
	rs, err := DefaultRules(group)
	if err != nil {
		t.Fatalf("DefaultRules(%s): %v", group, err)
	}
	return rs
}

const updateBlockGraph = `
version: v1
name: memory_update_block
entry: write
state:
  group:        string
  tier:         string
  label:        string
  content:      string
  memory_write: object
nodes:
  write: { kind: tool, tool: update_memory, args: { group: group, tier: tier, label: label, content: content } }
`

const updateRecordGraph = `
version: v1
name: memory_update_record
entry: write
state:
  group:        string
  tier:         string
  content:      string
  memory_write: object
nodes:
  write: { kind: tool, tool: update_memory, args: { group: group, tier: tier, content: content } }
`

const loadGraph = `
version: v1
name: memory_load
entry: load
state:
  group:         string
  memory_blocks: object
  memory_index:  object
nodes:
  load: { kind: tool, tool: load_memory, args: { group: group } }
`

const readGraph = `
version: v1
name: memory_read
entry: recall
state:
  group:          string
  query:          string
  memory_results: array
nodes:
  recall: { kind: tool, tool: read_memory, args: { group: group, query: query } }
`

func TestMemoryToolsRegisterInASharedRegistry(t *testing.T) {
	s, _ := testStore(t)
	reg := tools.NewRegistry()
	for _, tool := range []tools.Tool{LoadMemoryTool(s), ReadMemoryTool(&stubSearcher{}), UpdateMemoryTool(s)} {
		if err := reg.Register(tool); err != nil {
			t.Fatalf("Register(%s): %v", tool.Name, err)
		}
	}
	want := []string{"load_memory", "read_memory", "update_memory"}
	if got := reg.Names(); !reflect.DeepEqual(got, want) {
		t.Errorf("Names() = %v, want %v", got, want)
	}
}

// The core isolation invariant, driven through a real Executor: an
// allowed update_memory call commits on the thread's run branch and the
// group sees nothing until the store is told to merge.
func TestUpdateMemoryWritesOnRunBranchNotGroupUntilMerge(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	if err := s.CreateGroup(ctx, "research"); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	rec := &toolSpyRecorder{}
	tr := memToolRunner(t, s, &stubSearcher{}, mustDefaultRules(t, "research"), rec)

	e, g, cp := memExecutor(t, updateBlockGraph, tr)
	seedThread(t, cp, g, "t1", map[string]any{
		"group": "research", "tier": "block", "label": "persona", "content": "curious and careful",
	})
	final, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}

	receipt, _ := final.State.Get(ChannelWrite)
	got, ok := receipt.(map[string]any)
	if !ok {
		t.Fatalf("memory_write = %T, want an object receipt", receipt)
	}
	if got["noop"] != false || got["commit"] == "" {
		t.Errorf("receipt = %v, want a real commit and noop=false", got)
	}
	if got["group"] != "research" || got["tier"] != "block" || got["label"] != "persona" {
		t.Errorf("receipt = %v, want the write's coordinates echoed back", got)
	}

	groupBlocks, err := s.Blocks(ctx, "research")
	if err != nil {
		t.Fatalf("Blocks(group): %v", err)
	}
	if len(groupBlocks) != 0 {
		t.Fatalf("group sees %v before any merge, want nothing", groupBlocks)
	}

	run, err := s.Fork(ctx, "research", "t1")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	runBlocks, err := s.Blocks(ctx, run.Branch)
	if err != nil {
		t.Fatalf("Blocks(run): %v", err)
	}
	if len(runBlocks) != 1 || runBlocks[0].Label != "persona" || runBlocks[0].Content != "curious and careful" {
		t.Fatalf("run branch blocks = %v, want the persona block", runBlocks)
	}
	if msgs := logMessages(t, s, run.Branch); !contains(msgs, "put block persona (thread=t1 seq=0)") {
		t.Errorf("run branch log = %v, want the write's commit message with its origin", msgs)
	}

	// A second thread writes a record through the same dispatch path.
	e2, g2, cp2 := memExecutor(t, updateRecordGraph, tr)
	seedThread(t, cp2, g2, "t2", map[string]any{
		"group": "research", "tier": "record", "content": "the CI needs the gms_pure_go tag",
	})
	final2, err := e2.Run(ctx, "t2")
	if err != nil {
		t.Fatalf("record Run: %v", err)
	}
	if final2.Status != engine.StatusSucceeded {
		t.Fatalf("record status = %v, want succeeded", final2.Status)
	}
	receipt2, _ := final2.State.Get(ChannelWrite)
	got2 := receipt2.(map[string]any)
	if got2["id"] == "" || got2["tier"] != "record" {
		t.Errorf("record receipt = %v, want a record id", got2)
	}
	if recs, _ := s.Records(ctx, "research"); len(recs) != 0 {
		t.Fatalf("group sees %d records before any merge, want none", len(recs))
	}

	// Only a deliberate store.Merge lands either run on the group.
	run2, err := s.Fork(ctx, "research", "t2")
	if err != nil {
		t.Fatalf("Fork t2: %v", err)
	}
	if err := s.Merge(ctx, run); err != nil {
		t.Fatalf("Merge t1: %v", err)
	}
	if err := s.Merge(ctx, run2); err != nil {
		t.Fatalf("Merge t2: %v", err)
	}
	groupBlocks, err = s.Blocks(ctx, "research")
	if err != nil {
		t.Fatalf("Blocks after merge: %v", err)
	}
	if len(groupBlocks) != 1 || groupBlocks[0].Label != "persona" {
		t.Errorf("group blocks after merge = %v, want the persona block", groupBlocks)
	}
	recs, err := s.Records(ctx, "research")
	if err != nil {
		t.Fatalf("Records after merge: %v", err)
	}
	if len(recs) != 1 || recs[0].Content != "the CI needs the gms_pure_go tag" {
		t.Errorf("group records after merge = %v, want the one record", recs)
	}
	if rec.count() != 2 {
		t.Errorf("recorded %d spans, want 2, one per dispatched write", rec.count())
	}
}

// The canonical surface under scoped rules: update_memory(g/block/*)
// allows a write inside g's block tier and leaves a write into another
// group unmatched, so it parks on the engine's default ask with the
// handler never run.
func TestUpdateMemoryScopedRuleAllowsOwnGroupAndParksOthers(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	for _, group := range []string{"g", "other"} {
		if err := s.CreateGroup(ctx, group); err != nil {
			t.Fatalf("CreateGroup(%s): %v", group, err)
		}
	}
	rules, err := permissions.ParseRuleSet(nil, nil, []string{"update_memory(g/block/*)"})
	if err != nil {
		t.Fatalf("ParseRuleSet: %v", err)
	}
	rec := &toolSpyRecorder{}
	tr := memToolRunner(t, s, &stubSearcher{}, rules, rec)
	e, g, cp := memExecutor(t, updateBlockGraph, tr)

	seedThread(t, cp, g, "t-own", map[string]any{
		"group": "g", "tier": "block", "label": "notes", "content": "in scope",
	})
	own, err := e.Run(ctx, "t-own")
	if err != nil {
		t.Fatalf("Run(t-own): %v", err)
	}
	if own.Status != engine.StatusSucceeded {
		t.Fatalf("own-group status = %v, want succeeded", own.Status)
	}

	seedThread(t, cp, g, "t-other", map[string]any{
		"group": "other", "tier": "block", "label": "notes", "content": "out of scope",
	})
	parked, err := e.Run(ctx, "t-other")
	if err != nil {
		t.Fatalf("Run(t-other): %v", err)
	}
	if parked.Status != engine.StatusAwaitingApproval {
		t.Fatalf("other-group status = %v, want awaiting_approval: the scoped rule must not match other/block/notes", parked.Status)
	}
	if hasBranch(t, s, runBranchName("other", "t-other")) {
		t.Error("a run branch exists for the parked call, so the handler ran before approval")
	}
	if rec.count() != 1 {
		t.Errorf("recorded %d spans, want 1: the parked ask records nothing until answered", rec.count())
	}
}

// Overflowing a block's limit is a tool error the caller can type-assert,
// with nothing stored in any form.
func TestUpdateMemoryBlockOverflowSurfacesAsToolError(t *testing.T) {
	ctx := context.Background()
	s, err := Open(ctx, t.TempDir(), Options{BlockLimits: map[string]int{"persona": 8}})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	if err := s.CreateGroup(ctx, "research"); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	tr := memToolRunner(t, s, &stubSearcher{}, mustDefaultRules(t, "research"), &toolSpyRecorder{})
	e, g, cp := memExecutor(t, updateBlockGraph, tr)
	seedThread(t, cp, g, "t1", map[string]any{
		"group": "research", "tier": "block", "label": "persona", "content": "far too long for eight characters",
	})

	final, err := e.Run(ctx, "t1")
	if err == nil {
		t.Fatal("want the overflow to fail the run, since the graph has no error route")
	}
	var ble *BlockLimitError
	if !errors.As(err, &ble) {
		t.Fatalf("error = %v, want a *BlockLimitError in the chain", err)
	}
	if ble.Label != "persona" || ble.Limit != 8 {
		t.Errorf("BlockLimitError = %+v, want label persona with limit 8", ble)
	}
	if final == nil || final.Status != engine.StatusFailed {
		t.Fatalf("final = %+v, want a failed checkpoint", final)
	}

	run, err := s.Fork(ctx, "research", "t1")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if blocks, _ := s.Blocks(ctx, run.Branch); len(blocks) != 0 {
		t.Errorf("run branch blocks = %v, want nothing: an overflowed write must not land truncated or at all", blocks)
	}
}

// load_memory returns a group's blocks and index as ordinary channel
// writes: data a downstream node reads, never instructions.
func TestLoadMemoryReturnsBlocksAndIndexAsWrites(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "research", "seeder")
	if _, err := s.PutBlock(ctx, run, Origin{Thread: "seeder"}, "persona", "knows Go"); err != nil {
		t.Fatalf("PutBlock: %v", err)
	}
	if _, err := s.PutBlock(ctx, run, Origin{Thread: "seeder"}, "task", "review PRs"); err != nil {
		t.Fatalf("PutBlock: %v", err)
	}
	if _, _, err := s.PutRecord(ctx, run, Origin{Thread: "seeder"}, "the CI needs a build tag"); err != nil {
		t.Fatalf("PutRecord: %v", err)
	}
	if err := s.Merge(ctx, run); err != nil {
		t.Fatalf("Merge: %v", err)
	}

	tr := memToolRunner(t, s, &stubSearcher{}, mustDefaultRules(t, "research"), &toolSpyRecorder{})
	e, g, cp := memExecutor(t, loadGraph, tr)
	seedThread(t, cp, g, "t1", map[string]any{"group": "research"})
	final, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}

	blocks, _ := final.State.Get(ChannelBlocks)
	wantBlocks := map[string]any{"persona": "knows Go", "task": "review PRs"}
	if !reflect.DeepEqual(blocks, wantBlocks) {
		t.Errorf("memory_blocks = %v, want %v", blocks, wantBlocks)
	}
	index, _ := final.State.Get(ChannelIndex)
	wantIndex := map[string]any{
		"group":   "research",
		"blocks":  []any{"persona", "task"},
		"records": 1,
	}
	if !reflect.DeepEqual(index, wantIndex) {
		t.Errorf("memory_index = %v, want %v", index, wantIndex)
	}
}

// read_memory is recall through whatever Searcher composition wired in.
// The tool passes the group, the query, and its result bound through,
// and lays the records out on the results channel in the searcher's
// order.
func TestReadMemoryRoutesThroughAStubSearcher(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	if err := s.CreateGroup(ctx, "research"); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	stub := &stubSearcher{results: []Record{
		{ID: "r1", Content: "the sky was blue", Thread: "t9", Seq: 0, CreatedAt: time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)},
		{ID: "r2", Content: "blue is preferred", Thread: "t9", Seq: 0, CreatedAt: time.Date(2026, 8, 2, 12, 0, 0, 0, time.UTC)},
	}}
	tr := memToolRunner(t, s, stub, mustDefaultRules(t, "research"), &toolSpyRecorder{})
	e, g, cp := memExecutor(t, readGraph, tr)
	seedThread(t, cp, g, "t1", map[string]any{"group": "research", "query": "favorite color"})

	final, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}
	if stub.group != "research" || stub.query != "favorite color" {
		t.Errorf("searcher got group=%q query=%q, want research/favorite color", stub.group, stub.query)
	}
	if stub.limit <= 0 {
		t.Errorf("searcher got limit=%d, want a positive bound", stub.limit)
	}

	results, _ := final.State.Get(ChannelResults)
	list, ok := results.([]any)
	if !ok || len(list) != 2 {
		t.Fatalf("memory_results = %v, want the stub's two records", results)
	}
	first := list[0].(map[string]any)
	if first["id"] != "r1" || first["content"] != "the sky was blue" || first["thread"] != "t9" {
		t.Errorf("first result = %v, want r1's fields", first)
	}
	if first["created_at"] != "2026-08-01T12:00:00Z" {
		t.Errorf("created_at = %v, want RFC 3339", first["created_at"])
	}
}

// Argument validation happens before anything touches the store, so a
// malformed call is a cheap deterministic error rather than a fork.
func TestUpdateMemoryArgumentValidation(t *testing.T) {
	s, _ := testStore(t)
	handler := UpdateMemoryTool(s).Handler
	ctx := context.Background()

	cases := []struct {
		name string
		args map[string]any
		want string
	}{
		{"unknown tier", map[string]any{"group": "g", "tier": "banana", "content": "x"}, "unknown tier"},
		{"block without label", map[string]any{"group": "g", "tier": "block", "content": "x"}, "needs a label"},
		{"record with label", map[string]any{"group": "g", "tier": "record", "label": "l", "content": "x"}, "no label"},
		{"block with supersedes", map[string]any{"group": "g", "tier": "block", "label": "l", "content": "x", "supersedes": []any{"r1"}}, "supersedes applies to records"},
		{"supersedes wrong type", map[string]any{"group": "g", "tier": "record", "content": "x", "supersedes": "r1"}, "want a list"},
	}
	for _, tc := range cases {
		if _, err := handler(ctx, tc.args); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want it to mention %q", tc.name, err, tc.want)
		}
	}

	// Valid arguments with no engine thread id fail before forking, since
	// there is no run branch to write on.
	_, err := handler(ctx, map[string]any{"group": "g", "tier": "block", "label": "l", "content": "x"})
	if err == nil || !strings.Contains(err.Error(), "thread") {
		t.Errorf("err = %v, want a missing-thread error outside an engine run", err)
	}
}

func TestUpdateMemorySurfaceForms(t *testing.T) {
	s, _ := testStore(t)
	surface := UpdateMemoryTool(s).Surface
	if got := surface(map[string]any{"group": "research", "tier": "block", "label": "persona"}); got != "research/block/persona" {
		t.Errorf("block surface = %q, want research/block/persona", got)
	}
	if got := surface(map[string]any{"group": "research", "tier": "record"}); got != "research/record" {
		t.Errorf("record surface = %q, want research/record", got)
	}
}
