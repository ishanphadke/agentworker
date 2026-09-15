package memory

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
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
	for _, tool := range []tools.Tool{LoadMemoryTool(s), ReadMemoryTool(search), UpdateMemoryTool(s, nil)} {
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
	for _, tool := range []tools.Tool{LoadMemoryTool(s), ReadMemoryTool(&stubSearcher{}), UpdateMemoryTool(s, nil)} {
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
	handler := UpdateMemoryTool(s, nil).Handler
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

// fanOutGraph fans one entry step out to two update_memory nodes that run
// in the same super-step, with the receipt channel declared as receipts
// says. The entry node is read_memory only because a fan-out needs a
// single node to fan out from and recall is the cheapest allowed one.
func fanOutGraph(receipts string) string {
	return `
version: v1
name: memory_fan_out
entry: recall
state:
  group:          string
  query:          string
  tier:           string
  label_a:        string
  content_a:      string
  label_b:        string
  content_b:      string
  memory_results: array
  memory_write:   ` + receipts + `
nodes:
  recall:  { kind: tool, tool: read_memory, args: { group: group, query: query }, routes: [found] }
  write_a: { kind: tool, tool: update_memory, args: { group: group, tier: tier, label: label_a, content: content_a } }
  write_b: { kind: tool, tool: update_memory, args: { group: group, tier: tier, label: label_b, content: content_b } }
edges:
  recall:
    found: [write_a, write_b]
`
}

// headOf reads the commit hash at ref's head independently of the code
// under test, the way logMessages reads the messages.
func headOf(t *testing.T, s *Store, ref string) string {
	t.Helper()
	ctx := context.Background()
	conn, err := s.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := useBranch(ctx, conn, ref); err != nil {
		t.Fatal(err)
	}
	hashes, err := queryStrings(ctx, conn, "SELECT commit_hash FROM dolt_log LIMIT 1")
	if err != nil {
		t.Fatal(err)
	}
	if len(hashes) != 1 {
		t.Fatalf("dolt_log on %s returned %d rows, want 1", ref, len(hashes))
	}
	return hashes[0]
}

// The documented failure mode behind the fan-out constraint: two
// update_memory nodes in one super-step collide on a replace-reduced
// receipt channel, and the collision surfaces as a step-level merge error
// that bypasses node error routes and fails the run after both Dolt
// commits already landed on the run branch. This test pins that behavior
// so the constraint documented on the channel consts stays true, not to
// bless it.
func TestUpdateMemoryFanOutOnReplaceChannelFailsRunAfterCommits(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	if err := s.CreateGroup(ctx, "research"); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	tr := memToolRunner(t, s, &stubSearcher{}, mustDefaultRules(t, "research"), &toolSpyRecorder{})
	e, g, cp := memExecutor(t, fanOutGraph("object"), tr)
	seedThread(t, cp, g, "t1", map[string]any{
		"group": "research", "query": "q", "tier": "block",
		"label_a": "alpha", "content_a": "first",
		"label_b": "beta", "content_b": "second",
	})

	final, err := e.Run(ctx, "t1")
	if err == nil {
		t.Fatal("want the colliding receipts to fail the run")
	}
	if !strings.Contains(err.Error(), ChannelWrite) || !strings.Contains(err.Error(), "replace") {
		t.Errorf("error = %v, want the replace collision on %s named", err, ChannelWrite)
	}
	if final == nil || final.Status != engine.StatusFailed {
		t.Fatalf("final = %+v, want a failed checkpoint", final)
	}

	msgs := logMessages(t, s, runBranchName("research", "t1"))
	for _, want := range []string{
		"put block alpha (thread=t1 seq=0)",
		"put block beta (thread=t1 seq=0)",
	} {
		if !contains(msgs, want) {
			t.Errorf("run branch log = %v, want %q: both commits land before the merge error fails the run", msgs, want)
		}
	}
}

// The supported fan-out pattern: declaring the receipt channel with the
// append reducer lets several update_memory nodes share one super-step,
// each receipt arriving as one element of an array, and the whole run
// merges to the group cleanly afterwards.
func TestUpdateMemoryFanOutOnAppendChannelCollectsBothReceipts(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	if err := s.CreateGroup(ctx, "research"); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	tr := memToolRunner(t, s, &stubSearcher{}, mustDefaultRules(t, "research"), &toolSpyRecorder{})
	e, g, cp := memExecutor(t, fanOutGraph("{ type: array, reducer: append }"), tr)
	seedThread(t, cp, g, "t1", map[string]any{
		"group": "research", "query": "q", "tier": "block",
		"label_a": "alpha", "content_a": "first",
		"label_b": "beta", "content_b": "second",
	})

	final, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}

	receipts, _ := final.State.Get(ChannelWrite)
	list, ok := receipts.([]any)
	if !ok || len(list) != 2 {
		t.Fatalf("%s = %v, want an array of the two receipts", ChannelWrite, receipts)
	}
	labels := map[string]bool{}
	for _, r := range list {
		got, ok := r.(map[string]any)
		if !ok {
			t.Fatalf("receipt = %T, want an object", r)
		}
		if got["noop"] != false || got["commit"] == "" {
			t.Errorf("receipt = %v, want a real commit and noop=false", got)
		}
		labels[got["label"].(string)] = true
	}
	if !labels["alpha"] || !labels["beta"] {
		t.Errorf("receipt labels = %v, want alpha and beta", labels)
	}

	run, err := s.Fork(ctx, "research", "t1")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if err := s.Merge(ctx, run); err != nil {
		t.Fatalf("Merge: %v", err)
	}
	blocks, err := s.Blocks(ctx, "research")
	if err != nil {
		t.Fatalf("Blocks: %v", err)
	}
	if len(blocks) != 2 || blocks[0].Label != "alpha" || blocks[1].Label != "beta" {
		t.Errorf("group blocks after merge = %v, want alpha and beta", blocks)
	}
}

// A sibling parking mid-step discards the step's results but not the Dolt
// commit an earlier node in the step already made, and the resumed step
// replays that write as a no-op. The surviving receipt must report the
// state that exists, a write already committed on the run branch, rather
// than commit:"" as if nothing ever landed.
func TestUpdateMemoryReplayAfterParkedSiblingReportsCommittedState(t *testing.T) {
	const parkReplayGraph = `
version: v1
name: memory_park_replay
entry: recall
state:
  group:          string
  query:          string
  tier:           string
  label:          string
  content:        string
  memory_results: array
  memory_write:   object
  memory_blocks:  object
  memory_index:   object
nodes:
  recall: { kind: tool, tool: read_memory, args: { group: group, query: query }, routes: [found] }
  a_write: { kind: tool, tool: update_memory, args: { group: group, tier: tier, label: label, content: content } }
  b_load: { kind: tool, tool: load_memory, args: { group: group } }
edges:
  recall:
    found: [a_write, b_load]
`
	ctx := context.Background()
	s, _ := testStore(t)
	if err := s.CreateGroup(ctx, "g"); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	// update_memory and read_memory are allowed, load_memory is not, so
	// b_load parks on the default ask after a_write already committed.
	rules, err := permissions.ParseRuleSet(nil, nil, []string{"update_memory(g/block/*)", "read_memory"})
	if err != nil {
		t.Fatalf("ParseRuleSet: %v", err)
	}
	tr := memToolRunner(t, s, &stubSearcher{}, rules, &toolSpyRecorder{})
	e, g, cp := memExecutor(t, parkReplayGraph, tr)
	seedThread(t, cp, g, "t1", map[string]any{
		"group": "g", "query": "q", "tier": "block", "label": "notes", "content": "written before the park",
	})

	parked, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != engine.StatusAwaitingApproval || parked.Node != "b_load" {
		t.Fatalf("parked = %v on %q, want awaiting_approval on b_load", parked.Status, parked.Node)
	}
	branch := runBranchName("g", "t1")
	if msgs := logMessages(t, s, branch); !contains(msgs, "put block notes (thread=t1 seq=0)") {
		t.Fatalf("run branch log = %v, want a_write's commit landed before the park", msgs)
	}
	if receipt, _ := parked.State.Get(ChannelWrite); len(receipt.(map[string]any)) != 0 {
		t.Fatalf("parked receipt = %v, want the step's writes discarded by the park", receipt)
	}

	if _, err := e.Approve(ctx, "t1", parked.Seq, tools.RouteApprove, nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	final, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("run after approval: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}

	receipt, _ := final.State.Get(ChannelWrite)
	got, ok := receipt.(map[string]any)
	if !ok || len(got) == 0 {
		t.Fatalf("%s = %v, want the replayed write's receipt", ChannelWrite, receipt)
	}
	if got["noop"] != true {
		t.Errorf("noop = %v, want true: the replay changed nothing", got["noop"])
	}
	head := headOf(t, s, branch)
	if got["commit"] != head {
		t.Errorf("commit = %q, want the run branch head %q: the branch carries the write and the receipt must say so", got["commit"], head)
	}
}

// load_memory's index must be one consistent snapshot: the blocks and the
// live record count read under one hold of the store lock, so a merge
// landing between them cannot produce a pair matching no group head. The
// writer keeps the two in lockstep, one count block rewrite and one new
// record per merge, so any torn read shows up as a mismatch.
func TestLoadMemoryIndexIsOneConsistentSnapshot(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	seed := testRun(t, s, "g", "seed")
	if _, err := s.PutBlock(ctx, seed, Origin{Thread: "seed"}, "count", "0"); err != nil {
		t.Fatalf("PutBlock: %v", err)
	}
	if err := s.Merge(ctx, seed); err != nil {
		t.Fatalf("Merge: %v", err)
	}
	handler := LoadMemoryTool(s).Handler

	const merges = 12
	done := make(chan struct{})
	errc := make(chan error, 1)
	go func() {
		defer close(done)
		for i := 1; i <= merges; i++ {
			thread := fmt.Sprintf("w%d", i)
			run, err := s.Fork(ctx, "g", thread)
			if err != nil {
				errc <- fmt.Errorf("Fork %d: %w", i, err)
				return
			}
			if _, err := s.PutBlock(ctx, run, Origin{Thread: thread}, "count", strconv.Itoa(i)); err != nil {
				errc <- fmt.Errorf("PutBlock %d: %w", i, err)
				return
			}
			if _, _, err := s.PutRecord(ctx, run, Origin{Thread: thread}, fmt.Sprintf("record %d", i)); err != nil {
				errc <- fmt.Errorf("PutRecord %d: %w", i, err)
				return
			}
			if err := s.Merge(ctx, run); err != nil {
				errc <- fmt.Errorf("Merge %d: %w", i, err)
				return
			}
		}
	}()

	for {
		writes, err := handler(ctx, map[string]any{"group": "g"})
		if err != nil {
			t.Fatalf("load_memory: %v", err)
		}
		blocks := writes[ChannelBlocks].(map[string]any)
		index := writes[ChannelIndex].(map[string]any)
		content, _ := blocks["count"].(string)
		want, err := strconv.Atoi(content)
		if err != nil {
			t.Fatalf("count block = %q: %v", content, err)
		}
		if records := index["records"].(int); records != want {
			t.Fatalf("torn index: blocks come from the head after merge %d but the record count says %d, a pair matching no group head", want, records)
		}
		select {
		case <-done:
			select {
			case err := <-errc:
				t.Fatalf("writer: %v", err)
			default:
			}
			return
		default:
		}
	}
}

func TestUpdateMemorySurfaceForms(t *testing.T) {
	s, _ := testStore(t)
	surface := UpdateMemoryTool(s, nil).Surface
	if got := surface(map[string]any{"group": "research", "tier": "block", "label": "persona"}); got != "research/block/persona" {
		t.Errorf("block surface = %q, want research/block/persona", got)
	}
	if got := surface(map[string]any{"group": "research", "tier": "record"}); got != "research/record" {
		t.Errorf("record surface = %q, want research/record", got)
	}
}

// Which of these tools' failures a caller can fix by calling again, and
// which it cannot, is this package's to declare: internal/agents reports
// the first kind back to the model as that call's result and fails the
// node on the second, and nothing there reads an error's text to guess.
// So the classification is the contract, and it is pinned here.
//
// Getting it wrong either way is a real failure. Marked fatal, one
// missing argument kills an unattended pass that had already done good
// work, which is what agentworker-vlk's review found live. Marked
// fixable, a store that will not answer invites the model to try again
// until its budget is gone.
func TestMemoryToolsSayWhichFailuresTheCallerCanFix(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	if err := s.CreateGroup(ctx, "research"); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	thread := engine.WithThreadID(ctx, "t1")
	run, err := s.Fork(ctx, "research", "t1")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	dead, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 1}, "the first thing")
	if err != nil {
		t.Fatalf("PutRecord: %v", err)
	}
	if _, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 2}, "the replacement", dead); err != nil {
		t.Fatalf("superseding: %v", err)
	}

	limited, _ := testStore(t)
	if err := limited.CreateGroup(ctx, "research"); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	limited.opts.BlockLimit = 4

	update := UpdateMemoryTool(s, nil).Handler
	read := ReadMemoryTool(&stubSearcher{}).Handler
	load := LoadMemoryTool(s).Handler

	for _, tc := range []struct {
		name  string
		call  func() error
		fixed bool
	}{
		{"a block write with no label", func() error {
			_, err := update(thread, map[string]any{"group": "research", "tier": "block", "content": "x"})
			return err
		}, true},
		{"a search with no query", func() error {
			_, err := read(thread, map[string]any{"group": "research"})
			return err
		}, true},
		{"a group name the store will not take", func() error {
			_, err := load(thread, map[string]any{"group": "runs"})
			return err
		}, true},
		{"a group nothing created", func() error {
			_, err := update(thread, map[string]any{"group": "elsewhere", "tier": "record", "content": "x"})
			return err
		}, true},
		{"an id already superseded", func() error {
			_, err := update(thread, map[string]any{"group": "research", "tier": "record", "content": "another go", "supersedes": []any{dead}})
			return err
		}, true},
		{"an id that is not there", func() error {
			_, err := update(thread, map[string]any{"group": "research", "tier": "record", "content": "over nothing", "supersedes": []any{"nosuchrecord"}})
			return err
		}, true},
		{"a block over its limit", func() error {
			_, err := UpdateMemoryTool(limited, nil).Handler(thread, map[string]any{"group": "research", "tier": "block", "label": "persona", "content": "far too long"})
			return err
		}, true},
		{"empty content", func() error {
			_, err := update(thread, map[string]any{"group": "research", "tier": "record", "content": ""})
			return err
		}, true},
		{"a call made outside a run", func() error {
			_, err := update(ctx, map[string]any{"group": "research", "tier": "record", "content": "x"})
			return err
		}, false},
		{"a searcher nobody wired", func() error {
			_, err := ReadMemoryTool(nil).Handler(thread, map[string]any{"group": "research", "query": "anything"})
			return err
		}, false},
		{"a store that will not answer", func() error {
			_, err := ReadMemoryTool(brokenSearcher{}).Handler(thread, map[string]any{"group": "research", "query": "anything"})
			return err
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call()
			if err == nil {
				t.Fatal("the call succeeded, want it to fail")
			}
			var invalid *tools.ArgumentError
			if got := errors.As(err, &invalid); got != tc.fixed {
				t.Errorf("err = %v; reads as a bad argument: %v, want %v", err, got, tc.fixed)
			}
		})
	}

	// The chain survives the marking, so a caller that wants the sizes
	// off a block-limit failure still gets them.
	_, err = UpdateMemoryTool(limited, nil).Handler(thread, map[string]any{"group": "research", "tier": "block", "label": "persona", "content": "far too long"})
	var limit *BlockLimitError
	if !errors.As(err, &limit) || limit.Limit != 4 {
		t.Errorf("err = %v, want a *BlockLimitError still matchable underneath", err)
	}
}

// brokenSearcher is a search backend that fails, which is the store
// failing rather than the call being wrong.
type brokenSearcher struct{}

func (brokenSearcher) Search(context.Context, string, string, int) ([]Record, error) {
	return nil, errors.New("the index is unreadable")
}
