package tools

import (
	"context"
	"database/sql"
	"path/filepath"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
)

// spyRecorder is an observability.Recorder that keeps every span in memory
// so a test can inspect exactly what dispatch traced, without needing
// package-internal access to SQLiteRecorder's schema.
type spyRecorder struct {
	mu    sync.Mutex
	spans []observability.Span
}

func (s *spyRecorder) Record(ctx context.Context, span observability.Span) (observability.Span, error) {
	if err := span.Validate(); err != nil {
		return observability.Span{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	span.Seq = len(s.spans)
	if span.Time.IsZero() {
		span.Time = time.Now()
	}
	s.spans = append(s.spans, span)
	return span, nil
}

func (s *spyRecorder) all() []observability.Span {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]observability.Span(nil), s.spans...)
}

var _ observability.Recorder = (*spyRecorder)(nil)

func mustRuleSet(t *testing.T, deny, ask, allow []string) permissions.RuleSet {
	t.Helper()
	rs, err := permissions.ParseRuleSet(deny, ask, allow)
	if err != nil {
		t.Fatalf("ParseRuleSet: %v", err)
	}
	return rs
}

func newExecutor(t *testing.T, def string, tr *ToolRunner) (*engine.Executor, *engine.MemoryCheckpointer) {
	t.Helper()
	g, err := engine.Load([]byte(def), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	cp := engine.NewMemoryCheckpointer()
	return &engine.Executor{Graph: g, Runner: tr, Checkpointer: cp}, cp
}

const uppercaseGraph = `
version: v1
name: guarded_uppercase
entry: work
state:
  text:   string
  result: string
nodes:
  work: { kind: tool, tool: uppercase, args: { text: text } }
`

func seedText(t *testing.T, cp engine.Checkpointer, threadID, value string) {
	t.Helper()
	if _, err := cp.Save(context.Background(), &engine.Checkpoint{
		ThreadID: threadID,
		Status:   engine.StatusRunning,
		State: func() *engine.State {
			s := engine.NewState([]engine.Channel{{Name: "text", Type: engine.TypeString}, {Name: "result", Type: engine.TypeString}})
			if err := s.Merge([]engine.Channel{{Name: "text", Type: engine.TypeString}}, map[string]engine.Writes{"seed": {"text": value}}); err != nil {
				t.Fatalf("seeding state: %v", err)
			}
			return s
		}(),
		Next: []string{"work"},
	}); err != nil {
		t.Fatalf("seeding checkpoint: %v", err)
	}
}

func TestNewToolRunnerRejectsMissingRegistry(t *testing.T) {
	if _, err := NewToolRunner(nil, permissions.RuleSet{}, &spyRecorder{}); err == nil {
		t.Fatal("want an error with a nil Registry")
	}
}

func TestNewToolRunnerRejectsMissingRecorder(t *testing.T) {
	if _, err := NewToolRunner(NewRegistry(), permissions.RuleSet{}, nil); err == nil {
		t.Fatal("want an error with a nil Recorder, since every call must be traced")
	}
}

// The dispatch order for an Allow verdict: the tool actually runs, and the
// span records Allow.
func TestDispatchAllowRunsToolAndRecordsSpan(t *testing.T) {
	reg := NewRegistry()
	mustRegister(t, reg, Uppercase)
	rec := &spyRecorder{}
	tr, err := NewToolRunner(reg, mustRuleSet(t, nil, nil, []string{"uppercase"}), rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}

	e, cp := newExecutor(t, uppercaseGraph, tr)
	seedText(t, cp, "t1", "hello")

	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}
	if v, _ := final.State.Get("result"); v != "HELLO" {
		t.Errorf("result = %v, want HELLO", v)
	}

	spans := rec.all()
	if len(spans) != 1 {
		t.Fatalf("recorded %d spans, want 1", len(spans))
	}
	if spans[0].Verdict != permissions.VerdictAllow {
		t.Errorf("verdict = %v, want allow", spans[0].Verdict)
	}
	if spans[0].Tool != "uppercase" || spans[0].Surface != "hello" {
		t.Errorf("span tool/surface = %q/%q, want uppercase/hello", spans[0].Tool, spans[0].Surface)
	}
	if spans[0].SessionID != "t1" {
		t.Errorf("SessionID = %q, want the thread id t1", spans[0].SessionID)
	}
}

// The dispatch order for a Deny verdict: the tool never runs, the span
// records Deny, and the failure routes through the node's error route
// rather than crashing the run.
func TestDispatchDenyNeverRunsToolAndRoutesToErrorRoute(t *testing.T) {
	const def = `
version: v1
name: guarded_uppercase
entry: work
state:
  text:    string
  result:  string
  blocked: string
nodes:
  work:    { kind: tool, tool: uppercase, args: { text: text } }
  fallback: { kind: tool, tool: noop }
edges:
  work:
    error: fallback
`
	reg := NewRegistry()
	mustRegister(t, reg, Uppercase)
	mustRegister(t, reg, noopTool)
	rec := &spyRecorder{}
	tr, err := NewToolRunner(reg, mustRuleSet(t, []string{"uppercase"}, nil, []string{"noop"}), rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}

	g, err := engine.Load([]byte(def), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	cp := engine.NewMemoryCheckpointer()
	e := &engine.Executor{Graph: g, Runner: tr, Checkpointer: cp}
	seedText(t, cp, "t1", "hello")

	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded (via the error route)", final.Status)
	}
	if v, _ := final.State.Get("result"); v != "" {
		t.Errorf("result = %v, want unset: a denied call must not run the tool", v)
	}

	spans := rec.all()
	if len(spans) != 2 {
		t.Fatalf("recorded %d spans, want 2 (the denied uppercase call and the fallback's own allow)", len(spans))
	}
	if spans[0].Verdict != permissions.VerdictDeny {
		t.Errorf("verdict = %v, want deny", spans[0].Verdict)
	}
	if spans[0].Rule == nil || spans[0].Rule.Tool != "uppercase" {
		t.Errorf("Rule = %v, want the deny rule that matched", spans[0].Rule)
	}
}

// The Ask bridge, driven through a real Executor: Run parks the same way it
// would on a human node, nothing runs and nothing is traced yet, Approve
// stores the decision, and the retried step both runs the tool and records
// exactly one span, with a real AskOutcome, only now.
func TestDispatchAskParksThenApproveRunsToolAndRecordsAskSpan(t *testing.T) {
	reg := NewRegistry()
	mustRegister(t, reg, Uppercase)
	rec := &spyRecorder{}
	// An empty RuleSet defaults every call to Ask.
	tr, err := NewToolRunner(reg, permissions.RuleSet{}, rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}

	e, cp := newExecutor(t, uppercaseGraph, tr)
	seedText(t, cp, "t1", "hello")

	parked, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != engine.StatusAwaitingApproval {
		t.Fatalf("status = %v, want awaiting_approval", parked.Status)
	}
	if parked.Node != "work" {
		t.Errorf("parked on %q, want work", parked.Node)
	}
	if len(rec.all()) != 0 {
		t.Error("a span was recorded before the ask resolved")
	}

	if _, err := e.Approve(context.Background(), "t1", parked.Seq, RouteApprove, nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}

	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("run after approval: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}
	if v, _ := final.State.Get("result"); v != "HELLO" {
		t.Errorf("result = %v, want HELLO: approval should let the tool actually run", v)
	}

	spans := rec.all()
	if len(spans) != 1 {
		t.Fatalf("recorded %d spans, want exactly 1, recorded only at resume", len(spans))
	}
	span := spans[0]
	if span.Verdict != permissions.VerdictAsk {
		t.Errorf("verdict = %v, want ask", span.Verdict)
	}
	if span.Ask == nil {
		t.Fatal("Ask outcome is nil")
	}
	if !span.Ask.Approved {
		t.Error("Ask.Approved = false, want true")
	}
	if span.Ask.Latency < 0 {
		t.Errorf("Ask.Latency = %v, want non-negative", span.Ask.Latency)
	}
}

// The other half of the bridge: a person can say no. The tool must not
// run, and the ask span records that it was denied.
func TestDispatchAskParksThenDenyNeverRunsToolAndRecordsDenial(t *testing.T) {
	const def = `
version: v1
name: guarded_uppercase
entry: work
state:
  text:   string
  result: string
nodes:
  work:     { kind: tool, tool: uppercase, args: { text: text } }
  fallback: { kind: tool, tool: noop }
edges:
  work:
    error: fallback
`
	reg := NewRegistry()
	mustRegister(t, reg, Uppercase)
	mustRegister(t, reg, noopTool)
	rec := &spyRecorder{}
	// uppercase matches no rule and defaults to ask; noop is explicitly
	// allowed so the fallback route itself does not also park.
	tr, err := NewToolRunner(reg, mustRuleSet(t, nil, nil, []string{"noop"}), rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}

	g, err := engine.Load([]byte(def), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	cp := engine.NewMemoryCheckpointer()
	e := &engine.Executor{Graph: g, Runner: tr, Checkpointer: cp}
	seedText(t, cp, "t1", "hello")

	parked, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if _, err := e.Approve(context.Background(), "t1", parked.Seq, RouteDeny, nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}

	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("run after denial: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded (via the error route)", final.Status)
	}
	if v, _ := final.State.Get("result"); v != "" {
		t.Errorf("result = %v, want unset: a denied ask must not run the tool", v)
	}

	spans := rec.all()
	if len(spans) != 2 {
		t.Fatalf("recorded %d spans, want 2 (the denied uppercase ask and the fallback's own allow)", len(spans))
	}
	if spans[0].Verdict != permissions.VerdictAsk {
		t.Errorf("verdict = %v, want ask", spans[0].Verdict)
	}
	if spans[0].Ask == nil || spans[0].Ask.Approved {
		t.Errorf("Ask = %+v, want a recorded denial", spans[0].Ask)
	}
}

// A route Approve was never told to produce (a typo, or a caller using the
// wrong constant) is refused by Approve itself, at the moment it is chosen,
// rather than silently treated as approval or denial. The runner declares
// its two choices through engine.Asker, so Approve knows them, and Resume
// never sees anything else.
func TestDispatchResumeRejectsAnUnrecognizedRoute(t *testing.T) {
	reg := NewRegistry()
	mustRegister(t, reg, Uppercase)
	rec := &spyRecorder{}
	tr, err := NewToolRunner(reg, permissions.RuleSet{}, rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}

	e, cp := newExecutor(t, uppercaseGraph, tr)
	seedText(t, cp, "t1", "hello")

	parked, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if _, err := e.Approve(context.Background(), "t1", parked.Seq, "maybe", nil); err == nil {
		t.Fatal("want Approve to refuse an unrecognized route")
	}
}

// The unit tests above use an in-memory spy so a test can inspect a span's
// fields without reaching into observability's package-private schema.
// This one drives the real SQLiteRecorder end to end, since internal/tools
// is that package's first real caller and a spy proves nothing about the
// two actually fitting together. It reads the row back with a second,
// ordinary database/sql connection to the same file, rather than through
// SQLiteRecorder's own (unexported) handle.
func TestDispatchAskParksThenApproveRecordsThroughRealSQLiteRecorder(t *testing.T) {
	path := filepath.Join(t.TempDir(), "spans.db")
	rec, err := observability.OpenSQLiteRecorder(path)
	if err != nil {
		t.Fatalf("OpenSQLiteRecorder: %v", err)
	}
	t.Cleanup(func() { rec.Close() })

	reg := NewRegistry()
	mustRegister(t, reg, Uppercase)
	tr, err := NewToolRunner(reg, permissions.RuleSet{}, rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}

	e, cp := newExecutor(t, uppercaseGraph, tr)
	seedText(t, cp, "t1", "hello")

	parked, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if _, err := e.Approve(context.Background(), "t1", parked.Seq, RouteApprove, nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("run after approval: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}
	if v, _ := final.State.Get("result"); v != "HELLO" {
		t.Errorf("result = %v, want HELLO", v)
	}

	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("opening the span file directly: %v", err)
	}
	defer raw.Close()

	var count int
	if err := raw.QueryRow(`SELECT COUNT(*) FROM tool_spans WHERE session_id = 't1'`).Scan(&count); err != nil {
		t.Fatalf("counting spans: %v", err)
	}
	if count != 1 {
		t.Fatalf("stored %d spans for t1, want 1", count)
	}

	var verdict int
	var askApproved sql.NullInt64
	if err := raw.QueryRow(`SELECT verdict, ask_approved FROM tool_spans WHERE session_id = 't1'`).
		Scan(&verdict, &askApproved); err != nil {
		t.Fatalf("reading the stored span: %v", err)
	}
	if permissions.Verdict(verdict) != permissions.VerdictAsk {
		t.Errorf("stored verdict = %v, want ask", permissions.Verdict(verdict))
	}
	if !askApproved.Valid || askApproved.Int64 != 1 {
		t.Errorf("stored ask_approved = %+v, want 1 (true)", askApproved)
	}
}

// uppercaseWithFallbackGraph gives the guarded call somewhere to go when
// it is denied, since a *DeniedError with no error route fails the run
// instead of being routed around.
const uppercaseWithFallbackGraph = `
version: v1
name: guarded_uppercase
entry: work
state:
  text:   string
  result: string
nodes:
  work:     { kind: tool, tool: uppercase, args: { text: text } }
  fallback: { kind: tool, tool: noop }
edges:
  work:
    error: fallback
`

// freshRunner builds a ToolRunner and a Registry from nothing, so a test
// resuming an ask through one of these is resuming through a dispatcher
// that has never seen the call.
func freshRunner(t *testing.T, rules permissions.RuleSet, rec observability.Recorder) *ToolRunner {
	t.Helper()
	reg := NewRegistry()
	mustRegister(t, reg, Uppercase)
	mustRegister(t, reg, noopTool)
	tr, err := NewToolRunner(reg, rules, rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}
	return tr
}

// executorOver is newExecutor for a store the test owns, which the restart
// cases need: only a checkpointer outliving both executors makes the
// second half a resume rather than a fresh run.
func executorOver(t *testing.T, def string, tr *ToolRunner, cp engine.Checkpointer) *engine.Executor {
	t.Helper()
	g, err := engine.Load([]byte(def), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return &engine.Executor{Graph: g, Runner: tr, Checkpointer: cp}
}

// durableWait reads back what the two checkpoints say the person took,
// which is the number resume is supposed to have reported. Both come out
// of the store rather than off the values Run and Approve returned, so the
// comparison is between two timestamps that were actually written down.
func durableWait(t *testing.T, cp engine.Checkpointer, threadID string, parkedSeq, answeredSeq int) time.Duration {
	t.Helper()
	parked, err := cp.Get(context.Background(), threadID, parkedSeq)
	if err != nil {
		t.Fatalf("reading the parked checkpoint: %v", err)
	}
	answered, err := cp.Get(context.Background(), threadID, answeredSeq)
	if err != nil {
		t.Fatalf("reading the answered checkpoint: %v", err)
	}
	return answered.CreatedAt.Sub(parked.CreatedAt)
}

// The restart case, and the reason the park payload exists. Every other
// test here drives both halves of an ask through one ToolRunner, which is
// why none of them caught this: the rule and the time of the ask used to
// live in a map on that instance, so a person answering after the process
// had gone resumed into a dispatcher that had never heard of the call, and
// the whole node failed. The decision itself was always durable, which is
// what made the failure look like a bug in the graph rather than in here.
//
// Nothing is shared across the restart but the file the checkpoints are
// in. The store is closed, reopened, and handed to a new Executor over a
// new ToolRunner over a new Registry.
func TestDispatchAskResumesThroughAFreshToolRunnerAndApproves(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "checkpoints.db")
	rec := &spyRecorder{}
	rules := mustRuleSet(t, nil, []string{"uppercase(hel*)"}, nil)

	first, err := engine.OpenSQLite(path)
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	seedText(t, first, "t1", "hello")

	parked, err := executorOver(t, uppercaseGraph, freshRunner(t, rules, rec), first).Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != engine.StatusAwaitingApproval {
		t.Fatalf("status = %v, want awaiting_approval", parked.Status)
	}
	if len(rec.all()) != 0 {
		t.Error("a span was recorded before the ask resolved")
	}
	if err := first.Close(); err != nil {
		t.Fatalf("closing the store: %v", err)
	}

	// Long enough that the reported wait cannot be mistaken for zero.
	time.Sleep(2 * time.Millisecond)

	second, err := engine.OpenSQLite(path)
	if err != nil {
		t.Fatalf("reopening the store: %v", err)
	}
	t.Cleanup(func() { second.Close() })

	e := executorOver(t, uppercaseGraph, freshRunner(t, rules, rec), second)
	answered, err := e.Approve(ctx, "t1", parked.Seq, RouteApprove, nil)
	if err != nil {
		t.Fatalf("Approve: %v", err)
	}
	final, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("run after approval in a fresh process: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}
	if v, _ := final.State.Get("result"); v != "HELLO" {
		t.Errorf("result = %v, want HELLO: an approved call has to actually run", v)
	}

	spans := rec.all()
	if len(spans) != 1 {
		t.Fatalf("recorded %d spans, want exactly 1, recorded only at resume", len(spans))
	}
	span := spans[0]
	if span.Verdict != permissions.VerdictAsk {
		t.Errorf("verdict = %v, want ask", span.Verdict)
	}
	if span.Ask == nil || !span.Ask.Approved {
		t.Fatalf("Ask = %+v, want a recorded approval", span.Ask)
	}
	if span.Rule == nil || span.Rule.String() != "uppercase(hel*)" {
		t.Errorf("Rule = %v, want the ask rule the first process matched", span.Rule)
	}
	want := durableWait(t, second, "t1", parked.Seq, answered.Seq)
	if span.Ask.Latency != want {
		t.Errorf("Ask.Latency = %v, want the wait the checkpoints record, %v", span.Ask.Latency, want)
	}
	if span.Ask.Latency < 2*time.Millisecond {
		t.Errorf("Ask.Latency = %v, want at least the 2ms the ask sat unanswered", span.Ask.Latency)
	}
}

// A parked ask carries its surface on the checkpoint, where a person can
// read what the call would do without decoding the payload, and the span
// the resume records names that same string: what was shown and what was
// approved are one field, written once at the park. The restart shape, so
// the surface read back at resume can only have come from the store.
func TestAskParksWithItsSurfaceAndTheResumeSpanRecordsIt(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "checkpoints.db")
	rec := &spyRecorder{}
	rules := mustRuleSet(t, nil, []string{"uppercase(hel*)"}, nil)

	first, err := engine.OpenSQLite(path)
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	seedText(t, first, "t1", "hello")

	parked, err := executorOver(t, uppercaseGraph, freshRunner(t, rules, rec), first).Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != engine.StatusAwaitingApproval {
		t.Fatalf("status = %v, want awaiting_approval", parked.Status)
	}
	if parked.ParkSurface != "hello" {
		t.Fatalf("ParkSurface = %q, want the surface the ask was raised for, hello", parked.ParkSurface)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("closing the store: %v", err)
	}

	second, err := engine.OpenSQLite(path)
	if err != nil {
		t.Fatalf("reopening the store: %v", err)
	}
	t.Cleanup(func() { second.Close() })

	stored, err := second.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if stored.ParkSurface != "hello" {
		t.Fatalf("stored ParkSurface = %q, want hello to survive the restart", stored.ParkSurface)
	}

	e := executorOver(t, uppercaseGraph, freshRunner(t, rules, rec), second)
	if _, err := e.Approve(ctx, "t1", parked.Seq, RouteApprove, nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if _, err := e.Run(ctx, "t1"); err != nil {
		t.Fatalf("run after approval in a fresh process: %v", err)
	}

	spans := rec.all()
	if len(spans) != 1 {
		t.Fatalf("recorded %d spans, want exactly 1", len(spans))
	}
	if spans[0].Surface != stored.ParkSurface {
		t.Errorf("span surface = %q, want the surface the park carried, %q", spans[0].Surface, stored.ParkSurface)
	}
}

// The deny half of the restart, which fails differently: the tool must not
// run, the span still has to be recorded with the rule that raised the
// ask, and the *DeniedError has to route around rather than crash the run.
func TestDispatchAskResumesThroughAFreshToolRunnerAndDenies(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "checkpoints.db")
	rec := &spyRecorder{}
	rules := mustRuleSet(t, nil, []string{"uppercase(hel*)"}, []string{"noop"})

	first, err := engine.OpenSQLite(path)
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	seedText(t, first, "t1", "hello")

	parked, err := executorOver(t, uppercaseWithFallbackGraph, freshRunner(t, rules, rec), first).Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != engine.StatusAwaitingApproval {
		t.Fatalf("status = %v, want awaiting_approval", parked.Status)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("closing the store: %v", err)
	}

	time.Sleep(2 * time.Millisecond)

	second, err := engine.OpenSQLite(path)
	if err != nil {
		t.Fatalf("reopening the store: %v", err)
	}
	t.Cleanup(func() { second.Close() })

	e := executorOver(t, uppercaseWithFallbackGraph, freshRunner(t, rules, rec), second)
	answered, err := e.Approve(ctx, "t1", parked.Seq, RouteDeny, nil)
	if err != nil {
		t.Fatalf("Approve: %v", err)
	}
	final, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("run after denial in a fresh process: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded (via the error route)", final.Status)
	}
	if v, _ := final.State.Get("result"); v != "" {
		t.Errorf("result = %v, want unset: a denied ask must not run the tool", v)
	}

	spans := rec.all()
	if len(spans) != 2 {
		t.Fatalf("recorded %d spans, want 2 (the denied uppercase ask and the fallback's own allow)", len(spans))
	}
	span := spans[0]
	if span.Verdict != permissions.VerdictAsk {
		t.Errorf("verdict = %v, want ask", span.Verdict)
	}
	if span.Ask == nil || span.Ask.Approved {
		t.Fatalf("Ask = %+v, want a recorded denial", span.Ask)
	}
	if span.Rule == nil || span.Rule.String() != "uppercase(hel*)" {
		t.Errorf("Rule = %v, want the ask rule the first process matched", span.Rule)
	}
	want := durableWait(t, second, "t1", parked.Seq, answered.Seq)
	if span.Ask.Latency != want {
		t.Errorf("Ask.Latency = %v, want the wait the checkpoints record, %v", span.Ask.Latency, want)
	}
}

// A call that matched no configured rule at all took the engine's default
// Ask, and observability.Span.Rule says a nil rule means exactly that. So
// the payload has to bring nil back as nil across the restart rather than
// as a zero-valued rule, which would claim configuration that never
// existed and mislead the advisor that reads these spans.
func TestDispatchAskWithNoMatchingRuleResumesToANilRule(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "checkpoints.db")
	rec := &spyRecorder{}

	first, err := engine.OpenSQLite(path)
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	seedText(t, first, "t1", "hello")

	// An empty RuleSet matches nothing, so the default Ask applies with no
	// rule to name.
	parked, err := executorOver(t, uppercaseGraph, freshRunner(t, permissions.RuleSet{}, rec), first).Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if parked.Status != engine.StatusAwaitingApproval {
		t.Fatalf("status = %v, want awaiting_approval", parked.Status)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("closing the store: %v", err)
	}

	second, err := engine.OpenSQLite(path)
	if err != nil {
		t.Fatalf("reopening the store: %v", err)
	}
	t.Cleanup(func() { second.Close() })

	e := executorOver(t, uppercaseGraph, freshRunner(t, permissions.RuleSet{}, rec), second)
	if _, err := e.Approve(ctx, "t1", parked.Seq, RouteApprove, nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if _, err := e.Run(ctx, "t1"); err != nil {
		t.Fatalf("run after approval in a fresh process: %v", err)
	}

	spans := rec.all()
	if len(spans) != 1 {
		t.Fatalf("recorded %d spans, want 1", len(spans))
	}
	if spans[0].Rule != nil {
		t.Errorf("Rule = %v, want nil: no configured rule matched, and nil is how that is reported", spans[0].Rule)
	}
}

// An answer arriving with no payload means the engine dropped something
// between park and resume, which is a bug in the plumbing rather than
// anything a person did. Running the tool anyway would record a span
// claiming a rule nobody matched, so the call fails instead.
func TestDispatchResumeWithoutAPayloadFailsLoudly(t *testing.T) {
	ctx := context.Background()
	cp := engine.NewMemoryCheckpointer()
	rec := &spyRecorder{}

	seedText(t, cp, "t1", "hello")
	e := executorOver(t, uppercaseGraph, freshRunner(t, permissions.RuleSet{}, rec), cp)
	if _, err := e.Run(ctx, "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}

	// Approve carries the payload off the parked checkpoint, so clearing
	// it there is how a dropped payload looks from the dispatcher's side.
	parked, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	parked.ParkPayload = nil
	cleared, err := cp.Save(ctx, parked)
	if err != nil {
		t.Fatalf("Save: %v", err)
	}
	if _, err := e.Approve(ctx, "t1", cleared.Seq, RouteApprove, nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}

	if _, err := e.Run(ctx, "t1"); err == nil {
		t.Fatal("want an error resuming with no park payload, since the rule that raised the ask is unrecoverable")
	}
	if len(rec.all()) != 0 {
		t.Errorf("recorded %d spans, want none: a resume that lost its payload must not invent one", len(rec.all()))
	}
}

// noopTool is a stand-in for whatever error-route recovery step a real
// graph would use. It exists so tests can drive a node past a denied or
// asked-and-denied tool call without the fallback route itself needing a
// real capability.
var noopTool = Tool{
	Name:    "noop",
	Surface: func(map[string]any) string { return "" },
	Handler: func(context.Context, map[string]any) (engine.Writes, error) { return nil, nil },
}

func mustRegister(t *testing.T, r *Registry, tool Tool) {
	t.Helper()
	if err := r.Register(tool); err != nil {
		t.Fatalf("Register(%s): %v", tool.Name, err)
	}
}
