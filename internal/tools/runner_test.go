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

func seedText(t *testing.T, cp *engine.MemoryCheckpointer, threadID, value string) {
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

	if _, err := e.Approve(context.Background(), "t1", RouteApprove, nil); err != nil {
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

	if _, err := e.Run(context.Background(), "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if _, err := e.Approve(context.Background(), "t1", RouteDeny, nil); err != nil {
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
// wrong constant) fails the resumed call loudly rather than silently
// treating it as approval or denial.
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

	if _, err := e.Run(context.Background(), "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if _, err := e.Approve(context.Background(), "t1", "maybe", nil); err != nil {
		t.Fatalf("Approve: %v", err)
	}

	if _, err := e.Run(context.Background(), "t1"); err == nil {
		t.Fatal("want an error resuming with an unrecognized route")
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

	if _, err := e.Run(context.Background(), "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if _, err := e.Approve(context.Background(), "t1", RouteApprove, nil); err != nil {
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
