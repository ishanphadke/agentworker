package main

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/functions"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// wiringGraph is the smallest graph that crosses the seam: a function node
// whose write is the tool node's only input. Nothing downstream can pass by
// accident, since "DEPLOY THE RELEASE" only exists if the function ran, its
// write merged, and the tool read the merged state rather than the channel's
// zero value.
//
// shout leaves the surface the permission rule matches against in the
// function's hands too, so a break anywhere in that chain lands as an
// unmatched rule, which defaults to Ask and parks the run instead of
// finishing it.
const wiringGraph = `
version: v1
name: wiring-check
entry: compose

state:
  words:   { type: array }
  subject: string
  result:  string

nodes:
  compose:
    kind: function
    fn: join_words
    args:
      parts: words
    routes: [composed]

  shout:
    kind: tool
    tool: uppercase
    args:
      text: subject

edges:
  compose:
    composed: shout
`

// joinWords is the one builtin this test adds to the shipped library. Every
// function in functions.Builtins() is workflow-specific (compare_totals,
// majority_vote), so none of them produces a plain string for a tool to
// consume. NewRunner takes a map precisely so a caller can extend it.
func joinWords(args map[string]any) (engine.Writes, string, error) {
	parts, ok := args["parts"].([]any)
	if !ok {
		return nil, "", fmt.Errorf("argument parts: want a list, got %T", args["parts"])
	}
	words := make([]string, 0, len(parts))
	for _, p := range parts {
		s, ok := p.(string)
		if !ok {
			return nil, "", fmt.Errorf("argument parts: want strings, got %T", p)
		}
		words = append(words, s)
	}
	return engine.Writes{"subject": strings.Join(words, " ")}, "composed", nil
}

// spanLog wraps a real Recorder and keeps what it stored. SQLiteRecorder has
// no read side outside its own package, so this is how a test in another
// package asserts on spans without either giving up the real implementation
// or reaching into its schema with raw SQL. It captures the span Record
// returned, meaning the stored copy carrying the sequence number SQLite
// assigned, not the one dispatch handed in.
type spanLog struct {
	inner observability.Recorder

	mu    sync.Mutex
	spans []observability.Span
}

var _ observability.Recorder = (*spanLog)(nil)

func (l *spanLog) Record(ctx context.Context, span observability.Span) (observability.Span, error) {
	stored, err := l.inner.Record(ctx, span)
	if err != nil {
		return observability.Span{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.spans = append(l.spans, stored)
	return stored, nil
}

func (l *spanLog) all() []observability.Span {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]observability.Span(nil), l.spans...)
}

// TestRegistryComposesFunctionAndToolBackends is the cross-package wiring
// proof. Every runner package tests its own backend against its own
// Executor; this is the only test that puts two real backends on one
// engine.Registry and runs a graph that needs both.
//
// It lives in package main because this is where the CLI's composition root
// will be built, so the wiring it covers is the wiring that ships rather
// than an arrangement invented for the test. Nothing here is a double: the
// function backend is functions.Runner over the shipped library, the tool
// backend is tools.ToolRunner over a shipped tool, permissions are a parsed
// RuleSet, and both stores are the SQLite implementations.
func TestRegistryComposesFunctionAndToolBackends(t *testing.T) {
	ctx := context.Background()
	const threadID = "wiring-check-1"

	g, err := engine.Load([]byte(wiringGraph), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if err := engine.Validate(g); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	toolReg := tools.NewRegistry()
	if err := toolReg.Register(tools.Uppercase); err != nil {
		t.Fatalf("registering the uppercase tool: %v", err)
	}

	// A scoped rule rather than a bare one, so the verdict depends on the
	// surface the tool built from the function's output. A bare "uppercase"
	// would allow the call even if the argument never arrived.
	rules, err := permissions.ParseRuleSet(nil, nil, []string{"uppercase(deploy*)"})
	if err != nil {
		t.Fatalf("ParseRuleSet: %v", err)
	}

	spans, err := observability.OpenSQLiteRecorder(filepath.Join(t.TempDir(), "spans.db"))
	if err != nil {
		t.Fatalf("OpenSQLiteRecorder: %v", err)
	}
	t.Cleanup(func() { spans.Close() })
	rec := &spanLog{inner: spans}

	toolRunner, err := tools.NewToolRunner(toolReg, rules, rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}

	builtins := functions.Builtins()
	builtins["join_words"] = joinWords

	registry := engine.NewRegistry().
		Register(engine.KindFunction, functions.NewRunner(builtins)).
		Register(engine.KindTool, toolRunner)

	checkpoints, err := engine.OpenSQLite(filepath.Join(t.TempDir(), "checkpoints.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	t.Cleanup(func() { checkpoints.Close() })

	executor := &engine.Executor{Graph: g, Runner: registry, Checkpointer: checkpoints}

	// The graph's input arrives as a starting checkpoint, the way the
	// executor's own start would have produced one, since a run has no other
	// door for external values.
	state := engine.NewState(g.Channels)
	if err := state.Merge(g.Channels, map[string]engine.Writes{
		"seed": {"words": []any{"deploy", "the", "release"}},
	}); err != nil {
		t.Fatalf("seeding state: %v", err)
	}
	if _, err := checkpoints.Save(ctx, &engine.Checkpoint{
		ThreadID: threadID,
		Status:   engine.StatusRunning,
		State:    state,
		Next:     []string{g.Entry},
		Attempts: map[string]int{},
	}); err != nil {
		t.Fatalf("saving the seed checkpoint: %v", err)
	}

	final, err := executor.Run(ctx, threadID)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded (stopped at node %q)", final.Status, final.Node)
	}

	if subject, _ := final.State.Get("subject"); subject != "deploy the release" {
		t.Errorf("subject = %#v, want %q: the function node's write did not land", subject, "deploy the release")
	}
	if result, _ := final.State.Get("result"); result != "DEPLOY THE RELEASE" {
		t.Errorf("result = %#v, want %q: the tool node's write did not land", result, "DEPLOY THE RELEASE")
	}

	recorded := rec.all()
	if len(recorded) != 1 {
		t.Fatalf("recorded %d spans, want exactly 1 (one tool call): %+v", len(recorded), recorded)
	}
	span := recorded[0]
	if span.SessionID != threadID {
		t.Errorf("span.SessionID = %q, want %q", span.SessionID, threadID)
	}
	if span.Tool != "uppercase" {
		t.Errorf("span.Tool = %q, want %q", span.Tool, "uppercase")
	}
	if span.Surface != "deploy the release" {
		t.Errorf("span.Surface = %q, want %q: the tool did not see the function's output", span.Surface, "deploy the release")
	}
	if span.Verdict != permissions.VerdictAllow {
		t.Errorf("span.Verdict = %v, want allow", span.Verdict)
	}
	if span.Rule == nil {
		t.Error("span.Rule is nil, want the rule that allowed the call")
	} else if span.Rule.String() != "uppercase(deploy*)" {
		t.Errorf("span.Rule = %q, want %q", span.Rule, "uppercase(deploy*)")
	}
	if span.Ask != nil {
		t.Errorf("span.Ask = %+v, want nil on an allow verdict", span.Ask)
	}
}
