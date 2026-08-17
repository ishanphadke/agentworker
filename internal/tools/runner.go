package tools

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
)

// RouteApprove and RouteDeny are the two routes Approve accepts for a
// parked tool node. engine.Answer.Route is opaque to internal/engine (see
// its doc comment); these are internal/tools' own convention for it, the
// same way a human node's routes are the graph author's convention for
// theirs.
const (
	RouteApprove = "approve"
	RouteDeny    = "deny"
)

// DeniedError reports that a tool call did not run because permissions
// denied it, or because a person denied it after being asked. It
// implements error so the call fails the way any other node failure does:
// the executor routes it through the node's error route per
// internal/engine/README.md's dispatch order, rather than the run crashing
// outright. A denied call is a failure the graph can route around.
type DeniedError struct {
	Tool    string
	Surface string
	Rule    *permissions.Rule
	Reason  string
}

func (e *DeniedError) Error() string {
	return fmt.Sprintf("tool %q denied: %s", e.Tool, e.Reason)
}

// ToolRunner is the engine.Runner backend for KindTool nodes. It is the one
// chokepoint every native tool call passes through: build a Surface, ask
// internal/permissions, execute only if allowed, and trace the verdict
// through internal/observability whatever it was. See README.md for why
// that order is fixed.
//
// A RuleSet is supplied at construction rather than looked up per call.
// Wiring a real, agent-scoped rule set (durable configuration layered with
// session grants) is out of scope here; see internal/permissions/README.md
// for who owns that.
type ToolRunner struct {
	Tools    *Registry
	Rules    permissions.RuleSet
	Recorder observability.Recorder

	mu      sync.Mutex
	pending map[pendingKey]*pendingAsk
}

var _ engine.Runner = (*ToolRunner)(nil)

// pendingKey identifies one in-flight ask by the thread and node it
// belongs to. Keying on both, rather than just the node, is what lets one
// ToolRunner instance serve more than one thread at a time without a
// resume on one thread ever reading another's pending ask.
type pendingKey struct {
	threadID string
	node     string
}

// pendingAsk is what Run remembers between discovering an Ask verdict and
// the call that resumes it, so the eventual span can report the rule that
// caused the ask and how long the person took to answer.
type pendingAsk struct {
	rule  *permissions.Rule
	asked time.Time
}

// NewToolRunner returns a ToolRunner dispatching through tools, evaluating
// every call against rules, and recording every verdict through rec.
// Recorder is required: a dispatcher that could silently skip recording
// would defeat the reason internal/observability exists (see its README).
func NewToolRunner(tools *Registry, rules permissions.RuleSet, rec observability.Recorder) (*ToolRunner, error) {
	if tools == nil {
		return nil, errors.New("tools: NewToolRunner needs a Registry")
	}
	if rec == nil {
		return nil, errors.New("tools: NewToolRunner needs a Recorder; every dispatched call must be traced, whatever its verdict")
	}
	return &ToolRunner{
		Tools:    tools,
		Rules:    rules,
		Recorder: rec,
		pending:  map[pendingKey]*pendingAsk{},
	}, nil
}

// Run implements engine.Runner for KindTool nodes.
//
// The dispatch order is fixed: permission check, then execute if allowed,
// then trace the span, then return. For an Ask verdict there is a wrinkle
// documented on internal/observability.Span and on engine.Answer: the span
// cannot be recorded when the ask is raised, because there is no answer
// yet, and recording one with a fabricated AskOutcome would make up data
// the advisor would treat as real. So on Ask, Run remembers the call and
// returns Result{Park: true}, the engine's bridge (see engine.Result.Park
// and engine.Answer) into the same parked/Approve-resumable state a human
// node produces. The span for that call is recorded later, from the second
// call to Run that carries the resolved engine.Answer, which is the first
// point a real AskOutcome exists.
func (tr *ToolRunner) Run(ctx context.Context, n *engine.Node, s *engine.State) (engine.Result, error) {
	if n.Kind != engine.KindTool || n.Tool == nil {
		return engine.Result{}, fmt.Errorf("tools: node %q is not a tool node", n.ID)
	}
	tool, ok := tr.Tools.Get(n.Tool.Tool)
	if !ok {
		return engine.Result{}, fmt.Errorf("tools: no tool registered as %q (node %q)", n.Tool.Tool, n.ID)
	}

	args := resolveArgs(n.Tool.Args, s)
	surface := tool.Surface(args)
	call := permissions.ToolCall{Tool: tool.Name, Surface: surface}

	threadID, _ := engine.ThreadID(ctx)
	key := pendingKey{threadID: threadID, node: n.ID}

	if answer, ok := engine.AnswerFromContext(ctx); ok {
		return tr.resume(ctx, tool, args, call, threadID, key, answer)
	}

	decision := permissions.Evaluate(tr.Rules, call)
	switch decision.Verdict {
	case permissions.VerdictAllow:
		writes, err := tool.Handler(ctx, args)
		if recErr := tr.record(ctx, observability.Span{
			SessionID: threadID,
			Tool:      tool.Name,
			Surface:   surface,
			Verdict:   permissions.VerdictAllow,
			Rule:      decision.Rule,
		}); recErr != nil {
			return engine.Result{}, fmt.Errorf("tool %q: recording span: %w", tool.Name, recErr)
		}
		if err != nil {
			return engine.Result{}, fmt.Errorf("tool %q: %w", tool.Name, err)
		}
		return engine.Result{Writes: writes}, nil

	case permissions.VerdictDeny:
		if recErr := tr.record(ctx, observability.Span{
			SessionID: threadID,
			Tool:      tool.Name,
			Surface:   surface,
			Verdict:   permissions.VerdictDeny,
			Rule:      decision.Rule,
		}); recErr != nil {
			return engine.Result{}, fmt.Errorf("tool %q: recording span: %w", tool.Name, recErr)
		}
		return engine.Result{}, &DeniedError{Tool: tool.Name, Surface: surface, Rule: decision.Rule, Reason: decision.Reason}

	case permissions.VerdictAsk:
		tr.mu.Lock()
		tr.pending[key] = &pendingAsk{rule: decision.Rule, asked: nowFunc()}
		tr.mu.Unlock()
		return engine.Result{Park: true}, nil

	default:
		return engine.Result{}, fmt.Errorf("tools: %q: unknown verdict %v", tool.Name, decision.Verdict)
	}
}

// resume finishes a call that previously parked on an Ask verdict, now
// that answer carries a person's decision. It is the only place an
// Ask-verdict span is recorded, since it is the first point Latency and
// Approved both exist.
func (tr *ToolRunner) resume(ctx context.Context, tool Tool, args map[string]any, call permissions.ToolCall, threadID string, key pendingKey, answer engine.Answer) (engine.Result, error) {
	tr.mu.Lock()
	pa, ok := tr.pending[key]
	if ok {
		delete(tr.pending, key)
	}
	tr.mu.Unlock()
	if !ok {
		return engine.Result{}, fmt.Errorf("tools: node %q resumed with an answer but has no pending ask (thread %q)", key.node, threadID)
	}

	var approved bool
	switch answer.Route {
	case RouteApprove:
		approved = true
	case RouteDeny:
		approved = false
	default:
		return engine.Result{}, fmt.Errorf("tools: node %q resumed with route %q, want %q or %q", key.node, answer.Route, RouteApprove, RouteDeny)
	}

	span := observability.Span{
		SessionID: threadID,
		Tool:      tool.Name,
		Surface:   call.Surface,
		Verdict:   permissions.VerdictAsk,
		Rule:      pa.rule,
		Ask: &observability.AskOutcome{
			Approved: approved,
			Latency:  nowFunc().Sub(pa.asked),
		},
	}

	if !approved {
		if recErr := tr.record(ctx, span); recErr != nil {
			return engine.Result{}, fmt.Errorf("tool %q: recording span: %w", tool.Name, recErr)
		}
		return engine.Result{}, &DeniedError{Tool: tool.Name, Surface: call.Surface, Rule: pa.rule, Reason: "denied by the person asked"}
	}

	writes, err := tool.Handler(ctx, args)
	if recErr := tr.record(ctx, span); recErr != nil {
		return engine.Result{}, fmt.Errorf("tool %q: recording span: %w", tool.Name, recErr)
	}
	if err != nil {
		return engine.Result{}, fmt.Errorf("tool %q: %w", tool.Name, err)
	}
	return engine.Result{Writes: writes}, nil
}

func (tr *ToolRunner) record(ctx context.Context, span observability.Span) error {
	_, err := tr.Recorder.Record(ctx, span)
	return err
}

// resolveArgs turns a ToolNode's Args (parameter name to channel name) into
// the values a Handler and a Surface func see, by reading each named
// channel out of the state as it stood at the start of this super-step.
func resolveArgs(argMap map[string]string, s *engine.State) map[string]any {
	out := make(map[string]any, len(argMap))
	for param, channel := range argMap {
		v, _ := s.Get(channel)
		out[param] = v
	}
	return out
}

// nowFunc is the clock Run uses to time an ask, replaceable in tests.
var nowFunc = time.Now
