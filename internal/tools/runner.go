package tools

import (
	"context"
	"errors"
	"fmt"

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
//
// A ToolRunner holds no state about any call in flight. Everything a
// parked call needs on the way back rides on the checkpoint (see
// parkedAsk), so the instance that resumes an ask need not be the one that
// raised it, and a run parked overnight is answerable by tomorrow's
// process.
type ToolRunner struct {
	Tools    *Registry
	Rules    permissions.RuleSet
	Recorder observability.Recorder
}

var (
	_ engine.Runner  = (*ToolRunner)(nil)
	_ engine.Resumer = (*ToolRunner)(nil)
	_ engine.Asker   = (*ToolRunner)(nil)
)

// parkedAsk is what dispatch hands the engine to keep for it while a
// person decides, and reads back on resume. It travels as
// engine.Result.ParkPayload, which the engine stores verbatim and never
// looks inside, so this package owns what is in it even though
// engine.ParkFor and engine.AnswerPayload do the encoding.
//
// The rule is carried as its canonical string rather than as the struct,
// because permissions.Rule keeps its original text in an unexported field
// that marshalling would drop. That is the same form
// internal/observability's recorder stores, so nothing new is invented
// here. Empty means no configured rule matched and the engine's default
// Ask applied, which observability.Span.Rule reports as a nil rule and
// treats as meaningful.
type parkedAsk struct {
	Rule string `json:"rule,omitempty"`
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
	return &ToolRunner{Tools: tools, Rules: rules, Recorder: rec}, nil
}

// Run implements engine.Runner for KindTool nodes.
//
// The dispatch order is fixed: permission check, then execute if allowed,
// then trace the span, then return. For an Ask verdict there is a wrinkle
// documented on internal/observability.Span and on engine.Answer: the span
// cannot be recorded when the ask is raised, because there is no answer
// yet, and recording one with a fabricated AskOutcome would make up data
// the advisor would treat as real. So on Ask, Run returns a parked Result
// carrying a parkedAsk payload, the engine's bridge (see
// engine.Result.Park and engine.Answer) into the same Approve-resumable
// state a human node produces. The span for that call is recorded later,
// from Resume, which is the first point a real AskOutcome exists.
//
// The permission check happens once, here, and is never repeated on
// resume. Re-evaluating against a rule set that changed while the question
// sat unanswered would either record a rule on the span that is not the
// one the person was asked about, or quietly overrule their explicit
// answer.
func (tr *ToolRunner) Run(ctx context.Context, n *engine.Node, s *engine.State) (engine.Result, error) {
	tool, args, surface, err := tr.prepare(n, s)
	if err != nil {
		return engine.Result{}, err
	}
	threadID, _ := engine.ThreadID(ctx)

	decision := permissions.Evaluate(tr.Rules, permissions.ToolCall{Tool: tool.Name, Surface: surface})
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
		return engine.ParkFor(parkedAsk{Rule: ruleText(decision.Rule)})

	default:
		return engine.Result{}, fmt.Errorf("tools: %q: unknown verdict %v", tool.Name, decision.Verdict)
	}
}

// Resume implements engine.Resumer, finishing a call that previously parked
// on an Ask verdict now that a person has decided. It is the only place an
// Ask-verdict span is recorded, since it is the first point Latency and
// Approved both exist.
//
// The call itself is rebuilt from n and s the way Run built it, because the
// process resuming may not be the one that parked (see engine.Runner).
// Everything else comes off a: the rule out of the payload Run parked with,
// and the wait out of the engine's own checkpoint timestamps. Neither is
// re-derived here. Reading the clock now would time the resume rather than
// the person, and re-evaluating the rules would answer a different question
// from the one that was asked.
func (tr *ToolRunner) Resume(ctx context.Context, n *engine.Node, s *engine.State, a engine.Answer) (engine.Result, error) {
	tool, args, surface, err := tr.prepare(n, s)
	if err != nil {
		return engine.Result{}, err
	}
	threadID, _ := engine.ThreadID(ctx)

	parked, err := engine.AnswerPayload[parkedAsk](a)
	if err != nil {
		return engine.Result{}, err
	}
	rule, err := parkedRule(parked)
	if err != nil {
		return engine.Result{}, fmt.Errorf("tools: node %q: %w", n.ID, err)
	}

	// engine.Approve refuses every route but the two AskRoutes declares, so
	// the only question left is whether this is the approval.
	approved := a.Route == RouteApprove

	span := observability.Span{
		SessionID: threadID,
		Tool:      tool.Name,
		Surface:   surface,
		Verdict:   permissions.VerdictAsk,
		Rule:      rule,
		Ask: &observability.AskOutcome{
			Approved: approved,
			Latency:  a.Waited,
		},
	}

	if !approved {
		if recErr := tr.record(ctx, span); recErr != nil {
			return engine.Result{}, fmt.Errorf("tool %q: recording span: %w", tool.Name, recErr)
		}
		return engine.Result{}, &DeniedError{Tool: tool.Name, Surface: surface, Rule: rule, Reason: "denied by the person asked"}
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

// AskRoutes implements engine.Asker: a parked tool node offers approve or
// deny, whatever the tool and whatever rule matched. Declaring it is what
// lets engine.Approve refuse any other route at the moment the person
// chooses, so Resume never has to check again.
func (tr *ToolRunner) AskRoutes(n *engine.Node) []string {
	return []string{RouteApprove, RouteDeny}
}

func (tr *ToolRunner) record(ctx context.Context, span observability.Span) error {
	_, err := tr.Recorder.Record(ctx, span)
	return err
}

// ruleText renders the rule a decision named for the park payload. A nil
// rule means the default Ask applied, and it is carried as the empty
// string so it comes back nil rather than as a zero-valued rule that would
// claim configuration exists where none matched.
func ruleText(r *permissions.Rule) string {
	if r == nil {
		return ""
	}
	return r.String()
}

// parkedRule recovers the rule dispatch parked with.
//
// An empty rule is the default Ask having applied with nothing configured
// to name, and comes back nil for the reason ruleText carried it as empty.
// One that no longer parses is a bug in this package rather than a person's
// doing, so it fails the call loudly instead of proceeding with an unknown
// rule: a resume that has lost track of what it was asking about would
// record a span the permission advisor reads as fact.
func parkedRule(parked parkedAsk) (*permissions.Rule, error) {
	if parked.Rule == "" {
		return nil, nil
	}
	rule, err := permissions.ParseRule(parked.Rule)
	if err != nil {
		return nil, fmt.Errorf("the parked rule %q no longer parses: %w", parked.Rule, err)
	}
	return &rule, nil
}

// prepare rebuilds everything a dispatch needs from the node and the state
// alone. Run and Resume both start here, and neither may carry anything
// between them in memory, because the process that answers an ask may not
// be the one that raised it (see engine.Runner).
func (tr *ToolRunner) prepare(n *engine.Node, s *engine.State) (Tool, map[string]any, string, error) {
	if n.Kind != engine.KindTool || n.Tool == nil {
		return Tool{}, nil, "", fmt.Errorf("tools: node %q is not a tool node", n.ID)
	}
	tool, ok := tr.Tools.Get(n.Tool.Tool)
	if !ok {
		return Tool{}, nil, "", fmt.Errorf("tools: no tool registered as %q (node %q)", n.Tool.Tool, n.ID)
	}
	args := resolveArgs(n.Tool.Args, s)
	return tool, args, tool.Surface(args), nil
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
