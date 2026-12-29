package tools

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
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
// denied it, because a person denied it after being asked, or because the
// tool refused to build a surface for it (see Tool.SurfaceOrRefuse), in
// which case no rule was matched and Rule and Surface are both empty. It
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

// ArgumentError reports that a tool call did not run, or did not finish,
// because of the arguments it was given: one missing, one of the wrong
// shape, one naming something the tool will not accept. It is the tool's
// side of what a scoped deny says from the rules' side, that this tool
// may be used and these arguments may not, and callers tell the two apart
// only where they must: internal/agents reports both back to the model as
// that call's result, because in both cases the one thing that can act is
// the caller choosing different arguments. A caller that cannot choose,
// such as a tool node whose args are wired to channels, fails on it the
// way it fails on any other error, and the executor routes it through the
// node's error route.
//
// Only the tool knows which of its failures are about the call and which
// are about the world. That is the same division Tool.SurfaceOrRefuse
// makes, and it is deliberate that nothing here reads a Handler's error
// text to guess: a store that will not answer, a backend that is
// unreachable, a wiring mistake, are none of the caller's doing, and a
// loop invited to retry one would pay for it again on every attempt its
// budget allowed. That is the same argument TimeoutError makes for
// staying fatal. A Handler raises one of these through Invalidf, and
// anything it does not is fatal, which is the safe default for a tool
// whose author has not thought about the question.
//
// Tool is stamped by the dispatcher, so a Handler writes the message and
// not its own name.
//
// Reported is set by Reportedf, for a tool that declares a failure the
// caller can act on without saying the arguments caused it: an MCP
// server's result flagged isError is the case. Correctability is the same
// declaration either way and callers treat the two alike. Only the
// message differs, so it does not assert a cause the tool never named.
type ArgumentError struct {
	Tool     string
	Err      error
	Reported bool
}

func (e *ArgumentError) Error() string {
	switch {
	case e.Tool == "":
		return e.Err.Error()
	case e.Reported:
		return fmt.Sprintf("tool %q reported an error: %v", e.Tool, e.Err)
	}
	return fmt.Sprintf("tool %q cannot use these arguments: %v", e.Tool, e.Err)
}

func (e *ArgumentError) Unwrap() error { return e.Err }

// Invalidf is how a Handler says the call's arguments are the problem.
// See ArgumentError for what that buys and who decides it.
func Invalidf(format string, a ...any) error {
	return &ArgumentError{Err: fmt.Errorf(format, a...)}
}

// Invalid is Invalidf for a failure that already has an error of its own,
// such as a typed one a store returned. The chain is kept, so a caller
// that matches on that type still finds it.
func Invalid(err error) error {
	return &ArgumentError{Err: err}
}

// Reportedf is Invalidf for a tool that says a call failed in a way the
// caller can see and correct, without saying the arguments are why. See
// ArgumentError.Reported.
func Reportedf(format string, a ...any) error {
	return &ArgumentError{Err: fmt.Errorf(format, a...), Reported: true}
}

// DefaultToolTimeout bounds a call to a tool that declared no Tool.Timeout
// of its own. It is the counterpart to engine.DefaultApprovalExpiry: a
// package-level default a per-instance field overrides, so nothing is
// unbounded merely because nobody thought about it.
//
// Thirty seconds is generous for every tool in this build, all of which
// are a function call or a local read, and short enough that a hang is
// noticed rather than sat through. A tool that legitimately runs longer
// than this says so where it is registered, which is the point of the
// setting being per tool.
const DefaultToolTimeout = 30 * time.Second

// TimeoutError reports that a tool call ran past its timeout and was
// abandoned. Like DeniedError it implements error, so the call fails the
// way any other node failure does and the executor routes it through the
// node's error route rather than the run crashing or hanging.
//
// It is deliberately not a DeniedError. Permissions allowed this call:
// the verdict was Allow, the span records Allow, and the rule that
// allowed it is named there. Callers tell the two apart on purpose.
// internal/agents reports a DeniedError back to the model as that call's
// result and carries on, because a scoped deny is an invitation to pick
// different arguments; a timeout is not, and a loop that retried one
// would pay the timeout again for every attempt its token budget allowed.
//
// Abandoned is the exact word. Go cannot stop a goroutine that will not
// return, so the Handler may still be running after this error is
// returned. What is bounded is the run, not the goroutine: see execute.
type TimeoutError struct {
	Tool    string
	Surface string
	Timeout time.Duration
}

func (e *TimeoutError) Error() string {
	return fmt.Sprintf("tool %q ran past its %s timeout and was abandoned", e.Tool, e.Timeout)
}

// ToolRunner is the engine.Runner backend for KindTool nodes. It is the one
// chokepoint every native tool call passes through: build a Surface, ask
// internal/permissions, execute only if allowed and only under the tool's
// timeout, and trace the verdict through internal/observability whatever
// it was. See README.md for why that order is fixed.
//
// A RuleSet is supplied at construction rather than looked up per call.
// Wiring a real, agent-scoped rule set (durable configuration layered with
// session grants) is out of scope here; see internal/permissions/README.md
// for who owns that.
//
// A ToolRunner holds no state about any call in flight. Everything a
// parked call needs on the way back travels with its caller (see Ask), so
// the instance that resumes an ask need not be the one that raised it, and
// a run parked overnight is answerable by tomorrow's process.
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

// Call is one tool invocation with its arguments already resolved to
// values: what a tool node has once its channels are read, and what an
// agent loop has as soon as the model names a tool. Dispatch and Finish
// take one of these rather than a node, so the two have a single
// chokepoint to share; Run and Resume build theirs from the node and the
// state.
type Call struct {
	Tool string
	Args map[string]any
}

// Ask is Dispatch's third outcome: permissions want a person to decide
// before this call may run. It comes back as a value rather than being
// acted on here, because only the caller knows what has to be put away
// for the wait. A tool node parks the run through engine.Result.Park, an
// agent loop has to park its whole conversation as well, and neither of
// those is this package's to know about. The caller keeps the Ask across
// the wait, however it keeps anything, and hands it back to Finish with
// the person's answer.
//
// It is built to travel as bytes rather than in memory, since the process
// that finishes a call may not be the one that dispatched it (see
// engine.Runner). Run parks it verbatim as engine.Result.ParkPayload, which
// the engine stores and never looks inside, and an agent loop is expected
// to carry it inside its own payload the same way.
//
// Tool and Surface are the call as the person should see it: the name,
// and the one string the rule was matched against. Finish also checks the
// call it is handed against them, so an approval cannot be spent on a
// different call from the one that was asked about.
//
// Rule is carried as its canonical string rather than as the struct,
// because permissions.Rule keeps its original text in an unexported field
// that marshalling would drop. That is the same form
// internal/observability's recorder stores, so nothing new is invented
// here. Empty means no configured rule matched and the engine's default
// Ask applied, which observability.Span.Rule reports as a nil rule and
// treats as meaningful.
type Ask struct {
	Tool    string `json:"tool"`
	Surface string `json:"surface"`
	Rule    string `json:"rule,omitempty"`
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

// Dispatch is the chokepoint every native tool call passes through: it
// looks the tool up, builds its Surface, asks internal/permissions, runs
// the tool only if allowed, and traces the verdict through
// internal/observability. See README.md for why that order is fixed. Run
// is this with a node in front of it; an agent loop calls it directly.
//
// It has three outcomes, one per verdict:
//   - Allow: the tool ran under its Tool.Timeout, its writes come back,
//     and an Allow span is recorded carrying what followed as its
//     Outcome: ran, failed, or timed_out. A call that ran past that
//     timeout is abandoned and comes back as a *TimeoutError, with the
//     Allow span recorded all the same: see execute. A Handler that
//     refused the arguments comes back as an *ArgumentError, with a
//     failed Outcome on the same Allow span, since permissions allowed
//     the call and the tool is what turned it down.
//   - Deny: the tool did not run, a Deny span is recorded, and the error
//     is a *DeniedError the graph can route around.
//   - Ask: the tool did not run and nothing is recorded. The *Ask is
//     non-nil, and the caller parks on it and hands it to Finish once a
//     person has decided.
//
// A call the tool will not build a surface for (see Tool.SurfaceOrRefuse)
// reaches none of the three. Nothing is evaluated and nothing runs, a Deny
// span with no rule is recorded, and the error is a *DeniedError, so the
// graph routes around it the way it routes around a Deny.
//
// The Ask span cannot be recorded here, because there is no answer yet,
// and recording one with a fabricated AskOutcome would make up data the
// advisor would treat as real (see observability.Span and engine.Answer).
// It is recorded from Finish, which is the first point a real AskOutcome
// exists.
//
// The permission check happens once, here, and is never repeated in
// Finish. Re-evaluating against a rule set that changed while the
// question sat unanswered would either record a rule on the span that is
// not the one the person was asked about, or quietly overrule their
// explicit answer.
func (tr *ToolRunner) Dispatch(ctx context.Context, call Call) (engine.Writes, *Ask, error) {
	tool, surface, err := tr.resolve(call)
	var refused *surfaceRefusal
	if errors.As(err, &refused) {
		// The tool would not say which string to match, so no rule was
		// consulted and no verdict was reached. The span says exactly
		// that, a deny with no rule and no surface: the caller's
		// argument is the one string there is, and recording it as the
		// surface would claim a match was made against it. The reason
		// goes back on the error to whoever asked.
		threadID, _ := engine.ThreadID(ctx)
		if recErr := tr.record(ctx, observability.Span{
			SessionID: threadID,
			Tool:      tool.Name,
			Verdict:   permissions.VerdictDeny,
		}); recErr != nil {
			return nil, nil, fmt.Errorf("tool %q: recording span: %w", tool.Name, recErr)
		}
		return nil, nil, &DeniedError{Tool: tool.Name, Reason: refused.err.Error()}
	}
	if err != nil {
		return nil, nil, err
	}
	threadID, _ := engine.ThreadID(ctx)

	decision := permissions.Evaluate(tr.Rules, permissions.ToolCall{Tool: tool.Name, Surface: surface})
	switch decision.Verdict {
	case permissions.VerdictAllow:
		// The span is recorded whatever execute came back with, a call
		// abandoned on its timeout included. The verdict is what a span
		// records, the verdict here was Allow, and dropping the span for
		// a call that was killed would hide from the permission advisor
		// that this rule allows a tool that hangs. What execute came back
		// with goes on the span as its Outcome, never as a different
		// verdict: a Deny here would name the allowing rule as the one
		// that refused the call.
		span := observability.Span{
			SessionID: threadID,
			Tool:      tool.Name,
			Surface:   surface,
			Verdict:   permissions.VerdictAllow,
			Rule:      decision.Rule,
		}
		if err := checkRecordable(ctx, tool.Name, span); err != nil {
			return nil, nil, err
		}
		if err := noteCall(ctx, tool, surface); err != nil {
			return nil, nil, err
		}
		writes, ran, err := tr.executeTraced(ctx, tool, surface, call.Args)
		span.Outcome, span.Duration, span.Error = ran.Outcome, ran.Duration, ran.Error
		if recErr := tr.record(ctx, span); recErr != nil {
			return nil, nil, fmt.Errorf("tool %q: recording span: %w", tool.Name, recErr)
		}
		if err != nil {
			return nil, nil, err
		}
		return writes, nil, nil

	case permissions.VerdictDeny:
		if recErr := tr.record(ctx, observability.Span{
			SessionID: threadID,
			Tool:      tool.Name,
			Surface:   surface,
			Verdict:   permissions.VerdictDeny,
			Rule:      decision.Rule,
		}); recErr != nil {
			return nil, nil, fmt.Errorf("tool %q: recording span: %w", tool.Name, recErr)
		}
		return nil, nil, &DeniedError{Tool: tool.Name, Surface: surface, Rule: decision.Rule, Reason: decision.Reason}

	case permissions.VerdictAsk:
		return nil, &Ask{Tool: tool.Name, Surface: surface, Rule: ruleText(decision.Rule)}, nil

	default:
		return nil, nil, fmt.Errorf("tools: %q: unknown verdict %v", tool.Name, decision.Verdict)
	}
}

// Finish completes a call Dispatch returned an Ask for, now that a person
// has decided: it runs the tool if they approved and denies it otherwise,
// and either way records the call's one Ask span, since this is the first
// point Latency and Approved both exist. Resume is this with a node in
// front of it.
//
// The call is handed back in full rather than remembered, because the
// process finishing may not be the one that dispatched (see
// engine.Runner): a ToolRunner holds no per-call state. The rule comes
// out of ask, where Dispatch put it, and the wait out of outcome, which
// the engine measures from its own checkpoint timestamps. Neither is
// re-derived here. Reading the clock now would time the resume rather
// than the person, and re-evaluating the rules would answer a different
// question from the one that was asked.
//
// The call has to be the one ask was raised for: the same tool, rebuilding
// to the same Surface. A caller that hands back a different one has lost
// track of what it was asking about, which is a bug in the caller, and
// running it would let an approval for one call stand for another. So it
// fails loudly instead, running nothing and recording nothing. A surface
// the tool now refuses to build (see Tool.SurfaceOrRefuse) fails the same
// way, because the check cannot be made without one.
//
// The span and the denial then name the surface out of ask, the one the
// person was shown, rather than the one just rebuilt. The check above
// makes the two equal whenever this runs, so the choice is about what the
// record means: the audit trail says what was approved, and never has to
// be read as what the live definition happened to produce at resume.
func (tr *ToolRunner) Finish(ctx context.Context, call Call, ask Ask, outcome observability.AskOutcome) (engine.Writes, error) {
	tool, surface, err := tr.resolve(call)
	if err != nil {
		return nil, err
	}
	if tool.Name != ask.Tool || surface != ask.Surface {
		return nil, fmt.Errorf("tools: finishing %s(%s), but the ask was raised for %s(%s)", tool.Name, surface, ask.Tool, ask.Surface)
	}
	rule, err := parkedRule(ask)
	if err != nil {
		return nil, fmt.Errorf("tools: %q: %w", tool.Name, err)
	}
	threadID, _ := engine.ThreadID(ctx)

	span := observability.Span{
		SessionID: threadID,
		Tool:      tool.Name,
		Surface:   ask.Surface,
		Verdict:   permissions.VerdictAsk,
		Rule:      rule,
		Ask:       &outcome,
	}

	if !outcome.Approved {
		if recErr := tr.record(ctx, span); recErr != nil {
			return nil, fmt.Errorf("tool %q: recording span: %w", tool.Name, recErr)
		}
		return nil, &DeniedError{Tool: tool.Name, Surface: ask.Surface, Rule: rule, Reason: "denied by the person asked"}
	}

	// An approved call runs under the same timeout an allowed one does.
	// The wait for a person is not part of it: the deadline starts here,
	// when the tool starts, not when the question was raised.
	//
	// What followed goes on the ask span the way it goes on an allow's,
	// since the approved call ran and could fail like any other.
	if err := checkRecordable(ctx, tool.Name, span); err != nil {
		return nil, err
	}
	if err := noteCall(ctx, tool, ask.Surface); err != nil {
		return nil, err
	}
	writes, ran, err := tr.executeTraced(ctx, tool, ask.Surface, call.Args)
	span.Outcome, span.Duration, span.Error = ran.Outcome, ran.Duration, ran.Error
	if recErr := tr.record(ctx, span); recErr != nil {
		return nil, fmt.Errorf("tool %q: recording span: %w", tool.Name, recErr)
	}
	if err != nil {
		return nil, err
	}
	return writes, nil
}

// Run implements engine.Runner for KindTool nodes. It is Dispatch with a
// node in front: the call is built from the node and the state, and an
// Ask becomes a parked Result, the engine's bridge (see engine.Result.Park
// and engine.Answer) into the same Approve-resumable state a human node
// produces. Resume is where that park comes back.
func (tr *ToolRunner) Run(ctx context.Context, n *engine.Node, s *engine.State) (engine.Result, error) {
	call, err := prepare(n, s)
	if err != nil {
		return engine.Result{}, err
	}
	writes, ask, err := tr.Dispatch(ctx, call)
	if err != nil {
		return engine.Result{}, err
	}
	if ask != nil {
		// The surface rides beside the payload as the one thing the person
		// is shown: the string the rules were matched against, which is
		// exactly what they are being asked to judge.
		return engine.ParkFor(ask, ask.Surface)
	}
	return engine.Result{Writes: writes}, nil
}

// Resume implements engine.Resumer, finishing a call that previously parked
// on an Ask verdict now that a person has decided. It is Finish with a
// node in front: the call is rebuilt from n and s the way Run built it,
// because the process resuming may not be the one that parked (see
// engine.Runner), and everything else comes off a: the Ask Run parked
// with, and the wait out of the engine's own checkpoint timestamps.
func (tr *ToolRunner) Resume(ctx context.Context, n *engine.Node, s *engine.State, a engine.Answer) (engine.Result, error) {
	call, err := prepare(n, s)
	if err != nil {
		return engine.Result{}, err
	}
	ask, err := engine.AnswerPayload[Ask](a)
	if err != nil {
		return engine.Result{}, err
	}

	// engine.Approve refuses every route but the two AskRoutes declares, so
	// the only question left is whether this is the approval.
	approved := a.Route == RouteApprove

	writes, err := tr.Finish(ctx, call, ask, observability.AskOutcome{Approved: approved, Latency: a.Waited})
	if err != nil {
		return engine.Result{}, err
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

// errToolTimeout is the cause execute attaches to the deadline it puts on
// a call, so that when the context it handed the Handler is done, the two
// clocks that could have stopped it are still distinguishable: this
// timeout, or the caller cancelling the whole run.
var errToolTimeout = errors.New("the tool's timeout expired")

// execute runs one tool's Handler under a deadline and is the only place
// in this package that calls a Handler at all. Dispatch runs an allowed
// call through it and Finish runs an approved one, so there is one
// mechanism rather than one per verdict, and one per handler is what
// agentworker-023 rejected outright.
//
// The Handler is handed a context carrying the deadline, which is the
// half a cooperating Handler can act on: every database and network call
// in the standard library takes a context, so a Handler that passes its
// own down returns by itself when the deadline lands. internal/memory's
// tools are already written this way.
//
// The Handler also runs on its own goroutine, which is the half that does
// not need the Handler's cooperation. Go's file operations take no
// context, so os.Open on a stalled mount returns when the kernel says so
// and not before. Selecting on the deadline beside the call means the
// dispatching goroutine leaves on time either way, and the run continues
// through the node's error route.
//
// What that buys is bounded honestly. Nothing here stops the Handler. Go
// has no way to kill a goroutine that will not return, so an uncooperative
// one keeps running, holding whatever it holds, until it finishes or the
// process exits. The bound is on the run, not on the work: the call is
// abandoned, not cancelled. The result channel is buffered so that a
// Handler returning late can send and exit rather than blocking forever on
// a receive nobody is left to make, which is the one leak this package can
// actually prevent.
//
// A call that finishes in the same instant its deadline lands is reported
// either way, since select picks at random between two ready cases. The
// two readings are both true of it, so nothing here tries to prefer one:
// a tie-break would be a branch no test can reach, and the case it covers
// is a call that both completed and overran.
//
// A panic is caught and repanicked here so that a panicking Handler still
// unwinds through its caller the way it did when it ran on this goroutine.
// Left to panic on its own goroutine it would take the process down with
// nothing able to see it. One panicking after the call was abandoned has
// no caller left to unwind into and is dropped, which is the same trade:
// the process survives.
func (tr *ToolRunner) execute(ctx context.Context, tool Tool, surface string, args map[string]any) (engine.Writes, error) {
	timeout := tool.timeout()
	callCtx, cancel := context.WithTimeoutCause(ctx, timeout, errToolTimeout)
	defer cancel()

	type outcome struct {
		writes   engine.Writes
		err      error
		panicked any
	}
	done := make(chan outcome, 1)
	go func() {
		defer func() {
			if p := recover(); p != nil {
				done <- outcome{panicked: p}
			}
		}()
		writes, err := tool.Handler(callCtx, args)
		done <- outcome{writes: writes, err: err}
	}()

	var o outcome
	select {
	case o = <-done:
	case <-callCtx.Done():
		if errors.Is(context.Cause(callCtx), errToolTimeout) {
			return nil, &TimeoutError{Tool: tool.Name, Surface: surface, Timeout: timeout}
		}
		return nil, fmt.Errorf("tool %q: %w", tool.Name, context.Cause(callCtx))
	}
	if o.panicked != nil {
		panic(o.panicked)
	}
	if o.err != nil {
		var invalid *ArgumentError
		if errors.As(o.err, &invalid) {
			// Stamped rather than wrapped in the ordinary way, so the
			// error still reads as one type to errors.As after the
			// tool's name is on it. The chain is kept underneath, so a
			// caller matching the store's own type still finds it.
			return nil, &ArgumentError{Tool: tool.Name, Err: o.err, Reported: invalid.Reported}
		}
		return nil, fmt.Errorf("tool %q: %w", tool.Name, o.err)
	}
	return o.writes, nil
}

// executeTraced is execute, also reporting what followed in the shape a
// span records it: the outcome, how long the call ran, and the error text
// of a call that did not complete. The text goes on the span as it is and
// nothing reads it back to decide anything: a server wrote it, and the
// Recorder bounds it (see observability.Span.Error).
func (tr *ToolRunner) executeTraced(ctx context.Context, tool Tool, surface string, args map[string]any) (engine.Writes, observability.Span, error) {
	started := time.Now()
	writes, err := tr.execute(ctx, tool, surface, args)
	ran := observability.Span{Outcome: observability.OutcomeRan, Duration: time.Since(started)}
	var timedOut *TimeoutError
	switch {
	case errors.As(err, &timedOut):
		ran.Outcome = observability.OutcomeTimedOut
	case err != nil:
		ran.Outcome = observability.OutcomeFailed
	}
	if err != nil {
		ran.Error = err.Error()
	}
	return writes, ran, err
}

// record traces span, placed at the node attempt ctx belongs to by
// observability.Span.At with engine.Where's values. Every span this package
// records passes through here, so a call an agent loop dispatched is placed
// the same way one a tool node made is, with nothing passed down but the
// context the executor built.
//
// The write ignores ctx's cancellation and keeps its values. A run
// cancelled while a handler ran, by Ctrl-C or by the daemon, still has a
// call whose side effect happened, and a recorder refusing the write on a
// dead context would leave that call untraced, which is the one outcome
// this package exists to rule out. internal/mcp's server records the same
// way for the same reason.
func (tr *ToolRunner) record(ctx context.Context, span observability.Span) error {
	_, err := tr.Recorder.Record(context.WithoutCancel(ctx), span.At(engine.Where(ctx)))
	return err
}

// checkRecordable refuses a call before it runs when the span that would
// record it is one the Recorder would refuse, for any reason knowable
// before the call runs: its rule, its verdict and ask, and where ctx
// places it. Recording comes after the handler, so without this check an
// inconsistent context would let the handler's side effect happen and
// then fail on the span, which is a call that ran untraced. The outcome
// is not known yet, so the check assumes the call ran, which is the shape
// every outcome shares.
func checkRecordable(ctx context.Context, tool string, span observability.Span) error {
	span.Outcome = observability.OutcomeRan
	if err := span.At(engine.Where(ctx)).Validate(); err != nil {
		return fmt.Errorf("tool %q: not running a call its span could not record: %w", tool, err)
	}
	return nil
}

// ruleText renders the rule a decision named for the Ask. A nil rule means
// the default Ask applied, and it is carried as the empty string so it
// comes back nil rather than as a zero-valued rule that would claim
// configuration exists where none matched.
func ruleText(r *permissions.Rule) string {
	if r == nil {
		return ""
	}
	return r.String()
}

// parkedRule recovers the rule Dispatch put in the Ask.
//
// An empty rule is the default Ask having applied with nothing configured
// to name, and comes back nil for the reason ruleText carried it as empty.
// One that no longer parses is a bug in this package rather than a person's
// doing, so it fails the call loudly instead of proceeding with an unknown
// rule: a resume that has lost track of what it was asking about would
// record a span the permission advisor reads as fact.
func parkedRule(ask Ask) (*permissions.Rule, error) {
	if ask.Rule == "" {
		return nil, nil
	}
	rule, err := permissions.ParseRule(ask.Rule)
	if err != nil {
		return nil, fmt.Errorf("the parked rule %q no longer parses: %w", ask.Rule, err)
	}
	return &rule, nil
}

// resolve looks call's tool up and builds its Surface. Dispatch and Finish
// each do this for themselves, since neither may take anything from the
// other across the wait. A tool that refuses to build one comes back as a
// *surfaceRefusal.
func (tr *ToolRunner) resolve(call Call) (Tool, string, error) {
	tool, ok := tr.Tools.Get(call.Tool)
	if !ok {
		return Tool{}, "", fmt.Errorf("tools: no tool registered as %q", call.Tool)
	}
	surface, err := tool.surface(call.Args)
	if err != nil {
		return tool, "", &surfaceRefusal{tool: tool.Name, err: err}
	}
	return tool, surface, nil
}

// surfaceRefusal is resolve's report that the tool would not build a
// surface for the call (see Tool.SurfaceOrRefuse). It is its own type
// rather than a *DeniedError because resolve's two callers do different
// things with it. Dispatch records the deny it is. Finish propagates it
// as the error it reads as: a call whose surface cannot be rebuilt cannot
// be checked against the ask it claims to finish, which is the same loud
// failure as a call that rebuilds to a different surface, and records
// nothing for the same reason.
type surfaceRefusal struct {
	tool string
	err  error
}

func (e *surfaceRefusal) Error() string {
	return fmt.Sprintf("tools: %s refused to build a surface for the call: %v", e.tool, e.err)
}

// prepare rebuilds the call a tool node makes from the node and the state
// alone. Run and Resume both start here, and neither may carry anything
// between them in memory, because the process that answers an ask may not
// be the one that raised it (see engine.Runner).
func prepare(n *engine.Node, s *engine.State) (Call, error) {
	if n.Kind != engine.KindTool || n.Tool == nil {
		return Call{}, fmt.Errorf("tools: node %q is not a tool node", n.ID)
	}
	return Call{Tool: n.Tool.Tool, Args: resolveArgs(n.Tool.Args, s)}, nil
}

// resolveArgs turns a ToolNode's Args (parameter name to channel name) into
// the values a Handler and a Surface func see, by reading each named
// channel out of the state as it stood at the start of this super-step,
// with every number put into canonical form on the way through.
func resolveArgs(argMap map[string]string, s *engine.State) map[string]any {
	out := make(map[string]any, len(argMap))
	for param, channel := range argMap {
		v, _ := s.Get(channel)
		out[param] = canonicalNumbers(v)
	}
	return out
}

// canonicalNumbers returns v with every number, at any depth, in the one
// Go type that value has once it has been through a checkpoint: an integer
// the stored digits name becomes an int64, and everything else stays a
// float64.
//
// State carries one number as several Go types. A channel seeded from the
// command line holds an int, the add reducer produces an int, a model
// hands back a float64, and a checkpoint reload produces whichever of
// int64 and float64 the stored digits name (see
// internal/engine/sqlite.go). A tool that behaved differently on any of
// those would behave differently on a resumed run than on a live one, and
// Surface makes that consequential: permission rules match the surface
// string and nothing else, so fmt's %v printing float64(1e18) as 1e+18 and
// int64(1e18) as 1000000000000000000 is the difference between a call a
// person denied and the same call allowed.
//
// It is done here rather than in each tool because this is the one place
// state becomes tool arguments, and resolve builds the Surface from what
// this returns. A rule every tool author had to remember is a rule that
// holds until the first third-party tool, which is the same reason the
// VisibleTools filter lives in the request builder rather than in each
// caller.
//
// Arrays and objects are rebuilt rather than rewritten, because the value
// belongs to the state the node was handed and a node that changes that
// state is reporting a write that reaches nothing (see
// state_aliasing.go).
func canonicalNumbers(v any) any {
	switch t := v.(type) {
	case int:
		return int64(t)
	case int64:
		return t
	case float32:
		return canonicalFloat(float64(t), 32)
	case float64:
		return canonicalFloat(t, 64)

	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = canonicalNumbers(e)
		}
		return out

	case map[string]any:
		out := make(map[string]any, len(t))
		for k, e := range t {
			out[k] = canonicalNumbers(e)
		}
		return out
	}
	return v
}

// canonicalFloat returns the int64 a float's stored form names, or the
// float64 unchanged when that form is not an integer an int64 holds. bits
// is the width the value was carried in, since that is what decides the
// decimal it is stored as.
//
// The integer is the one the shortest decimal that reproduces f names,
// since that is what encoding/json writes for it and so what the reload
// reads back: 2^62 is stored as 4611686018427388000, and a tool has to see
// the same number on both sides of that. Converting to the float64's exact
// value instead would hand the tool 4611686018427387904 before the
// checkpoint and 4611686018427388000 after it.
func canonicalFloat(f float64, bits int) any {
	// A fraction has no integer form, and finding that out here is cheaper
	// than formatting and parsing it. NaN fails this comparison against
	// itself and the infinities fail to parse, so neither reaches the
	// conversion whichever way it goes.
	if f != math.Trunc(f) {
		return f
	}
	n, err := strconv.ParseInt(strconv.FormatFloat(f, 'f', -1, bits), 10, 64)
	if err != nil {
		return f
	}
	return n
}
