// Package agents runs the loop where a model chooses what happens next:
// ask the model, dispatch whatever tools it named, feed the results back,
// and go round again until it stops asking for tools, calls finish to name
// the route the node takes, or the budget runs out.
//
// It is its own package because internal/models and internal/tools are
// independent of each other by design, and the loop is the one thing that
// needs both: the provider that answers and the chokepoint that acts.
// Putting it in either would make that package import the other.
//
// Every tool result reaches the model as the call's answer and the
// transcript as a line, and only the ones the node's outputs map names
// reach state (see engine.AgentNode.Outputs and outputs.go).
package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// Runner is the engine.Runner backend for KindAgent nodes.
//
// It owns no dispatch of its own. Every tool call the loop makes goes
// through tools.ToolRunner's Dispatch and Finish, the same chokepoint a
// tool node's Run and Resume go through, so permission evaluation and
// tracing happen in exactly one place for both. Growing a second path
// here is the failure internal/tools/README.md's fixed order exists to
// prevent. The one call the loop answers itself is finish, which is not a
// tool but the loop's own way of ending: see finishTool.
//
// The tools array the model is offered is likewise not filtered here.
// models.Converse builds it through permissions.VisibleTools, so a
// bare-denied tool is never advertised, and a second filter on this side
// could only disagree with the first.
//
// A Runner holds no state about any loop in flight. Everything a parked
// loop needs on the way back travels in its Park payload, so the process
// that resumes an ask need not be the one that raised it (see
// engine.Runner).
type Runner struct {
	// Models makes the calls, and resolves the definition's model name
	// through its own alias table exactly as a model node's does.
	Models *models.Runner

	// Tools dispatches what the model asks for. Its Registry is where the
	// node's declared tool names are looked up, and its RuleSet is the one
	// the advertised tools array is filtered through, so the rules the
	// model is told about and the rules its calls are judged by cannot
	// come apart.
	Tools *tools.ToolRunner

	// Transcripts is the directory each thread's transcript is appended
	// into, as <Transcripts>/<thread>.jsonl with one models.Message per
	// line, written as the loop adds it rather than when the run ends, so
	// a process that dies mid-loop leaves what it had on disk (see
	// transcribe). Empty keeps none, which is what a registry built to
	// describe nodes rather than run them wants.
	Transcripts string

	// Spans is where a retry looks up what the failed attempt it follows
	// did, so it can open with the calls that succeeded on it (see
	// retryNote). NewRunner sets it to Tools' Recorder when that recorder
	// can also be read, so the calls a retry is told about are the ones
	// dispatch recorded. Nil leaves a retry with the previous attempt's
	// error alone, and the retry's opening message says the calls are
	// unknown.
	Spans observability.Reader
}

var (
	_ engine.Runner  = (*Runner)(nil)
	_ engine.Resumer = (*Runner)(nil)
	_ engine.Asker   = (*Runner)(nil)
)

// NewRunner returns a Runner that calls models through m and dispatches
// tools through t. Both are required: a loop with no model has nothing to
// ask and a loop with no dispatcher has no chokepoint to call through,
// and either missing is a wiring mistake made once at setup, which is
// where it should be heard about (see engine.Registry.Register).
func NewRunner(m *models.Runner, t *tools.ToolRunner) (*Runner, error) {
	if m == nil {
		return nil, errors.New("agents: NewRunner needs a model runner")
	}
	if t == nil {
		return nil, errors.New("agents: NewRunner needs a tool runner; an agent's calls must go through the same chokepoint a tool node's do")
	}
	r := &Runner{Models: m, Tools: t}
	if spans, ok := t.Recorder.(observability.Reader); ok {
		r.Spans = spans
	}
	return r, nil
}

// BudgetError reports that an agent node's loop stopped because it had
// spent its token budget with the model still asking for tools.
//
// It is an error rather than a quiet completion because a loop cut off
// mid-task has not done the task, and returning what it had so far would
// hand the graph a half-finished answer indistinguishable from a finished
// one. That is why AgentNode is the only kind required to carry a Budget:
// the ceiling is the only thing bounding a loop the graph does not
// otherwise control, and hitting it is news. It implements error so the
// node fails the way any other node failure does, and a graph that wants
// to carry on regardless can give the node an error route.
type BudgetError struct {
	Node   string
	Budget int
	Spent  int
}

func (e *BudgetError) Error() string {
	return fmt.Sprintf("agents: node %q spent %d of its %d token budget and the model was still working, so the loop stopped unfinished", e.Node, e.Spent, e.Budget)
}

// Park is what an agent loop hands the engine when one of its tool calls
// comes back needing a person's decision, and gets back when they have
// made one. It is the whole of what resume rebuilds from: the loop keeps
// nothing in memory across the wait, because the process that answers may
// not be the one that asked (see engine.Runner, and agentworker-cb0 for
// the bug that rule was written against).
//
// Conversation is every turn so far, ending with the assistant turn that
// asked for Pending. Replaying it is what puts the resumed loop back where
// it was: the model is not asked again for what it already decided.
//
// Pending is what is left of that turn, in order, with the call the ask
// was raised for at the head. A turn may name several tools, and the ones
// after the parked call have not run: they are still owed results, and the
// provider rejects a conversation whose assistant turn has calls nothing
// answered.
//
// Ask is what internal/tools handed back with the park, and travels
// verbatim so Finish gets the question it actually asked rather than one
// rebuilt from a rule set that may have changed while the run waited.
//
// Spent is the tokens counted against the node's budget so far. Left
// behind, a run parked overnight would come back with a fresh budget.
//
// Outputs are the results of the loop's earlier tool calls that the node's
// outputs map keeps, keyed by the graph's channel, every call's result in
// the order the calls ran. They are returned as the node's writes when the
// loop finishes, so they have to survive the wait; the alternative,
// re-running those calls, would repeat side effects a person already
// lived through. A result the node does not map is not kept here, since
// it is not state (see engine.AgentNode.Outputs). They round-trip through
// JSON like everything else here, which costs the same numeric precision
// engine.Answer.Writes already costs (agentworker-2bq).
//
// The field was "writes", holding every channel any call wrote, before
// agent nodes stopped writing unmapped results. A payload parked under
// that shape resumes with its earlier results dropped rather than failing
// to decode, which is the new rule applied to them.
//
// Transcribed is how many of Conversation's messages the thread's
// transcript file already holds. It travels so the process that resumes
// appends only what the parking process had not, rather than the whole
// conversation again (see Runner.Transcripts).
//
// Failures is how many model turns in a row have failed: a turn whose
// tool calls were all refused, or an empty turn that was re-prompted (see
// endTurn). TurnFailed and TurnSucceeded are what the current turn's
// settled calls have done so far. All three travel for the reason Spent
// does: a run parked mid-turn or mid-streak would otherwise come back with
// a fresh count, or forget a call of the turn that already succeeded.
//
// lastFailure is the error the count would name if it ran out. It does not
// travel. Every way a park resolves settles one more call of the turn, so
// a turn that ends with no success always has its last failure in the
// process that ends it.
type Park struct {
	Conversation  []models.Message  `json:"conversation"`
	Pending       []models.ToolCall `json:"pending"`
	Ask           tools.Ask         `json:"ask"`
	Spent         int               `json:"spent"`
	Outputs       map[string][]any  `json:"outputs,omitempty"`
	Transcribed   int               `json:"transcribed"`
	Failures      int               `json:"failures,omitempty"`
	TurnFailed    bool              `json:"turn_failed,omitempty"`
	TurnSucceeded bool              `json:"turn_succeeded,omitempty"`

	lastFailure error
}

// ErrorCapError reports that an agent node's loop stopped because more of
// the model's turns failed in a row than the node's
// engine.AgentNode.MaxConsecutiveErrors allows it to correct.
//
// It names the cap and the last failure of the turn that went past it,
// which is the one a person needs to read, and unwraps to that failure so
// a caller matching on its type still finds it.
type ErrorCapError struct {
	Node string
	Cap  int
	Last error
}

func (e *ErrorCapError) Error() string {
	return fmt.Sprintf("agents: node %q had %d turns in a row whose tool calls all failed or that came back empty, past its max_consecutive_errors of %d, so the loop stopped rather than ask the model to correct it again. The last failure: %v", e.Node, e.Cap+1, e.Cap, e.Last)
}

func (e *ErrorCapError) Unwrap() error { return e.Last }

// maxFedBack bounds, in bytes, the error text one failed call shows the
// model. A server's error message is untrusted and unbounded, and 4 KiB is
// about a thousand tokens: room for any message that explains its own fix,
// without one runaway message spending the node's budget on its own.
const maxFedBack = 4096

// bounded is s cut to maxFedBack bytes at a character boundary, saying how
// much was cut so the model does not take the cut for the whole message.
func bounded(s string) string {
	if len(s) <= maxFedBack {
		return s
	}
	cut := maxFedBack
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return fmt.Sprintf("%s... [truncated: the first %d of %d bytes]", s[:cut], cut, len(s))
}

// nudge is the user turn a model that only reasoned is re-prompted with.
const nudge = "Your last turn ended after reasoning, with no answer and no tool call. Reply now with your answer, or with the tool call you meant to make."

// Run implements engine.Runner. It starts the conversation from the
// node's prompt and runs the loop until the model stops asking for tools
// or calls finish, the budget stops it, or a tool call needs a person,
// which parks the run.
//
// A retry starts from the prompt too, with a record of the failed attempt
// it follows after it: that attempt's error and the calls that succeeded
// on it (see retryNote). The failed attempt's conversation is not resumed,
// but its effects may still be in place, and a retry that starts blind can
// repeat the failure the first attempt set up for it.
//
// The loop runs to its end inside one call rather than returning
// Result.More between iterations. More keeps the node active for another
// super-step, but a node has nowhere to leave its conversation between
// two of them: an agent node's outputs store only the tool results it
// maps, never its conversation, and a checkpoint carries a Runner's own
// bookkeeping only across a park. Checkpointing every
// iteration (engine.Result.More, and the Depth field it feeds) waits on
// somewhere to put that.
func (r *Runner) Run(ctx context.Context, n *engine.Node, s *engine.State) (engine.Result, error) {
	a, err := agentNode(n)
	if err != nil {
		return engine.Result{}, err
	}
	if a.Prompt == "" {
		return engine.Result{}, fmt.Errorf("agents: node %q has no prompt, so its loop has nothing to start from", n.ID)
	}
	p := Park{Conversation: []models.Message{{Role: models.RoleUser, Content: r.opening(ctx, n, a.Prompt)}}}
	// The prompt is the first line any run of the node writes, so it is
	// the line that marks where the run starts.
	if err := r.transcribe(ctx, n, &p, func(l *messageLine) { l.NodeStart = true }); err != nil {
		return engine.Result{}, err
	}
	return r.loop(ctx, n, p)
}

// Resume implements engine.Resumer, picking a loop back up where a
// permission ask stopped it. Everything comes off the answer: the
// conversation, what has been spent, what the earlier calls wrote, and
// the call the person was asked about. Nothing is read off the Runner,
// which is what lets a different process finish what this one started.
//
// The person's decision resolves exactly one call, the head of Pending.
// The rest of that turn is still owed results and the loop dispatches them
// on the way round, the same as if the ask had never happened.
func (r *Runner) Resume(ctx context.Context, n *engine.Node, s *engine.State, ans engine.Answer) (engine.Result, error) {
	if _, err := agentNode(n); err != nil {
		return engine.Result{}, err
	}
	p, err := engine.AnswerPayload[Park](ans)
	if err != nil {
		return engine.Result{}, err
	}
	if len(p.Pending) == 0 {
		return engine.Result{}, fmt.Errorf("agents: node %q resumed with no pending call, so which call was approved is unrecoverable", n.ID)
	}

	call := p.Pending[0]
	// engine.Approve refuses every route but the two AskRoutes declares,
	// so the only question left is whether this is the approval. This is
	// internal/tools' convention rather than one invented here: the
	// question a parked agent asks is the same question a parked tool
	// node asks, and answering it should not depend on which one asked.
	outcome := observability.AskOutcome{Approved: ans.Route == tools.RouteApprove, Latency: ans.Waited}
	writes, err := r.Tools.Finish(ctx, toolCall(call), p.Ask, outcome)
	if err != nil {
		if err := r.reportRefusal(ctx, n, &p, call, err); err != nil {
			return engine.Result{}, err
		}
	} else {
		p.TurnSucceeded = true
		p.record(n, call, writes)
	}
	p.Pending = p.Pending[1:]

	return r.loop(ctx, n, p)
}

// AskRoutes implements engine.Asker. An agent node parks for one reason,
// a permission ask on a tool call, and that is the same question with the
// same two answers a parked tool node offers, so it offers internal/tools'
// own vocabulary rather than a second one meaning the same thing.
func (r *Runner) AskRoutes(n *engine.Node) []string {
	return []string{tools.RouteApprove, tools.RouteDeny}
}

// loop is the whole of the model-chooses-what-happens-next loop. It takes
// the Park as a value rather than reading anything off r, so Run's first
// iteration and Resume's continuation are the same code entered at two
// points, and neither carries anything the other could not have rebuilt
// from a checkpoint.
//
// The order inside one turn is: check the budget, settle whatever the last
// assistant turn asked for, ask the model, and stop if it asked for
// nothing or called finish.
//
// Settling before the model call is what makes Resume's entry work: it
// arrives with the rest of a turn still owed results, and the model must
// not be asked again until they are in the conversation.
//
// The budget is checked before that rather than after, so a turn paid for
// with the last of the budget has its tool calls refused rather than run:
// a node that is about to fail should not leave side effects behind it. A
// turn that finished, on the other hand, is not undone by what it cost,
// which is why the check is at the top of the next iteration and not
// straight after the call.
func (r *Runner) loop(ctx context.Context, n *engine.Node, p Park) (engine.Result, error) {
	specs, err := r.specs(n)
	if err != nil {
		return engine.Result{}, err
	}
	budget := n.Agent.Budget.Tokens
	// Whether the turn being asked for is the answer to a re-prompt, so an
	// empty turn is re-prompted once and not again. See emptyTurn.
	nudged := false

	for {
		// What the entry owes the transcript goes down before anything is
		// paid for: on Resume the result of the call the person answered,
		// and after an empty turn the re-prompt.
		if err := r.transcribe(ctx, n, &p, nil); err != nil {
			return engine.Result{}, err
		}
		if p.Spent >= budget {
			return engine.Result{}, &BudgetError{Node: n.ID, Budget: budget, Spent: p.Spent}
		}

		parked, err := r.settle(ctx, n, &p)
		if err != nil {
			return engine.Result{}, err
		}
		if parked {
			// The surface rides beside the payload as the one thing the
			// person is shown: the string the rules were matched against,
			// which is exactly what they are being asked to judge. Same
			// choice internal/tools makes for a parked tool node, so the
			// inbox renders an agent's ask and a tool node's ask alike.
			return engine.ParkFor(p, p.Ask.Surface)
		}

		turn, err := r.Models.Converse(ctx, n.Agent.Model, p.Conversation, r.Tools.Rules, specs)
		var empty *models.EmptyResponseError
		if again, err := r.recoverFailed(ctx, n, &p, err); err != nil {
			return engine.Result{}, err
		} else if again {
			continue
		}
		if errors.As(err, &empty) {
			if err := r.emptyTurn(ctx, n, &p, empty, err, nudged); err != nil {
				return engine.Result{}, err
			}
			nudged = true
			continue
		}
		if err != nil {
			err = fmt.Errorf("agents: node %q: %w", n.ID, err)
			return engine.Result{}, r.failTurn(ctx, n, &p, turnFailed{err: err})
		}
		nudged = false
		if turn.Usage == nil {
			// A budget fed a zero in place of a measurement never
			// decrements, and this loop's only bound is the budget, so a
			// server that does not count tokens would turn an agent node
			// into one that runs until the executor's step ceiling stops
			// it. See models.Turn.
			err := fmt.Errorf("agents: node %q: the model server reported no token usage, so nothing can be counted against the node's %d-token budget", n.ID, budget)
			return engine.Result{}, r.failTurn(ctx, n, &p, turnFailed{err: err, finishReason: turn.FinishReason})
		}
		p.Spent += spent(turn.Usage)
		p.Conversation = append(p.Conversation, turn.Assistant())
		if err := r.transcribe(ctx, n, &p, func(l *messageLine) {
			l.Usage, l.FinishReason = turn.Usage, turn.FinishReason
		}); err != nil {
			return engine.Result{}, err
		}

		if again, err := r.recoverTurn(ctx, n, &p, turn, specs); err != nil {
			return engine.Result{}, err
		} else if again {
			continue
		}

		if len(turn.ToolCalls) == 0 {
			// The model asked for nothing, which is how it says it is
			// finished on a node with nothing to choose. On a node that
			// was offered finish and stopped without calling it, this is
			// an empty route too, and the executor refuses that rather
			// than this loop choosing on the model's behalf.
			return engine.Result{Writes: p.writes()}, nil
		}
		if offersFinish(n) {
			route, called, err := finishCalled(n, turn.ToolCalls)
			if err != nil {
				return engine.Result{}, err
			}
			if called {
				return engine.Result{Writes: p.writes(), Route: route}, nil
			}
		}
		p.Pending = turn.ToolCalls
	}
}

// settle dispatches what is left of the current turn, in order, until
// every call has a result in the conversation or one of them parks.
//
// A denied call does not fail the node. It is reported back to the model
// as that call's result and the loop carries on, because a scoped deny is
// exactly the case internal/permissions designed to leave the tool
// visible: the tool may be used, these arguments may not, and the model is
// the only thing that can pick different ones. Failing the whole node
// instead would throw away the loop's work over one argument and give the
// model no chance to comply. A bare deny never reaches here, since it
// hides the tool from the request that would have named it.
//
// Nor does a call the tool refused the arguments of. That is the same
// failure from the other side, and the same thing can act on it, so a
// *tools.ArgumentError comes back as that call's result too. A tool node
// still fails on one, because a node's arguments come from channels and
// nothing in the run can pick different ones; the difference is the
// caller, not the error. A mounted MCP tool's result flagged isError
// arrives as one of these (see internal/mcp's resultWrites).
//
// Both are bounded by the node's cap on consecutive failed turns, which
// endTurn counts once the whole turn is settled.
//
// Every other failure does fail the node: a tool whose handler failed at
// anything but its arguments fails a tool node too, an abandoned call is
// not an invitation to make it again (see tools.TimeoutError), a server
// that died or a connection that broke is nothing the model can fix, and
// a span that could not be recorded is the one thing that must never be
// carried on from (see internal/observability/README.md).
//
// Every failed call is written to the transcript, whichever side of the
// split it falls on, before the node either carries on or fails.
func (r *Runner) settle(ctx context.Context, n *engine.Node, p *Park) (parked bool, err error) {
	for len(p.Pending) > 0 {
		call := p.Pending[0]
		if !r.offered(n, call.Name) {
			if r.tolerant() {
				if err := r.refuseUndeclared(ctx, n, p, call); err != nil {
					return false, err
				}
				p.Pending = p.Pending[1:]
				continue
			}
			// The model named something this node does not have. It was
			// never advertised, so this is not a call it could have been
			// told about, and running it would let a graph's declared tool
			// list be widened by the model it hired.
			return false, fmt.Errorf("agents: node %q: the model asked for tool %q, which the node does not declare", n.ID, call.Name)
		}

		writes, ask, err := r.Tools.Dispatch(ctx, toolCall(call))
		if err != nil {
			if err := r.reportRefusal(ctx, n, p, call, err); err != nil {
				return false, err
			}
			if err := r.transcribe(ctx, n, p, nil); err != nil {
				return false, err
			}
			p.Pending = p.Pending[1:]
			continue
		}
		if ask != nil {
			p.Ask = *ask
			return true, nil
		}
		p.TurnSucceeded = true
		p.record(n, call, writes)
		// Each result reaches the transcript before the next call runs,
		// so a park or a death mid-turn leaves the results the turn
		// already had.
		if err := r.transcribe(ctx, n, p, nil); err != nil {
			return false, err
		}
		p.Pending = p.Pending[1:]
	}
	if err := p.endTurn(n); err != nil {
		// The turn's failures are already in the conversation and the
		// transcript, marked fed back. This line is what says the model
		// was not asked again.
		return false, r.failTurn(ctx, n, p, turnFailed{err: err})
	}
	return false, nil
}

// endTurn settles the cap on consecutive failures once every call of a
// turn has its result, so the model has been shown all of the turn's
// errors before the count is checked. The cap counts turns rather than
// calls: four parallel calls refused at once are one mistake the model has
// not yet seen, and counting each would fail the node before it read any
// of them. A turn with any successful call resets the count, a turn whose
// calls were all refused adds one, and a turn with no calls at all, which
// is how Run's first iteration and every turn after the re-prompt arrive,
// changes nothing.
func (p *Park) endTurn(n *engine.Node) error {
	failed, succeeded := p.TurnFailed, p.TurnSucceeded
	p.TurnFailed, p.TurnSucceeded = false, false
	switch {
	case succeeded:
		p.Failures = 0
	case failed:
		return p.strike(n, p.lastFailure)
	}
	return nil
}

// reportRefusal turns a dispatch failure into the model's next input when
// the model is what can act on it, and hands it back otherwise. See
// settle for the split and what each side of it costs.
//
// Two failures qualify, and they are one failure seen from two sides. A
// *tools.DeniedError is the rules saying this tool may be used and these
// arguments may not. A *tools.ArgumentError is the tool saying it, about
// a missing argument or one it will not accept. Either way the model
// picking different arguments is the only thing that resolves it, and
// until this reported the second one a single malformed call killed the
// whole node: an unattended dreaming pass lost four runs in eight to
// "update_memory: a block write needs a label" and "read_memory needs a
// query", throwing away every consolidation the loop had already made.
//
// Which of a tool's own failures is which is the tool's to declare
// through tools.Invalidf and never this loop's to guess from the text,
// so a handler that has not thought about the question still fails the
// node, which is the safe default.
//
// Every refusal of a turn is shown to the model. How many turns of them it
// gets is bounded by the node's engine.AgentNode.ErrorCap, which endTurn
// checks once the turn is settled. The token budget alone was the wrong
// unit for that bound: a model that never reads the error spends the whole
// budget before it stops. The text shown is bounded too (see bounded).
//
// Every failed call is written to the transcript, shown to the model or
// not, so a node that failed on a call leaves that call and its error on
// disk rather than stopping one line short of it. The line goes down
// before the result joins the conversation, so the file reads in order:
// the failure, then what the model was told.
//
// It returns nil when the model was shown the failure, and the error that
// fails the node when it was not.
func (r *Runner) reportRefusal(ctx context.Context, n *engine.Node, p *Park, call models.ToolCall, err error) error {
	line := eventLine{Event: eventToolFailed, Tool: call.Name, ToolCallID: call.ID, Error: bounded(err.Error())}
	var (
		denied  *tools.DeniedError
		invalid *tools.ArgumentError
		failure error
	)
	if !errors.As(err, &denied) && !errors.As(err, &invalid) {
		failure = fmt.Errorf("agents: node %q: %w", n.ID, err)
	} else {
		p.TurnFailed, p.lastFailure = true, err
	}
	line.FedBack = failure == nil
	if txErr := r.event(ctx, n, p, line); txErr != nil {
		return errors.Join(failure, txErr)
	}
	if failure != nil {
		return failure
	}
	p.Conversation = append(p.Conversation, models.ToolResult(call, bounded(err.Error())))
	return nil
}

// strike counts one failed turn, and returns an *ErrorCapError naming err
// when that is one more than the node's cap allows.
func (p *Park) strike(n *engine.Node, err error) error {
	p.Failures++
	if limit := n.Agent.ErrorCap(); p.Failures > limit {
		return &ErrorCapError{Node: n.ID, Cap: limit, Last: err}
	}
	return nil
}

// turnFailed is one model turn that ended the node, as the transcript
// records it.
type turnFailed struct {
	err          error
	finishReason string
	usage        *models.Usage
}

// failTurn writes a failed model turn to the transcript and returns the
// error it failed with.
func (r *Runner) failTurn(ctx context.Context, n *engine.Node, p *Park, t turnFailed) error {
	line := eventLine{Event: eventTurnFailed, Error: t.err.Error(), FinishReason: t.finishReason, Usage: t.usage}
	if txErr := r.event(ctx, n, p, line); txErr != nil {
		return errors.Join(t.err, txErr)
	}
	return t.err
}

// emptyTurn decides what a turn that came back with no content and no tool
// call costs the node, by what the response said it held (see
// models.EmptyResponseError):
//
//   - Cut off at the length limit: the node fails, since the same request
//     would hit the same limit.
//   - A tool call signalled and none parsed: the node fails, since that is
//     a parsing failure between the model and its server and nothing the
//     model can be asked to fix.
//   - Reasoning and a normal stop: the model is re-prompted once with
//     nudge, which counts toward the node's cap on consecutive failures
//     the way a failed call does. That is the local reasoning model that
//     ends a turn having only thought.
//   - Anything else, or an empty answer to the re-prompt itself: the node
//     fails.
//
// The turn's usage is counted against the budget whichever way it goes,
// since a turn that only reasoned can be the most expensive one the node
// makes. It returns nil when it re-prompted.
func (r *Runner) emptyTurn(ctx context.Context, n *engine.Node, p *Park, empty *models.EmptyResponseError, err error, nudged bool) error {
	t := turnFailed{finishReason: empty.FinishReason, usage: empty.Usage}
	if empty.Usage != nil {
		p.Spent += spent(empty.Usage)
	}
	switch {
	case empty.LengthCutoff():
		t.err = fmt.Errorf("agents: node %q: the model was cut off at the server's length limit before it produced an answer or a tool call, and asking again would hit the same limit: %w", n.ID, err)
	case empty.UnparsedToolCall():
		t.err = fmt.Errorf("agents: node %q: the model's response signalled a tool call that could not be parsed, which is a fault between the model and its server rather than one the model can correct: %w", n.ID, err)
	case !empty.ThoughtOnly():
		t.err = fmt.Errorf("agents: node %q: %w", n.ID, err)
	case nudged:
		t.err = fmt.Errorf("agents: node %q: the model answered a re-prompt with another empty turn: %w", n.ID, err)
	case empty.Usage == nil:
		t.err = fmt.Errorf("agents: node %q: the model server reported no token usage, so nothing can be counted against the node's %d-token budget: %w", n.ID, n.Agent.Budget.Tokens, err)
	default:
		if capErr := p.strike(n, err); capErr != nil {
			t.err = capErr
			break
		}
		line := eventLine{Event: eventTurnFailed, Error: err.Error(), FinishReason: t.finishReason, Usage: t.usage, Reprompted: true}
		if txErr := r.event(ctx, n, p, line); txErr != nil {
			return txErr
		}
		// The empty turn goes in as itself before the nudge, so the
		// conversation still alternates: some chat templates refuse two
		// user turns in a row. Its reasoning stays out, as every turn's
		// does.
		p.Conversation = append(p.Conversation,
			models.Message{Role: models.RoleAssistant},
			models.Message{Role: models.RoleUser, Content: nudge})
		return nil
	}
	return r.failTurn(ctx, n, p, t)
}

// record files what one allowed call produced: into the conversation as
// the result the model reads next, whatever it was, and into the node's
// writes only as far as the node's outputs map names it (see keep).
func (p *Park) record(n *engine.Node, call models.ToolCall, writes engine.Writes) {
	p.keep(n, writes)
	p.Conversation = append(p.Conversation, models.ToolResult(call, renderWrites(writes)))
}

// specs describes the node's tools to the model, in the order the node
// declares them, with finish after them on a node that has routes to
// choose between. Which of them the model is actually told about is
// models.Converse's to decide, through permissions.VisibleTools.
//
// A name no registry implements fails the node before the first call is
// paid for, rather than at whatever iteration the model happens to reach
// for it. So does a node declaring a tool named finish: that name is the
// loop's, and a node's own tool by it would send a call named finish
// through dispatch, which no such call may reach.
//
// The same early failure covers a bare deny rule on finish. Converse
// would hide it from the model, which is right for a tool and wrong for
// finish, since a node that cannot say which route it took cannot end.
// Better to refuse here than to find an empty route after the model has
// been paid.
func (r *Runner) specs(n *engine.Node) ([]models.ToolSpec, error) {
	out := make([]models.ToolSpec, 0, len(n.Agent.Tools)+1)
	for _, name := range n.Agent.Tools {
		if name == finishTool {
			return nil, fmt.Errorf("agents: node %q declares a tool named %q, which is the name the loop reserves for ending a node", n.ID, finishTool)
		}
		t, ok := r.Tools.Tools.Get(name)
		if !ok {
			return nil, fmt.Errorf("agents: node %q declares tool %q, which no registry implements", n.ID, name)
		}
		out = append(out, models.ToolSpec{Name: t.Name, Description: t.Description, Parameters: t.Parameters})
	}
	if !offersFinish(n) {
		return out, nil
	}
	routes := finishRoutes(n)
	if len(permissions.VisibleTools(r.Tools.Rules, []string{finishTool})) == 0 {
		return nil, fmt.Errorf("agents: node %q: a bare deny rule hides %s from the model, and the node needs it to choose between its %d routes", n.ID, finishTool, len(routes))
	}
	return append(out, finishSpec(routes)), nil
}

// offered reports whether the node declared this tool. The model is only
// ever shown the node's own list, so anything else is a name it invented.
func (r *Runner) offered(n *engine.Node, name string) bool {
	for _, declared := range n.Agent.Tools {
		if declared == name {
			return true
		}
	}
	return false
}

// agentNode checks that this really is an agent node. Run and Resume both
// start here, since neither may assume Validate ran.
func agentNode(n *engine.Node) (*engine.AgentNode, error) {
	if n.Kind != engine.KindAgent || n.Agent == nil {
		return nil, fmt.Errorf("agents: node %q is not an agent node", n.ID)
	}
	return n.Agent, nil
}

// toolCall is one call as the model named it, in the shape the dispatch
// chokepoint takes. The provider's id does not cross: it pairs a result
// with the turn that asked for it and says nothing about what runs.
func toolCall(c models.ToolCall) tools.Call {
	return tools.Call{Tool: c.Name, Args: c.Arguments}
}

// spent is what one call cost the budget. A server that filled the two
// halves and left the total at zero is one that counted, and adding them
// is the same number it would have reported; models.Runner has already
// turned a usage object with nothing in it at all into no usage.
func spent(u *models.Usage) int {
	if u.TotalTokens > 0 {
		return u.TotalTokens
	}
	return u.PromptTokens + u.CompletionTokens
}

// renderWrites is what the model is shown of a call's result: the channel
// writes it produced, as JSON, since that is the shape they already have
// and the one a model reads most reliably.
//
// A tool that wrote nothing produces an empty object rather than an empty
// message, so the model sees a call that ran and returned nothing rather
// than a turn that looks truncated.
func renderWrites(writes engine.Writes) string {
	if len(writes) == 0 {
		return "{}"
	}
	encoded, err := json.Marshal(writes)
	if err != nil {
		// A handler that returned something unencodable is a bug in the
		// tool, not something to fail the run over: the model is told
		// what it produced in whatever form Go can render.
		return fmt.Sprint(map[string]any(writes))
	}
	return string(encoded)
}
