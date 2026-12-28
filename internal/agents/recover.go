package agents

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/models"
)

// This file is what the loop does about a mistake a local model made in how
// it answered, as opposed to what it asked for. It applies only when the
// model runner has a Local profile. Without one each of these ends the node.
//
// The rule throughout is that a mistake is explained and never guessed at:
// nothing the model garbled is run. Each correction is one strike against
// the node's max_consecutive_errors, so a model that never improves still
// stops, and each is written to the transcript, so a run that needed help
// can be told from one that did not.

func (r *Runner) tolerant() bool { return r.Models.Local != nil }

// recoverFailed handles a turn that came back as an error. again is true
// when the conversation now asks the model to correct itself. An error that
// is not the model's mistake returns false and is left to the loop.
func (r *Runner) recoverFailed(ctx context.Context, n *engine.Node, p *Park, cause error) (again bool, err error) {
	if cause == nil || !r.tolerant() {
		return false, nil
	}
	var (
		empty *models.EmptyResponseError
		call  *models.ToolCallError
		usage *models.Usage
		say   string
	)
	switch {
	case errors.As(cause, &call):
		usage = call.Usage
		say = "Your last tool call could not be read, so nothing was run. Make the call again with arguments that are one valid JSON object."
	case errors.As(cause, &empty):
		usage = empty.Usage
		say = nudge
		if empty.LengthCutoff() {
			say = "Your last turn reached the length limit before it gave an answer or a tool call. Think briefly, then reply with one or the other."
		} else if empty.UnparsedToolCall() {
			say = "Your last tool call could not be read, so nothing was run. Make the call again."
		}
	default:
		return false, nil
	}
	if usage != nil {
		p.Spent += spent(usage)
	}
	// The provider needs the turns to alternate, and there is no assistant
	// message to append from a turn that could not be read.
	p.Conversation = append(p.Conversation, models.Message{Role: models.RoleAssistant})
	return true, r.askAgain(ctx, n, p, cause, usage, say)
}

// recoverTurn handles a turn that was read but cannot be acted on. The turn
// is already in the conversation and its cost already counted.
func (r *Runner) recoverTurn(ctx context.Context, n *engine.Node, p *Park, turn models.Turn, specs []models.ToolSpec) (again bool, err error) {
	if !r.tolerant() {
		return false, nil
	}
	if len(turn.ToolCalls) > 0 {
		if !offersFinish(n) {
			return false, nil
		}
		_, _, cause := finishCalled(n, turn.ToolCalls)
		if cause == nil {
			return false, nil
		}
		// Every call needs an answer, or the provider rejects the next
		// request, and none of them ran.
		for _, c := range turn.ToolCalls {
			p.Conversation = append(p.Conversation, models.ToolResult(c, "not run: "+finishAdvice(n)))
		}
		return true, r.strikeTurn(ctx, n, p, cause, nil)
	}

	var cause error
	var say string
	switch {
	case models.ToolCallInText(turn.Content, r.Tools.Rules, specs):
		cause = errors.New("the model wrote a tool call as text instead of making it")
		say = "You wrote a tool call as text, so nothing was run. If you want the tool, call it. Otherwise answer in plain words."
	case turn.FinishReason == "length":
		cause = errors.New("the model was cut off at its length limit before it finished answering")
		say = "Your last answer was cut off at the length limit. Give the whole answer again, shorter."
	case offersFinish(n):
		cause = fmt.Errorf("the model stopped without calling %s to choose a route", finishTool)
		say = "You stopped without choosing how this task ends. " + finishAdvice(n)
	default:
		return false, nil
	}
	return true, r.askAgain(ctx, n, p, fmt.Errorf("agents: node %q: %w", n.ID, cause), nil, say)
}

// refuseUndeclared answers a call to a tool the node does not declare. It
// is reported as a failed call so that a turn of nothing else is a strike.
func (r *Runner) refuseUndeclared(ctx context.Context, n *engine.Node, p *Park, call models.ToolCall) error {
	err := fmt.Errorf("agents: node %q: the model asked for tool %q, which the node does not declare", n.ID, call.Name)
	names := slices.Clone(n.Agent.Tools)
	if offersFinish(n) {
		names = append(names, finishTool)
	}
	p.TurnFailed, p.lastFailure = true, err
	if txErr := r.event(ctx, n, p, eventLine{Event: eventToolFailed, Tool: call.Name, ToolCallID: call.ID, FedBack: true, Error: bounded(err.Error())}); txErr != nil {
		return txErr
	}
	p.Conversation = append(p.Conversation, models.ToolResult(call,
		bounded(fmt.Sprintf("there is no tool named %q, so nothing was run. The tools you have are: %s", call.Name, strings.Join(names, ", ")))))
	return nil
}

func finishAdvice(n *engine.Node) string {
	return fmt.Sprintf("Call %s on its own, as the only call of the turn, with route set to one of: %s.", finishTool, strings.Join(finishRoutes(n), ", "))
}

// askAgain is strikeTurn followed by telling the model what was wrong.
func (r *Runner) askAgain(ctx context.Context, n *engine.Node, p *Park, cause error, usage *models.Usage, say string) error {
	if err := r.strikeTurn(ctx, n, p, cause, usage); err != nil {
		return err
	}
	p.Conversation = append(p.Conversation, models.Message{Role: models.RoleUser, Content: say})
	return nil
}

// strikeTurn counts one mistaken turn and records it, returning the error
// that ends the node when the model has had its last chance.
func (r *Runner) strikeTurn(ctx context.Context, n *engine.Node, p *Park, cause error, usage *models.Usage) error {
	if err := p.strike(n, cause); err != nil {
		return r.failTurn(ctx, n, p, turnFailed{err: err, usage: usage})
	}
	return r.event(ctx, n, p, eventLine{Event: eventTurnFailed, Error: bounded(cause.Error()), Usage: usage, Reprompted: true})
}
