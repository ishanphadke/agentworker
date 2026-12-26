package models

import (
	"context"
	"errors"
	"fmt"

	"github.com/ishanphadke/agentworker/internal/permissions"
)

// The three roles a conversation with tools uses. A system role is
// deliberately absent: nothing in this package composes one yet, and the
// app-wide system prompt is agentworker-01z's to deliver.
const (
	RoleUser      = "user"
	RoleAssistant = "assistant"
	RoleTool      = "tool"
)

// Turn is one answer from the model: what it said, what it wants run, and
// what the call cost.
//
// Content and ToolCalls are not alternatives, though most servers send one
// or the other. A turn with no tool calls is the model saying it is
// finished, which is the only signal an agent loop has that it may stop
// (see Converse).
//
// Usage is nil when the server reported nothing a budget could count
// against, for the reasons completion gives. A caller with a budget must
// treat that as a failure rather than as a call that cost nothing: a
// budget fed a zero never decrements, and a loop counting down against it
// would never end.
//
// FinishReason is the server's reason for stopping, empty when it gave
// none. It is recorded, not acted on: an answer is read from Content and
// ToolCalls whatever the server says about why it ended.
type Turn struct {
	Content      string
	ToolCalls    []ToolCall
	Usage        *Usage
	FinishReason string
}

// Assistant renders the turn as the message that goes back into the
// conversation before any of its tool results do. The provider requires
// that ordering: a result quotes the id of a call it can only have seen in
// the assistant turn that asked for it.
func (t Turn) Assistant() Message {
	return Message{Role: RoleAssistant, Content: t.Content, ToolCalls: t.ToolCalls}
}

// ToolResult renders what one call produced as the message reporting it
// back, quoting the id the model gave the call so the provider can pair
// the two.
//
// A server that sent no id leaves it empty, which is the same nothing the
// call arrived with rather than an invented handle: see ToolCall.ID.
func ToolResult(call ToolCall, content string) Message {
	return Message{Role: RoleTool, ToolCallID: call.ID, Content: content}
}

// Converse makes one call in an ongoing conversation, offering the model
// the tools it may choose from, and returns what it answered.
//
// It is the agent loop's entry into this package, and the counterpart to
// Run: Run is one call whose answer is a value, this is one call whose
// answer may be a decision to do something first. Everything that makes it
// a loop lives with the caller, which is what keeps this package a
// provider layer: the conversation is passed in and comes back as
// messages, no state is kept between calls, and nothing here dispatches a
// tool or counts a budget.
//
// model is the name the definition wrote, resolved through the Runner's
// alias table exactly as Run resolves a model node's, so a definition
// naming "smart" reaches the same installed model either way.
//
// rules travel with the call rather than being applied to specs first, for
// the reason visibleToolDefinitions gives: this package builds every tools
// array there is, and the permission filter belongs where the array is
// built rather than with a caller who might forget it. This is the only
// exported way to reach that array, so there is no API path that produces
// an unfiltered one.
//
// A caller offering no specs, or one whose every spec a bare deny hides,
// makes a request advertising no tools, and complete then holds the answer
// to the stricter reading: prose is required, and a tool call is not
// something an offer-nothing request may be answered with. That is the
// right outcome either way round. An agent whose tools are all hidden is a
// chat-only agent, and it should be told nothing exists rather than left
// to call something it was never shown.
//
// Every turn is streamed, whether or not a Stream consumer is set. An
// agent's conversation grows with every tool result, and a turn answered
// whole sends nothing until the last token, so a long prompt on a slow
// local model looks exactly like a dead server to any bound on the wait.
// Streamed, the wait for the first token and each gap after it are
// bounded separately (see Timeouts). The usage the agent's budget needs
// is asked for in the stream, and a server that answers whole anyway is
// read whole.
func (r *Runner) Converse(ctx context.Context, model string, conversation []Message, rules permissions.RuleSet, specs []ToolSpec) (Turn, error) {
	if len(conversation) == 0 {
		return Turn{}, errors.New("models: a conversation with no messages has nothing for the model to answer")
	}
	resolved, _ := r.Aliases.Resolve(model)
	req := buildToolRequest(resolved, conversation, rules, specs)
	req.Stream = true
	c, err := r.complete(ctx, req)
	if err != nil {
		return Turn{}, fmt.Errorf("models: %w", err)
	}
	if r.Local != nil {
		typeArguments(c.toolCalls, specs)
	}
	return Turn{Content: c.content, ToolCalls: c.toolCalls, Usage: c.usage, FinishReason: c.finishReason}, nil
}
