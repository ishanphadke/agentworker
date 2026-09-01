package models

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/ishanphadke/agentworker/internal/permissions"
)

// ToolSpec describes one tool to a model: the name it may call, the words
// it chooses by, and the JSON Schema its arguments must satisfy.
//
// It is declared here, on the consuming side, rather than taken from
// internal/tools, so the provider layer stays a provider layer. A native
// tool, an MCP tool and generated code all reach a model through these
// three fields, and none of them drags a handler or a registry in here.
// Whoever wires an agent node up fills these in from wherever its tools
// actually live.
//
// Parameters is why the spike chose native tool calling over structured
// output (internal/models/spike-tool-calling.md): each function carries
// its own schema, so the provider constrains the arguments instead of the
// caller hoping for them. A tool with no arguments may leave it nil, and
// an empty object schema is sent in its place.
type ToolSpec struct {
	Name        string
	Description string
	Parameters  map[string]any
}

// toolDefinition is one entry of the OpenAI-compatible tools array. The
// protocol has one kind of tool, the function, and says so on every entry.
type toolDefinition struct {
	Type     string       `json:"type"`
	Function toolFunction `json:"function"`
}

type toolFunction struct {
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	Parameters  map[string]any `json:"parameters"`
}

// noParameters is the schema sent for a tool that takes no arguments. The
// field is never omitted, because the provider constrains generation
// against it and one given no schema at all is free to invent arguments
// for a call that has none.
func noParameters() map[string]any {
	return map[string]any{
		"type":                 "object",
		"properties":           map[string]any{},
		"additionalProperties": false,
	}
}

// buildToolRequest assembles the request body for one call that offers the
// model a set of tools. It is buildRequest plus the tools array, and it
// asks for no response_format: a tool call comes back in its own field,
// and constraining the text to a schema at the same time would be asking
// the model for two answers to one turn.
//
// rules is what the agent may do, and it is a parameter rather than
// something the caller pre-applies, for the reason visibleToolDefinitions
// gives.
func buildToolRequest(model string, messages []Message, rules permissions.RuleSet, specs []ToolSpec) chatRequest {
	req := buildRequest(model, messages, nil)
	req.Tools = visibleToolDefinitions(rules, specs)
	return req
}

// visibleToolDefinitions builds the tools array a request advertises, in
// the order the specs were given, leaving out every tool a bare deny rule
// hides.
//
// The filter belongs here rather than to the caller because this is the
// only place a tools array is built, and a caller who forgot it would tell
// the model about a tool it must never learn exists. That is the contract
// internal/permissions/README.md states and internal/models/README.md
// restates: build the advertised list through permissions.VisibleTools,
// never from a registry directly. The two deny forms differ, and the
// difference is the whole point.
//
//   - A bare deny hides its tool: the model is never told it exists.
//   - A scoped deny hides nothing: the tool stays visible and a matching
//     call is blocked at evaluation.
//
// Nil comes back when nothing is left to offer, so the request omits the
// tools array rather than sending an empty one for a server to reject.
func visibleToolDefinitions(rules permissions.RuleSet, specs []ToolSpec) []toolDefinition {
	if len(specs) == 0 {
		return nil
	}

	names := make([]string, 0, len(specs))
	for _, spec := range specs {
		names = append(names, spec.Name)
	}
	visible := make(map[string]bool, len(specs))
	for _, name := range permissions.VisibleTools(rules, names) {
		visible[name] = true
	}

	defs := make([]toolDefinition, 0, len(specs))
	for _, spec := range specs {
		if !visible[spec.Name] {
			continue
		}
		params := spec.Parameters
		if params == nil {
			params = noParameters()
		}
		defs = append(defs, toolDefinition{
			Type: "function",
			Function: toolFunction{
				Name:        spec.Name,
				Description: spec.Description,
				Parameters:  params,
			},
		})
	}
	if len(defs) == 0 {
		return nil
	}
	return defs
}

// ToolCall is one call a model asked for. Arguments arrive decoded,
// because the dispatch side takes resolved values (internal/tools' Call)
// and what a model sends is text until something parses it.
//
// ID is the provider's handle for the call, which a later turn quotes back
// when it reports the result. Not every OpenAI-compatible server sends
// one, so it may be empty.
type ToolCall struct {
	ID        string
	Name      string
	Arguments map[string]any
}

// MarshalJSON writes a ToolCall in the shape the protocol defines, which
// is the shape it arrived in: arguments as a JSON string holding JSON,
// under a function object tagged with the one tool type there is.
//
// A ToolCall is encoded for two errands and both want this form. An
// assistant turn replayed into the next request has to carry the calls
// back exactly as the server sent them, and an agent loop parked
// mid-conversation stores that same turn. One encoding for both means a
// conversation that survived a park is the conversation the provider
// already accepted, rather than a second rendering that has to be kept in
// step with the first.
//
// Arguments that will not encode fail here rather than silently becoming
// a call with none.
func (c ToolCall) MarshalJSON() ([]byte, error) {
	args := []byte("{}")
	if c.Arguments != nil {
		encoded, err := json.Marshal(c.Arguments)
		if err != nil {
			return nil, fmt.Errorf("encoding the arguments of tool call %q: %w", c.Name, err)
		}
		args = encoded
	}
	quoted, err := json.Marshal(string(args))
	if err != nil {
		return nil, fmt.Errorf("encoding the arguments of tool call %q: %w", c.Name, err)
	}

	var env toolCallEnvelope
	env.ID = c.ID
	env.Type = "function"
	env.Function.Name = c.Name
	env.Function.Arguments = quoted
	return json.Marshal(env)
}

// UnmarshalJSON reads back what MarshalJSON wrote, and anything else in
// the same wire shape, through decodeArguments: the string-holding-JSON
// form and the bare-object form providers differ on are both read, for
// the reason decodeArguments gives.
//
// A call naming no tool is left to parseToolCalls to reject, which is
// where the index and the surrounding response are known and the error
// can say which call was wrong.
func (c *ToolCall) UnmarshalJSON(data []byte) error {
	var env toolCallEnvelope
	if err := json.Unmarshal(data, &env); err != nil {
		return err
	}
	args, err := decodeArguments(env.Function.Arguments)
	if err != nil {
		return err
	}
	c.ID, c.Name, c.Arguments = env.ID, env.Function.Name, args
	return nil
}

// toolCallEnvelope is one tool call as it arrives on the wire, and the
// one it goes back out in: see ToolCall.MarshalJSON.
type toolCallEnvelope struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	} `json:"function"`
}

// parseToolCalls decodes the tool calls off one response message.
//
// Every call the message carries comes back, including the second and
// later ones a server may send for a turn. What to do with more than one
// belongs to whoever dispatches them, and the spike measured none of it
// (internal/models/spike-tool-calling.md's limits), so nothing is dropped
// here on that account.
//
// A call naming no tool, or carrying arguments that are not a JSON object,
// fails rather than coming back half-read. A dispatcher handed one would
// ask internal/permissions about a tool with no name, or run a handler on
// arguments the model never gave.
func parseToolCalls(raw []toolCallEnvelope) ([]ToolCall, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	calls := make([]ToolCall, 0, len(raw))
	for i, rc := range raw {
		if rc.Function.Name == "" {
			return nil, fmt.Errorf("tool call %d names no tool", i)
		}
		args, err := decodeArguments(rc.Function.Arguments)
		if err != nil {
			return nil, fmt.Errorf("tool call %d (%s): %w", i, rc.Function.Name, err)
		}
		calls = append(calls, ToolCall{ID: rc.ID, Name: rc.Function.Name, Arguments: args})
	}
	return calls, nil
}

// decodeArguments reads one call's arguments into the values a handler
// takes. The OpenAI shape carries them as a JSON string holding JSON, and
// some servers send the object directly. Both are read, because a provider
// difference is configuration rather than a second protocol (README.md),
// and probe.go met both against local servers.
//
// A call with nothing to pass yields an empty map rather than nil, so a
// dispatcher never has to tell "no arguments" from "not parsed yet".
func decodeArguments(raw json.RawMessage) (map[string]any, error) {
	text := strings.TrimSpace(string(raw))
	if text == "" || text == "null" {
		return map[string]any{}, nil
	}

	var asString string
	if err := json.Unmarshal(raw, &asString); err == nil {
		text = strings.TrimSpace(asString)
		if text == "" {
			return map[string]any{}, nil
		}
	}

	var args map[string]any
	if err := json.Unmarshal([]byte(text), &args); err != nil {
		return nil, fmt.Errorf("arguments are not a JSON object: %w", err)
	}
	if args == nil {
		return map[string]any{}, nil
	}
	return args, nil
}
