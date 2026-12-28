// Package models is the provider layer: one OpenAI-compatible chat
// completions client that Ollama, LocalAI, vLLM, and cloud providers all
// meet agentworker at, per internal/models/README.md.
package models

// Message is one turn in an OpenAI-compatible chat completion request.
//
// It is exported because a conversation is not this package's to keep. A
// model node makes one call and forgets it, but an agent loop's whole
// state is the conversation, and that has to travel: engine.Runner
// forbids holding a call in flight in memory, so a loop parked on a
// permission ask carries its conversation across the wait as bytes. The
// JSON tags are the wire format for both errands, since the request body
// is the one encoding this package already has to be right about.
//
// Role is "user", "assistant" or "tool", which RoleUser, RoleAssistant
// and RoleTool name.
//
// ToolCalls belongs to an assistant turn and holds the calls the model
// asked for. It has to be sent back verbatim, because the next turn's
// tool results quote its ids, and a provider handed results for calls it
// was never shown rejects the request.
//
// ToolCallID belongs to a tool turn and names which of those calls this
// message reports the result of. See ToolResult.
type Message struct {
	Role       string     `json:"role"`
	Content    string     `json:"content"`
	ToolCalls  []ToolCall `json:"tool_calls,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
}

// chatRequest is the subset of the OpenAI chat completions request body
// this package needs.
//
// Tools is set through buildToolRequest and never assembled in place: the
// array a request advertises has to pass through permissions.VisibleTools
// first, and tools.go is where that happens.
//
// Stream and StreamOptions are not set by either builder. Whether the
// answer arrives whole or in chunks is the transport's business and the
// caller's, not the graph's, so they are set on the request a builder
// already finished: Converse sets Stream on every agent turn, and
// Runner.complete sets it when a Runner carries a consumer to stream to
// and adds StreamOptions to any streamed request. Both carry omitempty,
// so a model node's request with no consumer encodes to the bytes it
// encoded to before streaming existed: false and nil are omitted, and
// appending the fields after ResponseFormat leaves the order of the rest
// alone.
type chatRequest struct {
	Model          string           `json:"model"`
	Messages       []Message        `json:"messages"`
	Tools          []toolDefinition `json:"tools,omitempty"`
	ResponseFormat *responseFormat  `json:"response_format,omitempty"`
	Stream         bool             `json:"stream,omitempty"`
	StreamOptions  *streamOptions   `json:"stream_options,omitempty"`

	// Set only by a Local profile (see Local.pin), and omitted otherwise.
	Temperature *float64 `json:"temperature,omitempty"`
	Seed        *int     `json:"seed,omitempty"`
	MaxTokens   int      `json:"max_tokens,omitempty"`
}

// streamOptions asks for what a streamed answer otherwise leaves out.
//
// include_usage is the only member because usage is the only thing the
// two transports would otherwise disagree about: a whole response carries
// a usage object, and a streamed one carries none unless it is asked for.
// A caller counting a budget against Usage has to get the same number
// either way, so the streaming path always asks. A server that ignores
// the option answers with no usage at all, which completion already
// reads as a server that does not count.
type streamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

// responseFormat asks the server to constrain generation to a JSON schema.
// This is the mechanism ModelNode.OutputSchema depends on for a route label
// to come back as one of its declared enum values (see
// internal/engine/graph.go's ModelNode doc comment).
type responseFormat struct {
	Type       string           `json:"type"`
	JSONSchema jsonSchemaFormat `json:"json_schema"`
}

type jsonSchemaFormat struct {
	Name   string         `json:"name"`
	Strict bool           `json:"strict"`
	Schema map[string]any `json:"schema"`
}

// buildRequest assembles the request body for one call. schema may be nil,
// which happens for a model node that declares no routes and so was not
// required to declare output_schema either (internal/engine/validate.go
// only requires one when the other is present); the request then asks for
// a plain, unconstrained completion.
func buildRequest(model string, messages []Message, schema map[string]any) chatRequest {
	req := chatRequest{Model: model, Messages: messages}
	if schema != nil {
		req.ResponseFormat = &responseFormat{
			Type: "json_schema",
			JSONSchema: jsonSchemaFormat{
				Name:   "output",
				Strict: true,
				Schema: schema,
			},
		}
	}
	return req
}

// initialMessages builds the one-shot conversation a model node starts
// with: the values its inputs name, then the prompt, each as its own user
// turn. The prompt is sent verbatim and nothing is substituted into it,
// for the reasons inputs.go gives.
//
// The instruction comes last so a channel's contents cannot trail it with
// instructions of their own. A node that declares no inputs sends the
// prompt alone, exactly as before.
//
// values arrives already rendered, from renderInputs, rather than as the
// map it came from. Rendering is where the size limit is enforced and
// enforcing it means being able to fail, and this stays a builder that
// cannot: a request either gets built or was never going to be.
func initialMessages(prompt, values string) []Message {
	if values == "" {
		return []Message{{Role: "user", Content: prompt}}
	}
	return []Message{
		{Role: "user", Content: values},
		{Role: "user", Content: prompt},
	}
}

// withSystemPrompt puts the app-wide system prompt ahead of the
// conversation as its system turn, leaving the user turns and their
// order exactly as initialMessages built them.
//
// It is a step of its own because the prompt does not come from the
// graph. The runner reads it from the memory store on the config path,
// which is what keeps the data path free of instructions: a channel's
// contents arrive as a user turn labelled data, and installation-wide
// instructions arrive here. An empty prompt adds nothing, so an
// installation with none sends the request it sent before.
func withSystemPrompt(prompt string, messages []Message) []Message {
	if prompt == "" {
		return messages
	}
	return append([]Message{{Role: "system", Content: prompt}}, messages...)
}
