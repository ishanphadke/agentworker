// Package models is the provider layer: one OpenAI-compatible chat
// completions client that Ollama, LocalAI, vLLM, and cloud providers all
// meet agentworker at, per internal/models/README.md.
package models

// chatMessage is one turn in an OpenAI-compatible chat completion request.
type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// chatRequest is the subset of the OpenAI chat completions request body
// this package needs. A model node makes exactly one call and reads the
// whole answer back, so nothing here concerns streaming.
//
// Tools is set through buildToolRequest and never assembled in place: the
// array a request advertises has to pass through permissions.VisibleTools
// first, and tools.go is where that happens.
type chatRequest struct {
	Model          string           `json:"model"`
	Messages       []chatMessage    `json:"messages"`
	Tools          []toolDefinition `json:"tools,omitempty"`
	ResponseFormat *responseFormat  `json:"response_format,omitempty"`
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
func buildRequest(model string, messages []chatMessage, schema map[string]any) chatRequest {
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
func initialMessages(prompt string, inputs map[string]any) []chatMessage {
	if len(inputs) == 0 {
		return []chatMessage{{Role: "user", Content: prompt}}
	}
	return []chatMessage{
		{Role: "user", Content: renderInputs(inputs)},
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
func withSystemPrompt(prompt string, messages []chatMessage) []chatMessage {
	if prompt == "" {
		return messages
	}
	return append([]chatMessage{{Role: "system", Content: prompt}}, messages...)
}
