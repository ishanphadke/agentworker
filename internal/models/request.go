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
type chatRequest struct {
	Model          string          `json:"model"`
	Messages       []chatMessage   `json:"messages"`
	ResponseFormat *responseFormat `json:"response_format,omitempty"`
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
// with. A model node has no Args field the way FunctionNode and ToolNode
// do (see graph.go): its only input is Prompt, sent verbatim as the user
// turn, with no channel substitution.
func initialMessages(prompt string) []chatMessage {
	return []chatMessage{{Role: "user", Content: prompt}}
}
