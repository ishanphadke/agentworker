package models

import (
	"encoding/json"
	"fmt"
	"sort"
	"unicode/utf8"
)

// chatResponse is the subset of the OpenAI chat completions response body
// this package reads.
//
// Its parts are named types rather than anonymous ones so a streamed
// answer can be assembled into the same value a whole one decodes into
// (stream.go). The JSON is unchanged by that: same fields, same tags,
// same nesting. Sharing the value is what makes the two transports share
// content, reply and the usage rule below them, rather than each growing
// its own reading of the same envelope.
type chatResponse struct {
	Choices []chatChoice   `json:"choices"`
	Usage   *Usage         `json:"usage"`
	Error   *responseError `json:"error"`
}

// FinishReason is why the server stopped generating. It is read for what
// an answer that came back empty can say about itself (see
// EmptyResponseError) and for the agent loop's transcript, never to decide
// whether an answer that has content is one.
type chatChoice struct {
	Message      chatMessage `json:"message"`
	FinishReason string      `json:"finish_reason"`
}

// Reasoning and ReasoningContent are the two names OpenAI-compatible
// servers use for a reasoning model's thinking: Ollama sends "reasoning"
// and vLLM and DeepSeek send "reasoning_content". Both are decoded and
// neither is ever part of the answer. They are read only to say what a
// response held when it held no answer.
type chatMessage struct {
	Content          string             `json:"content"`
	Refusal          string             `json:"refusal"`
	ToolCalls        []toolCallEnvelope `json:"tool_calls"`
	Reasoning        string             `json:"reasoning"`
	ReasoningContent string             `json:"reasoning_content"`
}

// EmptyResponseError reports that a response carried no content and no
// tool call, with what it did carry instead, so a failure says which of
// the usual shapes it was:
//
//   - A reasoning model spent its turn thinking and stopped: FinishReason
//     is "stop" and ReasoningChars is not zero.
//   - The server cut the answer off at its length limit: FinishReason is
//     "length".
//   - The model emitted a tool call the server could not parse into one:
//     FinishReason is "tool_calls" with no call beside it.
//
// The counts are characters rather than bytes, since that is what a person
// comparing them against a model's output would count. Usage is what the
// server said the empty turn cost, under the rule completion.usage follows,
// because a reasoning-only turn can cost thousands of tokens and a caller
// with a budget still has to count them.
type EmptyResponseError struct {
	FinishReason   string
	ContentChars   int
	ReasoningChars int
	Usage          *Usage
}

func (e *EmptyResponseError) Error() string {
	reason := "finish_reason not reported"
	if e.FinishReason != "" {
		reason = "finish_reason=" + e.FinishReason
	}
	return fmt.Sprintf("response has empty content (%s, %d content chars, %d reasoning chars)", reason, e.ContentChars, e.ReasoningChars)
}

// LengthCutoff reports whether the server stopped the turn at its length
// limit, which a second attempt at the same request would hit again.
func (e *EmptyResponseError) LengthCutoff() bool { return e.FinishReason == "length" }

// UnparsedToolCall reports whether the response said it stopped to make a
// tool call and carried none, which is a parsing failure between the model
// and the server rather than anything the model can be asked to fix.
// "function_call" is the older spelling of the same reason.
func (e *EmptyResponseError) UnparsedToolCall() bool {
	return e.FinishReason == "tool_calls" || e.FinishReason == "function_call"
}

// ThoughtOnly reports whether the model ended its turn normally having
// only reasoned. Some local reasoning models end a turn that way, and it
// is the one empty shape that asking again can fix.
func (e *EmptyResponseError) ThoughtOnly() bool {
	return e.FinishReason == "stop" && e.ReasoningChars > 0
}

// emptyResponse describes the first choice of r, which content and reply
// have both just found empty.
func (r chatResponse) emptyResponse() *EmptyResponseError {
	c := r.Choices[0]
	reasoning := c.Message.Reasoning
	if reasoning == "" {
		reasoning = c.Message.ReasoningContent
	}
	return &EmptyResponseError{
		FinishReason:   c.FinishReason,
		ContentChars:   utf8.RuneCountInString(c.Message.Content),
		ReasoningChars: utf8.RuneCountInString(reasoning),
		Usage:          counted(r.Usage),
	}
}

// finishReason is the first choice's reason for stopping, or empty for an
// envelope with no choices.
func (r chatResponse) finishReason() string {
	if len(r.Choices) == 0 {
		return ""
	}
	return r.Choices[0].FinishReason
}

type responseError struct {
	Message string `json:"message"`
	Type    string `json:"type"`
}

// Usage is what a server reported one completion cost, in the
// OpenAI-compatible shape. It exists for the agent loop, which counts each
// call against AgentNode.Budget.Tokens and fails the node when the budget
// is spent (internal/engine/DESIGN.md section 7), and the accumulating is
// the loop's to do: a model node makes one call and carries no budget.
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// completion is one round trip's answer: the assistant's raw content and
// what the server said it cost.
//
// usage is nil when the server reported nothing a budget could be counted
// against: no usage object at all, or one with every count at zero, which
// is a server that does not count tokens saying so in a different way. An
// OpenAI-compatible server is not required to send usage, and a budget
// fed a zero in place of a measurement never decrements, so the absence is
// kept distinct from a count rather than defaulted to one, and a budgeted
// caller that meets nil must fail the call rather than count zero. Ollama
// sends usage on every non-streaming chat completion (its openai package
// fills prompt_tokens and completion_tokens from the prompt_eval_count and
// eval_count metrics), so against Ollama nil is an anomaly rather than the
// ordinary case.
//
// toolCalls are the calls the model asked for, and are empty on every
// request that offered it no tools. A model node offers none, so the
// field is the agent loop's to read: it is what the loop dispatches and
// then feeds back.
//
// finishReason is the server's reason for stopping, empty when it gave
// none, carried for the agent loop's transcript.
type completion struct {
	content      string
	usage        *Usage
	toolCalls    []ToolCall
	finishReason string
}

// counted applies completion's usage rule: a usage object with every count
// at zero is a server that does not count, and reads as no usage at all.
func counted(u *Usage) *Usage {
	if u == nil || *u == (Usage{}) {
		return nil
	}
	return u
}

// content pulls the assistant's raw text out of an envelope, or explains
// why there isn't any. These are protocol-level problems distinct from the
// content failing to match the schema, so callers treat them as immediate
// failures rather than something a repair re-prompt could fix.
//
// Text is the whole answer here, so a response carrying tool calls and no
// text is still an empty one. reply is what a caller offering tools reads
// instead.
func (r chatResponse) content() (string, error) {
	if r.Error != nil {
		return "", fmt.Errorf("server returned an error (%s): %s", r.Error.Type, r.Error.Message)
	}
	if len(r.Choices) == 0 {
		return "", fmt.Errorf("response has no choices")
	}
	msg := r.Choices[0].Message
	if msg.Refusal != "" {
		return "", fmt.Errorf("model refused: %s", msg.Refusal)
	}
	if msg.Content == "" {
		return "", r.emptyResponse()
	}
	return msg.Content, nil
}

// reply reads what the assistant answered with: its text, the tool calls
// it asked for, or the reason there is neither.
//
// A model that chooses a tool usually sends no text at all, so emptiness
// is only a failure when nothing was asked for either. That is the one
// way this differs from content, and it is why a response is read through
// exactly one of the two rather than both.
func (r chatResponse) reply() (string, []ToolCall, error) {
	if r.Error != nil {
		err := fmt.Errorf("server returned an error (%s): %s", r.Error.Type, r.Error.Message)
		if unreadableToolCall(r.Error.Message) {
			return "", nil, &ToolCallError{Err: err, Usage: counted(r.Usage)}
		}
		return "", nil, err
	}
	if len(r.Choices) == 0 {
		return "", nil, fmt.Errorf("response has no choices")
	}
	msg := r.Choices[0].Message
	if msg.Refusal != "" {
		return "", nil, fmt.Errorf("model refused: %s", msg.Refusal)
	}
	calls, err := parseToolCalls(msg.ToolCalls)
	if err != nil {
		return "", nil, &ToolCallError{Err: err, Usage: counted(r.Usage)}
	}
	if len(calls) == 0 && msg.Content == "" {
		return "", nil, r.emptyResponse()
	}
	return msg.Content, calls, nil
}

// decodeOutput parses one attempt's content as a JSON object. A malformed
// response is exactly the case the repair loop exists for, so the error
// this returns is meant to be read back to the model as-is.
func decodeOutput(content string) (map[string]any, error) {
	var values map[string]any
	if err := json.Unmarshal([]byte(content), &values); err != nil {
		// A local model often wraps a good answer in a code fence, which is
		// not worth a repair attempt. The error reported is the original's.
		if json.Unmarshal([]byte(unwrapJSON(content)), &values) != nil {
			return nil, fmt.Errorf("response is not a valid JSON object: %w", err)
		}
	}
	// A bare null unmarshals into a map without complaint, leaving it nil.
	// Every field then reads as absent rather than wrong, which is how a
	// response carrying nothing at all would otherwise be taken for one
	// that simply set no fields.
	if values == nil {
		return nil, fmt.Errorf("response is not a valid JSON object: got null")
	}
	return values, nil
}

// checkRequired reports the first property output_schema lists in required
// that the response left out or set to null.
//
// extractRoute already insists on the route property, and a field a code
// node reads next deserves the same treatment: the seam this package sits
// on exists so a function node never receives prose, and a channel that was
// never written reads downstream as a zero value indistinguishable from the
// model having answered with one. Constrained decoding is supposed to make
// this impossible, which is exactly the assumption repair.go was written
// not to trust.
//
// An explicit null is the same failure with the key named. No channel type
// has a null to hold (engine.NewState seeds each one with a zero value so a
// reader never meets nil), so a nil written through would be the next
// reader's to fail on, under that reader's name, after this node was
// reported as having succeeded and with the repair loop never having had a
// turn.
func checkRequired(schema map[string]any, values map[string]any) error {
	required, _ := schema["required"].([]any)
	for _, raw := range required {
		name, isString := raw.(string)
		if !isString {
			continue
		}
		v, present := values[name]
		if !present {
			return fmt.Errorf("response is missing required field %q", name)
		}
		if v == nil {
			return fmt.Errorf("response set required field %q to null, which is not a value", name)
		}
	}
	return nil
}

// routeProperty finds which property in schema carries the route label, by
// matching its declared enum against routes. graph.go's ModelNode doc
// comment and validate.go's model-node validation establish the contract
// that a route label must come from a declared enum; this is what finds
// which property that is, since the schema is free-form JSON Schema and the
// property is not required to be named any particular thing (the samples in
// testdata/workflows/valid use "risk_level", not "route").
//
// ok is false when routes has zero or one label, since neither needs a
// schema property to pick from: a node with one way out may leave its
// route unstated (see Result.Route's doc comment), and a node with none
// emits no label at all.
func routeProperty(schema map[string]any, routes []string) (name string, ok bool, err error) {
	if len(routes) <= 1 {
		return "", false, nil
	}

	props, _ := schema["properties"].(map[string]any)
	want := sortedCopy(routes)

	var matches []string
	for prop, raw := range props {
		def, isObj := raw.(map[string]any)
		if !isObj {
			continue
		}
		enumRaw, hasEnum := def["enum"].([]any)
		if !hasEnum {
			continue
		}
		got := make([]string, 0, len(enumRaw))
		for _, e := range enumRaw {
			s, isString := e.(string)
			if !isString {
				got = nil
				break
			}
			got = append(got, s)
		}
		if got == nil || !equalSorted(sortedCopy(got), want) {
			continue
		}
		matches = append(matches, prop)
	}

	switch len(matches) {
	case 0:
		return "", false, fmt.Errorf("output_schema has no property whose enum matches the declared routes %v", routes)
	case 1:
		return matches[0], true, nil
	default:
		sort.Strings(matches)
		return "", false, fmt.Errorf("output_schema properties %v all declare an enum matching the declared routes %v, and it is ambiguous which one is the route label", matches, routes)
	}
}

// extractRoute reads the route label out of a parsed response, given which
// property (if any) carries it. A value present but outside the declared
// enum is treated the same as a missing one: both are the model failing to
// honor the schema, which is what the repair loop re-prompts for.
func extractRoute(values map[string]any, routeProp string, routes []string) (string, error) {
	if routeProp == "" {
		if len(routes) == 1 {
			return routes[0], nil
		}
		return "", nil
	}

	raw, present := values[routeProp]
	if !present {
		return "", fmt.Errorf("response is missing required field %q", routeProp)
	}
	s, isString := raw.(string)
	if !isString {
		return "", fmt.Errorf("field %q must be a string, got %T", routeProp, raw)
	}
	for _, r := range routes {
		if s == r {
			return s, nil
		}
	}
	return "", fmt.Errorf("field %q was %q, which is not one of the declared routes %v", routeProp, s, routes)
}

// buildWrites turns a parsed response into channel writes, keyed by
// channel. The node's outputs map is the only source of them: it says
// which channel each schema property's value belongs in, and a property
// it does not name is not written. That includes whichever property
// carries the route label, which selects an edge whether or not it is
// also stored; contract-review.yaml's assess node maps its risk_level so
// a later node can read it back, and nothing here has to know that.
//
// A property the response left out, or set to null, produces no write at
// all. output_schema already draws the line: repair.go re-prompts for a
// missing or null required one (see checkRequired), and an optional one the
// model omitted is the model declining to answer, which leaves a replace
// channel holding what it held before. An explicit null on an optional one
// is the same declining with the key named, which is how a constrained
// decoder tends to spell a field it has nothing for, and no channel type
// has a null to hold: written through, the nil would fail at the next
// reader under that reader's name.
//
// Two properties cannot name one channel, because writes are keyed by
// channel and Go's map iteration order would pick the winner. validate.go
// rejects that at load rather than leaving it to be discovered here.
func buildWrites(outputs map[string]string, values map[string]any) map[string]any {
	if len(outputs) == 0 {
		return nil
	}

	writes := make(map[string]any, len(outputs))
	for prop, channel := range outputs {
		if v, ok := values[prop]; ok && v != nil {
			writes[channel] = v
		}
	}
	if len(writes) == 0 {
		return nil
	}
	return writes
}

func sortedCopy(in []string) []string {
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}

func equalSorted(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
