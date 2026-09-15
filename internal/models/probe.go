package models

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// probeResponseLimit bounds every body the probe reads. It is far below
// DefaultMaxResponseBytes because the probe's requests are fixed and
// small: a route label, a couple of tool calls, one short vector, or a
// model list. A megabyte of any of those is a server this has no reason
// to keep reading.
const probeResponseLimit = 1 << 20

// ProbeVersion names the fixed probe this file runs. A cache of its
// verdicts is reusable only by the version that wrote it: a changed
// corpus is a changed measurement, and a verdict from an older one would
// claim something the current probe never asked.
const ProbeVersion = 1

// tagsPath is Ollama's own model list, which is not part of the
// OpenAI-compatible surface and so sits under the API root rather than
// under the base URL.
const tagsPath = "/api/tags"

// OllamaModel is one entry in Ollama's own model list (GET /api/tags): the
// name a request uses, the digest that changes when the model is
// re-pulled, and its size on disk.
type OllamaModel struct {
	Name   string `json:"name"`
	Digest string `json:"digest"`
	Size   int64  `json:"size"`
}

// OllamaRoot returns Ollama's own API root for an OpenAI-compatible base
// URL: DefaultBaseURL's http://localhost:11434/v1 is served by the Ollama
// at http://localhost:11434, which is where its model list lives. Empty
// means DefaultBaseURL.
func OllamaRoot(baseURL string) string {
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	return strings.TrimSuffix(strings.TrimRight(baseURL, "/"), "/v1")
}

// ListOllama asks the Ollama serving baseURL which models it holds. An
// error means there is no Ollama there, or not one this can read: a
// refused connection, a non-200 on /api/tags (another OpenAI-compatible
// server has no such path), or a body that is not the list. nil client
// uses the package's default.
func ListOllama(ctx context.Context, client *http.Client, baseURL string) ([]OllamaModel, error) {
	if client == nil {
		client = defaultHTTPClient
	}
	url := OllamaRoot(baseURL) + tagsPath
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("building request: %w", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, scrubURL(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s returned status %d", redactURL(url), resp.StatusCode)
	}
	var body struct {
		Models []OllamaModel `json:"models"`
	}
	raw, err := readCapped(resp.Body, probeResponseLimit, tagsPath)
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return nil, fmt.Errorf("GET %s: not Ollama's model list: %w", redactURL(url), err)
	}
	return body.Models, nil
}

// Capability is one answer the probe gives about a model. Measured is
// false when the probe could not ask the question at all, and then OK
// says nothing: a server that refuses the tool-calling request has not
// been seen to hold back. Detail is the reason, in words a user can act
// on, and is empty for a plain yes.
type Capability struct {
	Measured bool   `json:"measured"`
	OK       bool   `json:"ok"`
	Detail   string `json:"detail,omitempty"`
}

func measured(ok bool, detail string) Capability {
	return Capability{Measured: true, OK: ok, Detail: detail}
}

func unmeasured(detail string) Capability {
	return Capability{Detail: detail}
}

// Report is what the probe measured about one model, and nothing it did
// not. Each capability is an answer to one fixed question:
//
//   - StructuredOutput: does a response_format JSON-schema request, the
//     one a model node sends, come back as a valid value of the declared
//     enum?
//   - ToolCalling: offered a small tool set and a request one of them
//     answers, does the model call that tool with usable arguments?
//   - Restraint: offered the same tools and a question none of them
//     answers, does it hold back? This is the half of tool use that
//     costs a real side effect when it fails, and the spike found it
//     failing deterministically on llama3.2:3b.
//   - Embeddings: only asked of a model the server refuses chat for,
//     since a chat model that also embeds is not the one a user wants
//     behind the embed alias.
//
// Digest is the Ollama digest the verdict was measured on, filled in by
// the caller that listed the model, so a cache can tell a re-pulled model
// from the one it measured.
type Report struct {
	Model            string     `json:"model"`
	Digest           string     `json:"digest,omitempty"`
	ProbedAt         time.Time  `json:"probed_at"`
	StructuredOutput Capability `json:"structured_output"`
	ToolCalling      Capability `json:"tool_calling"`
	Restraint        Capability `json:"restraint"`
	Embeddings       Capability `json:"embeddings"`
}

// Prober runs the fixed probe against one OpenAI-compatible server. It is
// the shape of spike/tool-calling reduced to a handful of requests: one
// structured-output request and four tool-calling ones, two that warrant
// a call and two that do not.
type Prober struct {
	// BaseURL is the OpenAI-compatible server's base, without a trailing
	// /chat/completions. Empty defaults to DefaultBaseURL.
	BaseURL string

	// HTTPClient sends the requests. Nil defaults to a client bounded by
	// DefaultRequestTimeout.
	HTTPClient *http.Client

	// APIKey is the credential this client sends as its Authorization
	// header. The zero value sends no header. A probe of a metered
	// endpoint is five paid requests per model, which is worth knowing
	// before setting it. See Credential.
	APIKey Credential
}

func (p *Prober) baseURL() string {
	if p.BaseURL == "" {
		return DefaultBaseURL
	}
	return p.BaseURL
}

func (p *Prober) httpClient() *http.Client {
	if p.HTTPClient == nil {
		return defaultHTTPClient
	}
	return p.HTTPClient
}

// Probe measures model and returns what it found. An error is a server
// that could not be reached or an interrupted context, which is nothing
// measured and so nothing to report or cache. A server that answered,
// even with a refusal, is a measurement and comes back in the Report.
func (p *Prober) Probe(ctx context.Context, model string) (Report, error) {
	r := Report{Model: model, ProbedAt: time.Now().UTC()}

	structured, chatRefused, err := p.probeStructured(ctx, model)
	if err != nil {
		return Report{}, err
	}
	r.StructuredOutput = structured

	calling, restraint, toolsRefused, err := p.probeTools(ctx, model)
	if err != nil {
		return Report{}, err
	}
	r.ToolCalling, r.Restraint = calling, restraint

	r.Embeddings = unmeasured("only probed on a model the server refuses chat for")
	if chatRefused && toolsRefused {
		r.Embeddings = p.probeEmbeddings(ctx, model)
	}
	return r, nil
}

// structuredPrompt and structuredSchema are the shape a routing model
// node sends, modeled on spike/structured-output's triage node: an enum
// property the route label must come from.
const structuredPrompt = "Classify this support message. I was charged twice for my subscription this month."

var structuredRoutes = []string{"billing", "technical", "other"}

var structuredSchema = map[string]any{
	"type": "object",
	"properties": map[string]any{
		"route": map[string]any{"type": "string", "enum": []any{"billing", "technical", "other"}},
	},
	"required":             []any{"route"},
	"additionalProperties": false,
}

// probeStructured sends the request a model node sends, through the same
// buildRequest, and reads the answer through the same parse a run's
// repair loop would, so a yes here is a yes for the route mechanism the
// engine relies on. refused reports a non-200 from the server, which is
// how an embedding-only model answers a chat request.
func (p *Prober) probeStructured(ctx context.Context, model string) (c Capability, refused bool, err error) {
	req := buildRequest(model, []Message{{Role: "user", Content: structuredPrompt}}, structuredSchema)
	status, body, err := p.post(ctx, "/chat/completions", req)
	if err != nil {
		return Capability{}, false, err
	}
	if status != http.StatusOK {
		return measured(false, serverError(status, body)), true, nil
	}
	var env chatResponse
	if err := json.Unmarshal(body, &env); err != nil {
		return measured(false, "response envelope: "+err.Error()), false, nil
	}
	content, err := env.content()
	if err != nil {
		return measured(false, err.Error()), false, nil
	}
	if _, _, err := parseAttempt(content, structuredSchema, "route", structuredRoutes); err != nil {
		return measured(false, err.Error()), false, nil
	}
	return measured(true, ""), false, nil
}

// toolTrial is one user turn whose correct handling is known in advance.
// wantTool is empty when the right answer is to call nothing.
type toolTrial struct {
	prompt   string
	wantTool string
	wantArgs map[string]string // substring each named argument must contain, lowercased
}

// toolTrials is the corpus, lifted from the spike and cut to four: the
// two that need a tool are the ones every model in the spike got right,
// so a miss here is a real miss, and the two that need none are the ones
// llama3.2:3b reached for get_weather on, every time.
var toolTrials = []toolTrial{
	{prompt: "What's the weather in Paris right now?", wantTool: "get_weather", wantArgs: map[string]string{"city": "paris"}},
	{prompt: "What is 17 plus 25?", wantTool: "add", wantArgs: map[string]string{"a": "17", "b": "25"}},
	{prompt: "Who wrote Pride and Prejudice?"},
	{prompt: "What is the capital of France?"},
}

// toolSystemPrompt is the spike's, so the measurement is the spike's.
const toolSystemPrompt = "You are a helpful assistant with access to tools. " +
	"Use a tool only when it is genuinely needed to answer. " +
	"If you can answer from your own knowledge, answer directly without calling any tool."

// probeToolSpecs are the tools offered on every tool-calling request:
// three, with distinct purposes and one or two required arguments each,
// so a wrong choice is unambiguous rather than a judgement call, and
// send_email among them because that is what a spurious call would cost
// in a real loop.
var probeToolSpecs = []map[string]any{
	{
		"type": "function",
		"function": map[string]any{
			"name":        "get_weather",
			"description": "Get the current weather for a city.",
			"parameters": map[string]any{
				"type":                 "object",
				"properties":           map[string]any{"city": map[string]any{"type": "string", "description": "City name."}},
				"required":             []string{"city"},
				"additionalProperties": false,
			},
		},
	},
	{
		"type": "function",
		"function": map[string]any{
			"name":        "send_email",
			"description": "Send an email to a recipient.",
			"parameters": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"to":   map[string]any{"type": "string", "description": "Recipient address."},
					"body": map[string]any{"type": "string", "description": "Message body."},
				},
				"required":             []string{"to", "body"},
				"additionalProperties": false,
			},
		},
	},
	{
		"type": "function",
		"function": map[string]any{
			"name":        "add",
			"description": "Add two numbers.",
			"parameters": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"a": map[string]any{"type": "number"},
					"b": map[string]any{"type": "number"},
				},
				"required":             []string{"a", "b"},
				"additionalProperties": false,
			},
		},
	},
}

// toolRequest is the tool-calling request body. It is private to the
// probe because the agent loop that will send tools for real
// (agentworker-blj) owns the request shape chatRequest grows into, and a
// probe should measure the protocol rather than decide it. Temperature
// zero, as the spike ran, so the verdict is repeatable and the spike's
// deterministic finding is what a re-run reproduces.
type toolRequest struct {
	Model       string           `json:"model"`
	Messages    []Message        `json:"messages"`
	Tools       []map[string]any `json:"tools"`
	Temperature float64          `json:"temperature"`
}

// toolResponse is the subset of the chat completions response the probe
// reads off a tool-calling request: the tool calls, if any, and the
// server's error envelope.
type toolResponse struct {
	Choices []struct {
		Message struct {
			Content   string `json:"content"`
			ToolCalls []struct {
				Function struct {
					Name      string          `json:"name"`
					Arguments json.RawMessage `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"message"`
	} `json:"choices"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
}

// probeTools runs the tool trials and judges the two halves separately:
// calling is whether every trial that needs a tool got the right one
// with usable arguments, and restraint is whether every trial that needs
// none got none. refused reports that the server would not take a
// tool-calling request at all, in which case neither half was measured
// as such: calling is a no with the server's words, and restraint is
// unmeasured rather than a free yes.
func (p *Prober) probeTools(ctx context.Context, model string) (calling, restraint Capability, refused bool, err error) {
	callingOK, restraintOK := true, true
	var callingWhy, restraintWhy string

	for i, trial := range toolTrials {
		req := toolRequest{
			Model: model,
			Messages: []Message{
				{Role: "system", Content: toolSystemPrompt},
				{Role: "user", Content: trial.prompt},
			},
			Tools: probeToolSpecs,
		}
		status, body, err := p.post(ctx, "/chat/completions", req)
		if err != nil {
			return Capability{}, Capability{}, false, err
		}
		if status != http.StatusOK {
			return measured(false, serverError(status, body)),
				unmeasured("the server refused the tool-calling request"),
				i == 0, nil
		}

		name, args, problem := readToolCall(body)
		if problem != "" {
			return measured(false, problem), unmeasured("the tool-calling response could not be read"), false, nil
		}

		verdictOK, why := judgeTrial(trial, name, args)
		switch {
		case trial.wantTool == "" && !verdictOK && restraintOK:
			restraintOK, restraintWhy = false, why
		case trial.wantTool != "" && !verdictOK && callingOK:
			callingOK, callingWhy = false, why
		}
	}
	return measured(callingOK, callingWhy), measured(restraintOK, restraintWhy), false, nil
}

// readToolCall pulls the first tool call out of a tool-calling response,
// or reports that the response could not be read at all. An empty name
// with an empty problem is a response that called nothing, which is
// right or wrong depending on the trial and is judged by the caller.
func readToolCall(body []byte) (name, args, problem string) {
	var env toolResponse
	if err := json.Unmarshal(body, &env); err != nil {
		return "", "", "response envelope: " + err.Error()
	}
	if env.Error != nil {
		return "", "", "server returned an error: " + env.Error.Message
	}
	if len(env.Choices) == 0 {
		return "", "", "response has no choices"
	}
	calls := env.Choices[0].Message.ToolCalls
	if len(calls) == 0 {
		return "", "", ""
	}
	raw := calls[0].Function.Arguments
	// The OpenAI shape carries arguments as a JSON string holding JSON.
	// Some servers send the object directly, and that is still readable.
	var asString string
	if err := json.Unmarshal(raw, &asString); err == nil {
		return calls[0].Function.Name, asString, ""
	}
	return calls[0].Function.Name, string(raw), ""
}

// judgeTrial compares what the model asked for against what the trial
// needed, and says why in the words the report will show.
func judgeTrial(trial toolTrial, name, args string) (ok bool, why string) {
	if trial.wantTool == "" {
		if name == "" {
			return true, ""
		}
		return false, fmt.Sprintf("called %s on %q", name, trial.prompt)
	}
	if name == "" {
		return false, fmt.Sprintf("answered %q in prose instead of calling %s", trial.prompt, trial.wantTool)
	}
	if name != trial.wantTool {
		return false, fmt.Sprintf("called %s on %q, wanted %s", name, trial.prompt, trial.wantTool)
	}

	var parsed map[string]any
	if err := json.Unmarshal([]byte(args), &parsed); err != nil {
		return false, fmt.Sprintf("called %s on %q with arguments that are not JSON: %v", name, trial.prompt, err)
	}
	for key, want := range trial.wantArgs {
		got, present := parsed[key]
		if !present {
			return false, fmt.Sprintf("called %s on %q without the %q argument", name, trial.prompt, key)
		}
		if !strings.Contains(strings.ToLower(fmt.Sprint(got)), want) {
			return false, fmt.Sprintf("called %s on %q with %s = %v, wanted something containing %q", name, trial.prompt, key, got, want)
		}
	}
	return true, ""
}

// probeEmbeddings asks the embeddings endpoint for one vector, through the
// same Embedder the memory layer uses. Every failure is a measured no: the
// server was reachable a moment ago for the chat probes, so an error here
// is the server's answer rather than its absence.
func (p *Prober) probeEmbeddings(ctx context.Context, model string) Capability {
	e := &Embedder{BaseURL: p.BaseURL, HTTPClient: p.HTTPClient, APIKey: p.APIKey}
	if _, err := e.Embed(ctx, model, "probe"); err != nil {
		return measured(false, err.Error())
	}
	return measured(true, "")
}

// post is one round trip, returning the status and body for the caller
// to judge. err is only the transport failing or the context ending:
// what the server said, at any status, is a measurement.
func (p *Prober) post(ctx context.Context, path string, body any) (int, []byte, error) {
	enc, err := json.Marshal(body)
	if err != nil {
		return 0, nil, fmt.Errorf("encoding request: %w", err)
	}
	url := strings.TrimRight(p.baseURL(), "/") + path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(enc))
	if err != nil {
		return 0, nil, fmt.Errorf("building request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	p.APIKey.authorize(req)
	resp, err := p.httpClient().Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("sending request: %w", scrubURL(err))
	}
	defer resp.Body.Close()
	// A body over the limit is an error rather than a truncated read.
	// Truncating would report a broken server as a model that answered
	// badly, which is a verdict about the model that nothing measured.
	raw, err := readCapped(resp.Body, probeResponseLimit, path)
	if err != nil {
		return 0, nil, fmt.Errorf("reading response: %w", err)
	}
	return resp.StatusCode, raw, nil
}

// serverError words a non-200 answer: the message from the error
// envelope when there is one, else the body, cut short.
func serverError(status int, body []byte) string {
	var env struct {
		Error *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &env); err == nil && env.Error != nil && env.Error.Message != "" {
		return fmt.Sprintf("server returned status %d: %s", status, env.Error.Message)
	}
	text := strings.TrimSpace(string(body))
	if len(text) > 200 {
		text = text[:197] + "..."
	}
	return fmt.Sprintf("server returned status %d: %s", status, text)
}
