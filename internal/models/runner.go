package models

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
)

// DefaultBaseURL is where a Runner looks for a model server when BaseURL is
// unset, matching cmd/agentworker's own auto-detect of a local Ollama
// install (cmd/agentworker/README.md).
const DefaultBaseURL = "http://localhost:11434/v1"

// DefaultRepairAttempts bounds repair.go's within-one-attempt re-prompt
// loop when RepairAttempts is unset.
const DefaultRepairAttempts = 2

// DefaultRequestTimeout bounds one round trip when HTTPClient is unset.
// http.DefaultClient has none, and nothing else on the model path carries a
// clock: a node's retry ceiling counts failures rather than seconds, and
// the per-tool timeouts DESIGN.md section 7 leans on live in the tool
// layer, which a model node never enters. A server that accepts the
// connection and then stops answering would otherwise park the run for as
// long as the process lives. Generous rather than tight, because a local
// model generating a long answer on CPU is slow rather than broken. Set
// HTTPClient to choose a different bound.
const DefaultRequestTimeout = 5 * time.Minute

// defaultHTTPClient is shared, matching http.DefaultClient's own reuse of
// one connection pool across callers.
var defaultHTTPClient = &http.Client{Timeout: DefaultRequestTimeout}

// Runner is the engine.Runner backend for KindModel nodes. A model node
// holds no tools, so it needs no permission check (see graph.go's
// ModelNode doc comment): Run's whole job is one HTTP round trip, wrapped
// in the retry-with-repair guard from repair.go.
//
// Streaming is out of scope: a model node returns once, so there is
// nothing for the caller to observe mid-response.
type Runner struct {
	// BaseURL is the OpenAI-compatible server's base, without a trailing
	// /chat/completions. Empty defaults to DefaultBaseURL.
	BaseURL string

	// HTTPClient sends the request. Nil defaults to a client bounded by
	// DefaultRequestTimeout.
	HTTPClient *http.Client

	// RepairAttempts bounds repair.go's loop. Unset (<= 0) defaults to
	// DefaultRepairAttempts, the same convention Executor.MaxSteps uses in
	// internal/engine/execute.go. It is unrelated to engine.RetryPolicy,
	// which bounds how many times the executor calls Run again across
	// separate super-steps; repair.go's doc comment covers the distinction.
	RepairAttempts int

	// SystemPrompt sources the application-wide system prompt Run places
	// in the system role ahead of everything the graph supplies. Nil is
	// the unconfigured installation: no read, no span, and the same
	// request this package built before a memory store existed.
	//
	// The runner delivers the prompt precisely so it does not travel a
	// channel. Channel content reaches a model node as data and is
	// labelled as such, and a system prompt is instructions, so routing
	// one through the data path would either demote it to data or make
	// the exception that voids the labelling for everything else. See
	// internal/memory/prompt.go, which owns the other half of that
	// boundary.
	//
	// The read happens per call rather than once at construction, so the
	// span reports what this node actually sent. An operator editing the
	// prompt mid-run therefore changes what a later node sees, the same
	// way editing any other runtime configuration does.
	SystemPrompt SystemPrompter

	// Recorder records the prompt read. It is required whenever
	// SystemPrompt is set, and Run fails rather than reading without it:
	// a read that reaches the model but no trace is exactly the blind
	// spot internal/observability exists to close.
	Recorder observability.Recorder

	// Aliases maps the names definitions use to the models this machine
	// runs, per Aliases. Nil sends every name as written.
	Aliases Aliases
}

var (
	_ engine.Runner   = (*Runner)(nil)
	_ engine.Contract = (*Runner)(nil)
)

// SystemPrompter supplies the application-wide system prompt. It is
// declared here, on the consuming side, so this package neither imports
// the memory store nor waits on it; *memory.Store satisfies it, and
// anything holding trusted operator configuration could.
type SystemPrompter interface {
	SystemPrompt(ctx context.Context) (string, error)
}

// spanToolSystemPrompt names the runner's prompt read in the span
// stream. It is not a tool: nothing dispatches it, no rule is evaluated
// for it, and no agent can call it. It carries a name so the read is
// visible to the retrospective advisor alongside the calls it sits
// among, because a request carrying installation-wide instructions that
// nothing records is the one thing here worth being able to audit.
const spanToolSystemPrompt = "system_prompt"

// NewRunner returns a Runner pointed at baseURL, or DefaultBaseURL when
// baseURL is empty.
func NewRunner(baseURL string) *Runner {
	return &Runner{BaseURL: baseURL}
}

func (r *Runner) baseURL() string {
	if r.BaseURL == "" {
		return DefaultBaseURL
	}
	return r.BaseURL
}

func (r *Runner) httpClient() *http.Client {
	if r.HTTPClient == nil {
		return defaultHTTPClient
	}
	return r.HTTPClient
}

func (r *Runner) repairAttempts() int {
	if r.RepairAttempts <= 0 {
		return DefaultRepairAttempts
	}
	return r.RepairAttempts
}

// Run implements engine.Runner. It reads the channels n.Model.Inputs
// names out of the state, builds a chat completion request from those,
// n.Model.Prompt, and n.Model.OutputSchema, resolves the response through
// repair.go's loop, and returns the declared route label plus the writes
// n.Model.Outputs asks for (see buildWrites).
//
// With a SystemPrompt source configured it also reads the
// application-wide system prompt and places it in the system role. That
// read is the runner's own, recorded as a span and gated by nothing an
// agent can reach.
//
// A read that fails fails the node, before the model is called. With a
// source configured that covers every model node, including nodes that
// reference no memory at all, so a store that cannot be read stops the
// whole graph rather than only its memory tools. That blast radius is
// the intended trade: an installation-wide instruction that goes
// missing with nobody noticing is a worse outcome than a run that
// stops.
func (r *Runner) Run(ctx context.Context, n *engine.Node, s *engine.State) (engine.Result, error) {
	if n.Kind != engine.KindModel || n.Model == nil {
		return engine.Result{}, fmt.Errorf("models: node %q is not a model node", n.ID)
	}

	schema := n.Model.OutputSchema
	var routeProp string
	switch {
	case schema != nil:
		prop, ok, err := routeProperty(schema, n.Routes)
		if err != nil {
			return engine.Result{}, fmt.Errorf("models: node %q: %w", n.ID, err)
		}
		if ok {
			routeProp = prop
		}
	case len(n.Routes) > 1:
		// validate.go rejects a graph like this before it ever runs, but
		// Run should not assume Validate ran.
		return engine.Result{}, fmt.Errorf("models: node %q declares %d routes but no output_schema to pick a label from", n.ID, len(n.Routes))
	}

	inputs, err := resolveInputs(n, s)
	if err != nil {
		return engine.Result{}, fmt.Errorf("models: %w", err)
	}

	system, err := r.systemPrompt(ctx)
	if err != nil {
		return engine.Result{}, fmt.Errorf("models: node %q: %w", n.ID, err)
	}

	messages := withSystemPrompt(system, initialMessages(n.Model.Prompt, inputs))
	model, _ := r.Aliases.Resolve(n.Model.Model)
	writes, route, err := resolve(ctx, r.send, model, schema, n.Model.Outputs, routeProp, n.Routes, messages, r.repairAttempts())
	if err != nil {
		return engine.Result{}, fmt.Errorf("models: node %q: %w", n.ID, err)
	}

	return engine.Result{Route: route, Writes: writes}, nil
}

// systemPrompt reads the application-wide prompt and records the read,
// returning empty with no span when no source is configured.
//
// The span is recorded whatever the read returned, the empty prompt of a
// store that holds none included, because "the runner looked and found
// nothing" and "the runner never looked" are different facts and only
// one of them is a misconfiguration.
//
// Its verdict is Allow with no rule, a pairing the tool chokepoint never
// produces, since an allowed tool call always names the rule that
// allowed it. That is what marks a span as the runner's own read rather
// than an agent's call. Surface is left empty for the same reason it is
// a surface at all: it is the string permissions.Evaluate matched
// patterns against, and nothing was evaluated here. The tool name says
// what was read, and there is exactly one of it.
func (r *Runner) systemPrompt(ctx context.Context) (string, error) {
	if r.SystemPrompt == nil {
		return "", nil
	}
	if r.Recorder == nil {
		return "", errors.New("a system prompt source needs a Recorder: the read has to be traced")
	}

	prompt, err := r.SystemPrompt.SystemPrompt(ctx)
	if err != nil {
		return "", fmt.Errorf("reading the app-wide system prompt: %w", err)
	}
	threadID, _ := engine.ThreadID(ctx)
	if _, err := r.Recorder.Record(ctx, observability.Span{
		SessionID: threadID,
		Tool:      spanToolSystemPrompt,
		Verdict:   permissions.VerdictAllow,
	}); err != nil {
		return "", fmt.Errorf("recording the system prompt read: %w", err)
	}
	return prompt, nil
}

// RequiredArgs implements engine.Contract: the keys of a model node's
// inputs map, which are the names Run reads out of the state. A builtin's
// arguments live in the library, so a node can leave one unmapped, which
// is what the check exists to catch. A model node's arguments live on the
// node itself, so its declaration and its mapping cannot drift apart, and
// no diagnostic ever comes from these. They are declared anyway because
// nil is how a Contract says it has no implementation for a node at all,
// and a model node is one this Runner implements. Sorted, so anything
// reporting them is deterministic.
func (r *Runner) RequiredArgs(n *engine.Node) []string {
	if n.Model == nil {
		return nil
	}
	args := make([]string, 0, len(n.Model.Inputs))
	for name := range n.Model.Inputs {
		args = append(args, name)
	}
	sort.Strings(args)
	return args
}

// Writes implements engine.Contract, naming the channels a model node's
// outputs map onto. Every write is absolute: a model answers with the
// value a property should hold, never an amount to fold into what is
// already there, so add, the one reducer that folds a write into a
// running total, is a reducer no model node can feed. Declaring that is
// what lets engine.ValidateContracts reject an outputs entry aimed at an
// add channel before the call is paid for, the same check builtins get.
//
// Built fresh, so a routing-only node with empty outputs comes back empty
// and non-nil, which says the node writes nothing rather than that
// nothing implements it.
func (r *Runner) Writes(n *engine.Node) map[string]engine.WriteKind {
	if n.Model == nil {
		return nil
	}
	out := make(map[string]engine.WriteKind, len(n.Model.Outputs))
	for _, channel := range n.Model.Outputs {
		out[channel] = engine.WriteAbsolute
	}
	return out
}

// send is the completer this Runner gives to resolve: complete's content
// alone. A model node makes one call and carries no budget, so the usage
// complete reports has no reader here; the agent loop, which does count,
// calls complete and reads it one call at a time.
func (r *Runner) send(ctx context.Context, req chatRequest) (string, error) {
	c, err := r.complete(ctx, req)
	return c.content, err
}

// complete is one HTTP round trip, returning the assistant's raw content,
// the tool calls it asked for, and the usage the server reported, or a
// protocol-level error (a network failure, a non-2xx status, or an
// envelope this package cannot make sense of). None of these are what the
// repair loop exists for.
func (r *Runner) complete(ctx context.Context, req chatRequest) (completion, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return completion{}, fmt.Errorf("encoding request: %w", err)
	}

	url := strings.TrimRight(r.baseURL(), "/") + "/chat/completions"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return completion{}, fmt.Errorf("building request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := r.httpClient().Do(httpReq)
	if err != nil {
		return completion{}, fmt.Errorf("sending request: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return completion{}, fmt.Errorf("reading response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return completion{}, fmt.Errorf("server returned status %d: %s", resp.StatusCode, string(respBody))
	}

	var envelope chatResponse
	if err := json.Unmarshal(respBody, &envelope); err != nil {
		return completion{}, fmt.Errorf("decoding response envelope: %w", err)
	}
	// Which reader applies is the request's to say. A request that
	// offered no tools is the structured-output path, where an answer
	// carrying no content is a protocol failure whatever else the server
	// volunteered alongside it, and where a tool_calls array is not this
	// call's business to parse or to fail on. Only a request that asked
	// for tools may be answered with calls in place of prose.
	var (
		content string
		calls   []ToolCall
	)
	if len(req.Tools) == 0 {
		content, err = envelope.content()
	} else {
		content, calls, err = envelope.reply()
	}
	if err != nil {
		return completion{}, err
	}
	usage := envelope.Usage
	if usage != nil && *usage == (Usage{}) {
		// A server that counted nothing at all is a server that does not
		// count, whatever shape it said so in. See completion.
		usage = nil
	}
	return completion{content: content, usage: usage, toolCalls: calls}, nil
}
