package models

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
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

// chatPath is the one endpoint a chat completion is sent to, under
// whatever base URL a client was given.
const chatPath = "/chat/completions"

// DefaultRequestTimeout bounds one round trip of an Embedder or a Prober
// when its HTTPClient is unset. http.DefaultClient has none, and a server
// that accepts the connection and then stops answering would otherwise
// park the caller for as long as the process lives. Both make short
// requests whose answer arrives whole, so one total bound suits them.
//
// A chat completion is not bounded this way. Its prompt processing and
// its generation each grow with the conversation, and a total long enough
// for both on a large local model is long enough to hide a dead server,
// so a Runner bounds each phase instead: see Timeouts.
const DefaultRequestTimeout = 5 * time.Minute

// defaultHTTPClient is shared, matching http.DefaultClient's own reuse of
// one connection pool across callers.
var defaultHTTPClient = &http.Client{Timeout: DefaultRequestTimeout}

// chatHTTPClient is a Runner's client when HTTPClient is unset. It carries
// no total timeout on purpose: Timeouts bounds every request it sends, a
// phase at a time, through the request's context.
var chatHTTPClient = &http.Client{}

// DefaultMaxResponseBytes bounds one response body when MaxResponseBytes
// is unset. Without it the server decides how much memory this process
// uses, and a model server is exactly the kind of thing that is remote,
// third-party and occasionally broken.
//
// The number is generous on purpose, because refusing a real answer is
// worse than reading a large one. A chat completion read whole is
// bounded by the model's output limit, and even a million tokens of
// prose is about four megabytes. The expensive shape is an embeddings
// batch: 256 inputs at 3072 dimensions, each float printed as roughly
// twenty characters of JSON, is about sixteen megabytes. Thirty-two
// clears both with room left, and still turns an endless body into an
// error in a few seconds rather than an allocation that ends the
// process.
//
// A streamed completion is the same answer costing far more wire, and
// the four-megabyte figure above is not its figure. Every token is its
// own SSE event carrying a whole JSON envelope around it: measured
// against the Ollama this package is pointed at by default, 182
// completion tokens carrying 855 bytes of prose arrived as 1,143 bytes
// read whole and 38,593 read as a stream, which is about 210 bytes of
// wire per token. Thirty-two megabytes is therefore roughly 150,000
// streamed tokens rather than a million, still more than one completion
// from any of these models, and the embeddings batch that actually
// sized the number never streams.
//
// The count is of bytes off the wire and not of the content they decode
// to, which is the whole point of it on this path: a stream of
// near-empty chunks decodes to nothing and arrives for ever, and the
// wire counter is the only thing that ends it. Counting decoded content
// instead would make the two transports agree about which answers are
// too large, which is the argument for it, and would leave an endless
// stream with no bound at all, which is the argument that wins. See
// readStream.
const DefaultMaxResponseBytes = 32 << 20

// ResponseLimitError reports a response body over the client's limit. It
// names the path rather than the whole URL, which keeps a base URL out of
// an error for the reasons scrubURL gives.
//
// Nothing partial comes back with it. A truncated body would parse as
// malformed JSON, and malformed JSON is what repair.go re-prompts for, so
// half an answer would spend the node's repair attempts on a defect no
// re-prompt can fix. resolve returns a protocol-level error straight
// through instead, which is what this is.
type ResponseLimitError struct {
	Path  string
	Limit int64
}

func (e *ResponseLimitError) Error() string {
	return fmt.Sprintf("the response from %s is over the %d byte limit", e.Path, e.Limit)
}

// readCapped reads a response body, refusing one larger than limit.
//
// It reads one byte past the limit so that a body exactly at the limit is
// accepted and the byte after it is what proves there was more, which is
// the only way to tell a full read from a truncated one.
func readCapped(body io.Reader, limit int64, path string) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > limit {
		return nil, &ResponseLimitError{Path: path, Limit: limit}
	}
	return b, nil
}

// APIKeyEnv is the environment variable CredentialFromEnv reads. Three
// other places could have held the key and none of them should, which is
// worth stating once.
//
// Not the definition: a graph is meant to be shared, and a shared graph
// carrying a key is a leaked key. The same rule already keeps
// --memory-dir and --model-url out of the YAML (cmd/agentworker/README.md).
//
// Not models.yaml: "agentworker init" writes that file 0600 and then
// refuses to clobber it, so a rotated key is a hand edit whichever file
// holds it, and both "agent run" and "agent validate" parse it with a
// YAML decoder that quotes the offending source line back at the user on
// a syntax error. A file whose parse failure prints its own contents is
// not a place to keep a secret.
//
// Not a flag: an argument sits in the process table for the length of the
// run and in the shell history afterwards.
//
// The environment is what is left, and it is the convention every other
// client for these endpoints already follows.
const APIKeyEnv = "AGENTWORKER_MODEL_API_KEY"

// credentialPlaceholder stands in for a secret everywhere a Credential is
// rendered. It is deliberately not the empty string: a redaction that
// looks like an absent value would report an unset credential and a set
// one identically, and telling those two apart is most of what a person
// reads a debug line for.
const credentialPlaceholder = "[redacted]"

// urlRedacted stands in for a query value in a redacted URL. It is not
// credentialPlaceholder because a query string is percent-encoded on the
// way out, and brackets come back as %5B and %5D.
const urlRedacted = "redacted"

// Credential is the secret a client sends as its Authorization header.
//
// It is a named type rather than a string so it cannot be printed by
// accident. String, GoString, MarshalText and MarshalJSON all report
// credentialPlaceholder, which covers fmt's %v, %s and %#v, every text
// encoder, and encoding/json, and covers them whether the credential is
// printed on its own or reached as a field of a Runner somebody dumped
// into a debug line.
//
// The zero value is no credential, and a client holding one sends no
// Authorization header at all. That is the unauthenticated local server
// DefaultBaseURL points at, and it is what every caller gets until one
// asks for something else.
//
// Nothing in this package reads the environment on its own. Whoever
// chooses the endpoint chooses the credential that travels to it, in one
// place, because splitting those two decisions across two layers is how a
// cloud key ends up in a local server's access log. cmd/agentworker is
// that place and CredentialFromEnv is the one line it needs.
type Credential struct {
	secret string
}

// NewCredential wraps a secret. An empty secret is no credential.
func NewCredential(secret string) Credential {
	return Credential{secret: secret}
}

// CredentialFromEnv reads APIKeyEnv. Unset, or set to empty, is no
// credential.
func CredentialFromEnv() Credential {
	return Credential{secret: os.Getenv(APIKeyEnv)}
}

// Set reports whether there is a secret to send.
func (c Credential) Set() bool { return c.secret != "" }

// String reports the placeholder, never the secret. fmt reaches this for
// %v and %s at any depth, so a Runner printed whole is covered too.
func (c Credential) String() string {
	if c.secret == "" {
		return ""
	}
	return credentialPlaceholder
}

// GoString covers %#v, which fmt answers from the struct's fields rather
// than from String.
func (c Credential) GoString() string {
	if c.secret == "" {
		return "models.Credential{}"
	}
	return "models.Credential{" + credentialPlaceholder + "}"
}

// MarshalText covers encoding.TextMarshaler, which encoding/json, the
// YAML encoders and anything else that writes a value as text reach for.
// There is no MarshalJSON beside it because json already falls through to
// this one and would produce the same string twice over.
func (c Credential) MarshalText() ([]byte, error) {
	return []byte(c.String()), nil
}

// authorize adds the Authorization header, and adds nothing when there is
// no credential: an unauthenticated local server still gets exactly the
// request this package sent before credentials existed.
//
// Bearer is the only scheme offered, because the package speaks one
// protocol and that protocol's scheme is Bearer (README.md). A provider
// wanting its key in a header of another name is a provider that has left
// the one protocol, and it belongs in the escape hatch that design rule
// names rather than in a knob here.
func (c Credential) authorize(req *http.Request) {
	if c.secret == "" {
		return
	}
	req.Header.Set("Authorization", "Bearer "+c.secret)
}

// scrubURL redacts the query string of the URL a transport failure names.
//
// http.Client builds a *url.Error around the request URL and strips the
// userinfo password out of it, which is the only secret the standard
// library knows to look for. A key handed to this package as a query
// parameter on BaseURL, which some endpoints accept, would travel into
// the error text intact and from there into "agent run"'s stderr. It is
// not how this package wants a key supplied, and redacting it costs one
// pass over an error nobody reads for its query string anyway.
func scrubURL(err error) error {
	var uerr *url.Error
	if errors.As(err, &uerr) {
		uerr.URL = redactURL(uerr.URL)
	}
	return err
}

// redactURL replaces every query value in raw with the placeholder,
// keeping the parameter names so the shape of the request is still
// readable, and masks a userinfo password the same way url.URL.Redacted
// does. A URL with no query is returned unchanged.
func redactURL(raw string) string {
	i := strings.IndexByte(raw, '?')
	if i < 0 {
		return raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		// Unparseable and carrying a query: keep the part that cannot
		// hold a parameter and drop the rest rather than guess.
		return raw[:i] + "?" + urlRedacted
	}
	q := u.Query()
	for name := range q {
		q[name] = []string{urlRedacted}
	}
	u.RawQuery = q.Encode()
	return u.Redacted()
}

// Runner is the engine.Runner backend for KindModel nodes. A model node
// holds no tools, so it needs no permission check (see graph.go's
// ModelNode doc comment): Run's whole job is one HTTP round trip, wrapped
// in the retry-with-repair guard from repair.go.
//
// Run still returns once, whatever Stream is set to. Streaming is how the
// answer is read off the wire and who gets to watch it arrive, not a
// second way of finishing a node.
type Runner struct {
	// BaseURL is the OpenAI-compatible server's base, without a trailing
	// /chat/completions. Empty defaults to DefaultBaseURL.
	BaseURL string

	// HTTPClient sends the request. Nil defaults to a client with no total
	// timeout, since Timeouts bounds every request. A client given here
	// keeps whatever Timeout it carries, and that total applies on top of
	// Timeouts, which is the one way to bring a total bound back.
	HTTPClient *http.Client

	// Timeouts bounds each request by phase: the wait for the first token,
	// then each gap between tokens. Zero fields take
	// DefaultFirstTokenTimeout and DefaultIdleTimeout. See Timeouts.
	Timeouts Timeouts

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
	// way editing any other runtime configuration does, and the trace
	// shows it: the two nodes' spans name different versions.
	SystemPrompt SystemPrompter

	// Recorder records the prompt read. It is required whenever
	// SystemPrompt is set, and Run fails rather than reading without it:
	// a read that reaches the model but no trace is exactly the blind
	// spot internal/observability exists to close.
	Recorder observability.Recorder

	// Aliases maps the names definitions use to the models this machine
	// runs, per Aliases. Nil sends every name as written.
	Aliases Aliases

	// APIKey is the credential this client sends as its Authorization
	// header. The zero value sends no header, which is the
	// unauthenticated local endpoint. See Credential.
	APIKey Credential

	// MaxResponseBytes bounds one response body. Unset (<= 0) defaults to
	// DefaultMaxResponseBytes. A body over it fails with a
	// *ResponseLimitError and no repair attempt is spent on it.
	MaxResponseBytes int64

	// MaxInputChars bounds the values message a node's inputs render to,
	// in characters. Unset (<= 0) defaults to DefaultMaxInputChars. See
	// inputs.go.
	MaxInputChars int

	// Stream, when set, asks the server for the answer in chunks and
	// receives the assistant's text as it arrives. Nil leaves a model
	// node's request the bytes this package sent before streaming
	// existed. An agent turn streams either way, so Timeouts can bound it
	// by phase, and with Stream nil nobody is handed its text.
	//
	// It sits on the Runner rather than on a call because every call a
	// Runner makes belongs to one run, and a run is what somebody
	// watches. Run and Converse both reach complete, so a consumer set
	// here sees a model node's answer and an agent loop's turns alike,
	// and neither path has a way to build a request that skips it.
	//
	// A stream that does not finish fails the call. The consumer will
	// have seen the fragments that did arrive, which is what watching a
	// stream means, but the caller gets an error and no content, so
	// nothing part-said is written as a node's result. See sseDone.
	Stream DeltaFunc

	// Local, when set, treats the endpoint as a model on this machine. Nil
	// is every other endpoint. See Local.
	Local *Local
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
	// SystemPrompt returns the prompt and the version of the source it
	// was read at, which for *memory.Store is the Dolt commit. The
	// version goes on the read's span as its Ref, so the prompt a node
	// was sent can be read back from the source afterwards, rather than
	// only the fact that something was read.
	SystemPrompt(ctx context.Context) (prompt, ref string, err error)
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
		return chatHTTPClient
	}
	return r.HTTPClient
}

func (r *Runner) maxResponseBytes() int64 {
	if r.MaxResponseBytes <= 0 {
		return DefaultMaxResponseBytes
	}
	return r.MaxResponseBytes
}

func (r *Runner) maxInputChars() int {
	if r.MaxInputChars <= 0 {
		return DefaultMaxInputChars
	}
	return r.MaxInputChars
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

	// Before the prompt read, because a node whose values will not fit
	// has no request to make and should not leave a span saying it read
	// installation-wide instructions on the way to not making one.
	values, err := renderInputs(inputs, r.maxInputChars())
	if err != nil {
		return engine.Result{}, fmt.Errorf("models: node %q: %w", n.ID, err)
	}

	system, err := r.systemPrompt(ctx)
	if err != nil {
		return engine.Result{}, fmt.Errorf("models: node %q: %w", n.ID, err)
	}

	messages := withSystemPrompt(system, initialMessages(n.Model.Prompt, values))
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
//
// Ref is the version the source served the prompt from. Without it the
// span said that the runner looked and nothing about what it found, so
// two runs carrying different installation-wide instructions were
// indistinguishable afterwards. With the store's commit on it, the
// prompt as delivered is recoverable from the store as of that commit,
// which is the one thing about this read worth being able to audit.
func (r *Runner) systemPrompt(ctx context.Context) (string, error) {
	if r.SystemPrompt == nil {
		return "", nil
	}
	if r.Recorder == nil {
		return "", errors.New("a system prompt source needs a Recorder: the read has to be traced")
	}

	prompt, ref, err := r.SystemPrompt.SystemPrompt(ctx)
	if err != nil {
		return "", fmt.Errorf("reading the app-wide system prompt: %w", err)
	}
	threadID, _ := engine.ThreadID(ctx)
	if _, err := r.Recorder.Record(context.WithoutCancel(ctx), observability.Span{
		SessionID: threadID,
		Tool:      spanToolSystemPrompt,
		Verdict:   permissions.VerdictAllow,
		Ref:       ref,
	}.At(engine.Where(ctx))); err != nil {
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
	if r.Local != nil {
		var empty *EmptyResponseError
		switch {
		case req.ResponseFormat != nil && errors.As(err, &empty):
			// Empty content fails to parse, which is what the repair loop
			// asks again about.
			return "", nil
		case err == nil && req.ResponseFormat == nil && c.finishReason == "length":
			return "", errors.New("the model was cut off at its length limit, so its answer is incomplete")
		}
	}
	return c.content, err
}

// complete is one HTTP round trip, returning the assistant's raw content,
// the tool calls it asked for, and the usage the server reported, or a
// protocol-level error (a network failure, a non-2xx status, a bound in
// Timeouts running out, or an envelope this package cannot make sense
// of). None of these are what the repair loop exists for.
//
// The answer is asked for in chunks when req.Stream is already set, which
// Converse does for every agent turn, or when a Stream consumer is set,
// which also hands the text to the consumer as it arrives. That changes
// the transport and nothing else: the same builders made the request, the
// same envelope comes out the other end, and everything below this line
// runs on it either way. A streamed request always asks for usage, since
// a stream carries none unless asked and the agent loop's budget refuses
// a turn that reports none.
//
// Under a Local profile the endpoint is checked first, and a request the
// server turned away before generating anything is sent again. Nothing has
// reached a consumer by then, so a retry cannot show an answer twice.
func (r *Runner) complete(ctx context.Context, req chatRequest) (completion, error) {
	if r.Local == nil {
		return r.roundTrip(ctx, req)
	}
	for try := 0; ; try++ {
		c, err := r.completeLocal(ctx, req)
		var status *StatusError
		if err == nil || !errors.As(err, &status) || !status.busy() || try == localBusyRetries {
			return c, err
		}
		r.Local.forget()
		select {
		case <-ctx.Done():
			return completion{}, ctx.Err()
		case <-time.After(time.Duration(try+1) * time.Second):
		}
	}
}

func (r *Runner) completeLocal(ctx context.Context, req chatRequest) (completion, error) {
	// Loading a large model counts against the first-token bound, as it
	// does when the first request is what loads it.
	loadCtx, cancel := context.WithTimeoutCause(ctx, r.Timeouts.firstToken(), &TimeoutError{After: r.Timeouts.firstToken()})
	window, err := r.Local.prepare(loadCtx, r.httpClient(), r.baseURL(), req.Model)
	cancel()
	if err != nil {
		return completion{}, err
	}
	r.Local.pin(&req, window)
	if err := fits(req, window); err != nil {
		return completion{}, err
	}
	c, err := r.roundTrip(ctx, req)
	var status *StatusError
	if errors.As(err, &status) && unreadableToolCall(status.Body) {
		return completion{}, &ToolCallError{Err: err}
	}
	if err != nil {
		return completion{}, err
	}
	// The estimate above can be low, and this is the server's own count.
	if window > 0 && c.usage != nil && c.usage.PromptTokens >= window {
		return completion{}, &ContextOverflowError{Model: req.Model, Window: window, Tokens: c.usage.PromptTokens}
	}
	return c, nil
}

// roundTrip sends one request and reads its answer.
func (r *Runner) roundTrip(ctx context.Context, req chatRequest) (completion, error) {
	if r.Stream != nil {
		req.Stream = true
	}
	if req.Stream {
		req.StreamOptions = &streamOptions{IncludeUsage: true}
	}

	ctx, watch := r.Timeouts.watch(ctx)
	defer watch.stop()

	resp, err := r.post(ctx, req)
	if err != nil {
		return completion{}, watch.explain(err)
	}
	defer resp.Body.Close()

	envelope, err := r.readEnvelope(resp, req.Stream, watch.progress)
	if err != nil {
		return completion{}, watch.explain(err)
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
	return completion{content: content, usage: counted(envelope.Usage), toolCalls: calls, finishReason: envelope.finishReason()}, nil
}

// post sends one chat completion request and hands back the open
// response for a reader to drain.
//
// It is the whole request side of a call, and it is one function because
// there is one request: a streamed call and a whole one differ in how
// the answer is read and in two fields chatRequest carries, never in how
// the body is built, which endpoint it goes to, or what credential it
// carries.
func (r *Runner) post(ctx context.Context, req chatRequest) (*http.Response, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("encoding request: %w", err)
	}

	url := strings.TrimRight(r.baseURL(), "/") + chatPath
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("building request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	r.APIKey.authorize(httpReq)

	resp, err := r.httpClient().Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("sending request: %w", scrubURL(err))
	}
	return resp, nil
}

// readEnvelope drains one response into the envelope the reply is read
// from, whole or streamed, calling progress for every token so the
// watchdog can tell a slow answer from a stalled one.
//
// A status other than 200 is read as a whole body whichever was asked
// for, because a server refusing a request answers with its reason and
// not with a stream, and the refusal should read the same either way.
//
// A stream asked for with no consumer set is the transport's choice, made
// so an agent turn is bounded by phase, and nobody is watching it. A
// server that ignores stream:true and answers whole is then read whole,
// as it was before agent turns streamed. With a consumer set the same
// body stays a refusal, for the reason readStream gives.
func (r *Runner) readEnvelope(resp *http.Response, streamed bool, progress func()) (chatResponse, error) {
	var body io.Reader = resp.Body
	if streamed && resp.StatusCode == http.StatusOK {
		onDelta := r.Stream
		if onDelta == nil {
			buffered := bufio.NewReader(resp.Body)
			body = buffered
			if first, err := buffered.Peek(1); err == nil && first[0] == '{' {
				streamed = false
			}
			onDelta = func(Delta) {}
		}
		if streamed {
			envelope, err := readStream(body, r.maxResponseBytes(), onDelta, progress)
			if err != nil {
				return chatResponse{}, fmt.Errorf("reading response: %w", err)
			}
			return envelope, nil
		}
	}

	respBody, err := readCapped(progressReader{r: body, progress: progress}, r.maxResponseBytes(), chatPath)
	if err != nil {
		return chatResponse{}, fmt.Errorf("reading response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return chatResponse{}, &StatusError{Status: resp.StatusCode, Body: string(respBody)}
	}

	var envelope chatResponse
	if err := json.Unmarshal(respBody, &envelope); err != nil {
		return chatResponse{}, fmt.Errorf("decoding response envelope: %w", err)
	}
	return envelope, nil
}
