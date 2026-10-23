package mcp

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"sync"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/memory"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// AskExpiry bounds how long the server waits for the person behind the
// client to answer a permission ask raised through elicitation. It is the
// engine's own default for a parked run, because it is the same question
// asked of the same kind of person, and a request that nobody answers in
// that long is abandoned the way ExpireApprovals abandons a park.
const AskExpiry = engine.DefaultApprovalExpiry

// approvalSchema is the form an ask elicits: no fields, since the answer
// is the person's accept or decline of the question in the message.
var approvalSchema = map[string]any{"type": "object", "properties": map[string]any{}}

// MemoryServer serves one memory store's three tools, load_memory,
// read_memory and update_memory, to an MCP client over a stdio
// connection. It holds the store, and with it the directory's lock, for as
// long as it is open: the process running it is the memory system, and a
// CLI run on the same machine reaches the store through it or not at all.
//
// Every call is a tools.ToolRunner.Dispatch, so it is judged by the
// operator's rules and recorded as a span before this type sees the
// outcome. What the server adds around that is the run a graph would
// have had: a session per connection that the spans are keyed by and the
// memory writes branch under, and the completion step that carries each
// write into its group.
type MemoryServer struct {
	store  *memory.Store
	runner *tools.ToolRunner
	rec    observability.Recorder
	server *sdk.Server

	// calls serializes tool calls across the connection. A connection is
	// one thread as far as the store is concerned, so its writes share
	// one run branch, and a write's fork, commit and merge are separate
	// store operations that another call on the same branch must not
	// interleave with. Reads queue behind writes for simplicity, at the
	// cost of waiting out an ask in flight.
	calls sync.Mutex

	// sessions maps each client session to the id its spans and branches
	// carry. Entries are never removed: a stdio server has exactly one
	// session, and it ends when the process does.
	mu       sync.Mutex
	sessions map[*sdk.ServerSession]string
}

// NewMemoryServer builds the server over store, judging every call by
// rules and recording every verdict through rec.
//
// The tools are the memory package's own constructors, registered into a
// fresh tools.Registry exactly as cmd/agentworker registers them for a
// run, so this server and a graph run dispatch the same handlers under
// the same names. search and embed are the store's own keyword search
// and the write-time embedder, or nil for the reasons ReadMemoryTool and
// UpdateMemoryTool give.
//
// rules is applied as given. memory.DefaultRules is not layered in,
// because it allows one group's own access and a client is not in a
// group: which groups a client may touch is the operator's to say, and
// a machine with no rules fails closed to an ask on every call.
func NewMemoryServer(store *memory.Store, search memory.Searcher, embed memory.Embedder, rules permissions.RuleSet, rec observability.Recorder) (*MemoryServer, error) {
	if store == nil {
		return nil, errors.New("mcp: NewMemoryServer needs a store")
	}
	reg := tools.NewRegistry()
	for _, t := range []tools.Tool{
		memory.LoadMemoryTool(store),
		memory.ReadMemoryTool(search),
		memory.UpdateMemoryTool(store, embed),
	} {
		if err := reg.Register(t); err != nil {
			return nil, fmt.Errorf("mcp: registering memory tools: %w", err)
		}
	}
	runner, err := tools.NewToolRunner(reg, rules, rec)
	if err != nil {
		return nil, fmt.Errorf("mcp: %w", err)
	}

	s := &MemoryServer{
		store:    store,
		runner:   runner,
		rec:      rec,
		sessions: map[*sdk.ServerSession]string{},
	}
	// The SDK's own log lines are dropped: what it would log it also
	// returns from Serve, and stderr is the operator's to read.
	s.server = sdk.NewServer(&sdk.Implementation{Name: "agentworker-memory", Version: "dev"},
		&sdk.ServerOptions{Logger: slog.New(slog.DiscardHandler)})
	for _, name := range reg.Names() {
		t, _ := reg.Get(name)
		s.server.AddTool(&sdk.Tool{
			Name:        t.Name,
			Description: t.Description,
			InputSchema: t.Parameters,
		}, s.handle(t.Name))
	}
	return s, nil
}

// Serve speaks the protocol on in and out, newline-delimited JSON-RPC,
// until the client disconnects or ctx ends. A CLI passes its stdin and
// stdout, a test passes the ends of two pipes.
//
// in is closed when the session ends, and it has to be: the SDK's Close
// waits for its read loop, and the read loop returns only when the
// stream it is blocked on does, so a reader it could not close would
// hold a cancelled Serve open until the client happened to write. out is
// never closed, since closing a process's stdout is not this server's
// call to make, which is the SDK's own choice for its stdio transport.
func (s *MemoryServer) Serve(ctx context.Context, in io.ReadCloser, out io.Writer) error {
	return s.server.Run(ctx, &sdk.IOTransport{Reader: in, Writer: nopCloser{out}})
}

type nopCloser struct{ io.Writer }

func (nopCloser) Close() error { return nil }

// handle returns the SDK handler for one registered tool. It decodes the
// arguments, names the session, dispatches, settles the connection's
// memory branch, and renders the outcome.
//
// A failed call is split by who can fix it. A failure the caller can fix,
// a denial, arguments a tool refused, or a write that conflicted with
// another writer's (see settle), is returned inside the result with
// isError set, which is the protocol's way of handing a tool's error to
// the model that made the call, and this package's own client shows that
// to an agent loop as correctable. Everything else is a protocol error: a
// timeout, a handler that failed at its own work such as a closed store,
// a branch that could not be merged or discarded for any other reason,
// and arguments that are not a JSON object. Put in isError, a timeout
// would reach the model as an invitation to make the same abandoned call
// again, which is the opposite of what tools.TimeoutError is for. As
// protocol errors they fail the call the way a server that died does.
func (s *MemoryServer) handle(name string) sdk.ToolHandler {
	return func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		args, err := decodeArguments(req.Params.Arguments)
		if err != nil {
			return nil, err
		}
		session, err := s.sessionID(req.Session)
		if err != nil {
			return nil, err
		}
		ctx = engine.WithThreadID(ctx, session)

		s.calls.Lock()
		defer s.calls.Unlock()

		writes, callErr := s.dispatch(ctx, req.Session, tools.Call{Tool: name, Args: args})
		if err := s.settle(ctx, session, callErr); err != nil {
			// A failed call's own error is the caller's to fix only when
			// settling added nothing to it. A call that succeeded can still
			// fail here, and settle marks the one such failure the caller
			// can fix, a merge conflict.
			if (callErr != nil && err != callErr) || !correctable(err) {
				return nil, err
			}
			return &sdk.CallToolResult{
				IsError: true,
				Content: []sdk.Content{&sdk.TextContent{Text: err.Error()}},
			}, nil
		}
		text, err := json.Marshal(writes)
		if err != nil {
			return nil, fmt.Errorf("encoding %s's result: %w", name, err)
		}
		return &sdk.CallToolResult{
			Content:           []sdk.Content{&sdk.TextContent{Text: string(text)}},
			StructuredContent: writes,
		}, nil
	}
}

// correctable reports whether err is a failure the caller can fix by
// changing the call: a denial, or arguments the tool refused. It reads the
// error's type and never its text, the rule internal/tools sets.
func correctable(err error) bool {
	var denied *tools.DeniedError
	var invalid *tools.ArgumentError
	return errors.As(err, &denied) || errors.As(err, &invalid)
}

// dispatch runs one call through the chokepoint and resolves an ask
// verdict, which Dispatch hands back for its caller to act on because
// only the caller knows how to reach a person.
//
// Here the person is behind the client, and the protocol's elicitation is
// how a server puts a question to them mid-request. A client that
// advertises it is asked, and the answer finishes the call through
// tools.ToolRunner.Finish with the real outcome: approved or not, and how
// long the person took. That is the same Ask span a resumed graph run
// records. A client that does not advertise elicitation cannot be asked,
// and the ask becomes a denial that names the rule to write, so that
// every decision this server cannot get a person for turns into a rule an
// operator can (issue #111).
func (s *MemoryServer) dispatch(ctx context.Context, ss *sdk.ServerSession, call tools.Call) (engine.Writes, error) {
	writes, ask, err := s.runner.Dispatch(ctx, call)
	if err != nil || ask == nil {
		return writes, err
	}
	asked := time.Now()

	if !elicits(ss) {
		return nil, s.abandon(ctx, *ask, asked,
			fmt.Sprintf("%s, and this client does not support elicitation, so nobody can be asked: %s", askReason(*ask), remedy(*ask)))
	}

	elicitCtx, cancel := context.WithTimeout(ctx, AskExpiry)
	defer cancel()
	res, err := ss.Elicit(elicitCtx, &sdk.ElicitParams{
		Message:         fmt.Sprintf("agentworker asks: allow %s(%s)? %s", ask.Tool, ask.Surface, askReason(*ask)),
		RequestedSchema: approvalSchema,
	})
	if err != nil {
		return nil, s.abandon(ctx, *ask, asked, fmt.Sprintf("%s, and the question got no answer: %v", askReason(*ask), err))
	}
	outcome := observability.AskOutcome{Approved: res.Action == "accept", Latency: time.Since(asked)}
	return s.runner.Finish(ctx, call, *ask, outcome)
}

// surfaceArg names, per memory tool, the argument its Surface is made of:
// what a rule for the tool matches, and so what a call whose surface is
// empty left out. update_memory is absent because its surface always
// holds the slash between group and tier, so it is never empty. The
// choices are the memory package's (each tool's Surface in
// memory/tools.go), and TestEmptySurfaceRemedyNamesTheArgumentEachSurface
// Reads pins this table to them.
var surfaceArg = map[string]string{
	"load_memory": "group",
	"read_memory": "query",
}

// remedy is what the denial tells the operator to do about a call nobody
// could be asked about. For a call with a surface it is the rule that
// allows exactly that call, with the grammar's metacharacters escaped so
// what is pasted into the file allows this call and not a wildcard of it.
// For a call whose surface is empty there is no such rule: the exact
// pattern for an empty surface is no pattern, and the rule renders bare,
// which allows every call to the tool. So an empty surface gets no rule
// at all, and instead the name of the argument the surface is made of,
// which is what the call left out.
//
// The rule is printed as the rules file takes it, in block form as a
// double-quoted scalar, because the surface is whatever the call carried
// and the flow form, allow: [rule], breaks on the ordinary contents of a
// query: a comma splits it into two rules, and a closing bracket, a " #",
// a ": ", a brace or a newline each fail the parse. strconv.Quote writes
// only escapes YAML's double-quoted scalar reads the same way (\n, \t,
// \", \\, \xNN, \uNNNN), and TestMemoryServerDenialPrintsARuleThat
// LoadsBack proves the printed text loads back through the file's own
// strict parser for each of those contents.
func remedy(ask tools.Ask) string {
	if ask.Surface == "" {
		return fmt.Sprintf("the call's surface is empty, so no rule names exactly this call and none is suggested: a rule for %s matches its %q argument, which this call left out", ask.Tool, surfaceArg[ask.Tool])
	}
	rule := permissions.Rule{Tool: ask.Tool, Pattern: ExactPattern(ask.Surface)}
	return "to allow it, add to permissions.yaml:\nallow:\n  - " + strconv.Quote(rule.String())
}

// elicits reports whether the client on ss said at initialize that it
// can put a question to its user.
func elicits(ss *sdk.ServerSession) bool {
	p := ss.InitializeParams()
	return p != nil && p.Capabilities != nil && p.Capabilities.Elicitation != nil
}

// askReason says why the call needed a person, in the terms the rule set
// uses: the ask rule that matched, or that nothing did.
func askReason(ask tools.Ask) string {
	if ask.Rule == "" {
		return fmt.Sprintf("no rule matches %s(%s)", ask.Tool, ask.Surface)
	}
	return fmt.Sprintf("rule %q asks about %s(%s)", ask.Rule, ask.Tool, ask.Surface)
}

// abandon records that an ask was raised and never answered, and returns
// the denial the caller reports. The span is the shape ExpireApprovals
// records for a park nobody answered in time: VerdictAsk, Abandoned, and
// the wait measured from when the verdict came back. It is the honest
// shape for a client that cannot be asked as much as for one that never
// answered, since in both the question existed and no person decided,
// and it is what keeps the call visible to the permission advisor
// instead of dropped for lack of a decision.
//
// A wait that measures as zero cannot be recorded, since the span format
// reads a zero wait as a question that expired the instant it was raised,
// and a call whose span cannot be recorded fails, the way Dispatch fails
// one, rather than proceeding untraced.
func (s *MemoryServer) abandon(ctx context.Context, ask tools.Ask, asked time.Time, reason string) error {
	threadID, _ := engine.ThreadID(ctx)
	rule, err := parsedRule(ask.Rule)
	if err != nil {
		return fmt.Errorf("tool %q: %w", ask.Tool, err)
	}
	span := observability.Span{
		SessionID: threadID,
		Tool:      ask.Tool,
		Surface:   ask.Surface,
		Verdict:   permissions.VerdictAsk,
		Rule:      rule,
		Abandoned: true,
		Waited:    time.Since(asked),
	}
	if _, err := s.rec.Record(ctx, span); err != nil {
		return fmt.Errorf("tool %q: recording span: %w", ask.Tool, err)
	}
	return &tools.DeniedError{Tool: ask.Tool, Surface: ask.Surface, Rule: rule, Reason: reason}
}

// parsedRule recovers the rule an Ask carries as text. Empty is the
// engine's default ask with nothing configured to name, and comes back
// nil, which is how observability.Span.Rule records that case.
func parsedRule(text string) (*permissions.Rule, error) {
	if text == "" {
		return nil, nil
	}
	rule, err := permissions.ParseRule(text)
	if err != nil {
		return nil, fmt.Errorf("the ask's rule %q no longer parses: %w", text, err)
	}
	return &rule, nil
}

// settle completes the connection's memory run for one call, the way
// cmd/agentworker completes a graph run: the branch update_memory wrote
// on is merged into its group when the call succeeded and discarded when
// it did not. A graph run settles once, at its end. Here each call is the
// whole run, because a client that writes and then reads has to see what
// it wrote, and the read tools serve the group.
//
// callErr is the call's own error and is what comes back unless settling
// fails. A branch that could not be listed or merged is left where it is
// and the next call's settle sweeps it, which is the replay the store's
// idempotent Merge and Discard are built for.
//
// A merge conflict means another connection changed the same key while
// this write was in flight. The CLI keeps a conflicted branch for a
// person, since an inbox will one day carry it. A client mid-request has
// no inbox and a kept branch would conflict again on every later write
// from this connection, so the branch is discarded and the error says
// what collided and to read the group again before retrying.
func (s *MemoryServer) settle(ctx context.Context, session string, callErr error) error {
	// The call's outcome is decided; a client cancelling now must not
	// strand a write half merged.
	ctx = context.WithoutCancel(ctx)
	runs, err := s.store.RunsForThread(ctx, session)
	if err != nil {
		return errors.Join(callErr, fmt.Errorf("listing this connection's memory branches, so nothing was merged into the group: %w", err))
	}
	for _, run := range runs {
		if callErr != nil {
			if err := s.store.Discard(ctx, run); err != nil {
				return errors.Join(callErr, fmt.Errorf("discarding memory branch %s: %w", run.Branch, err))
			}
			continue
		}
		err := s.store.Merge(ctx, run)
		var conflict *memory.MergeConflictError
		switch {
		case err == nil:
		case errors.As(err, &conflict):
			if derr := s.store.Discard(ctx, run); derr != nil {
				return errors.Join(err, fmt.Errorf("discarding the conflicting branch %s: %w", run.Branch, derr))
			}
			// The one settling failure the caller can fix. Another writer
			// moved the group first, and what fixes it is what the
			// message says: read the group again and retry the write,
			// which a model can do. Reportedf puts it in isError, and the
			// agent loop's cap on consecutive failed turns bounds a
			// model that keeps colliding. Every other settling failure
			// is the store's, and stays a protocol error.
			return tools.Reportedf("the write conflicts with what group %q accumulated meanwhile, so it was discarded; read the group again and retry: %w", run.Group, err)
		default:
			return fmt.Errorf("merging the write into group %q, so the write is on branch %s and not in the group: %w", run.Group, run.Branch, err)
		}
	}
	return callErr
}

// sessionID names the session ss's spans are keyed by and its memory
// writes branch under: "mcp:<client name>:<random>", the shape issue #111
// chose so the span store sees one more session and needs no new field.
// The client name is what the client said it was at initialize, and may
// be empty. The random part is what keeps two connections from one
// client apart, and it is new on every connection, so a client that
// reconnects starts a new session (the trace fragments, as #111 accepts).
func (s *MemoryServer) sessionID(ss *sdk.ServerSession) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id, ok := s.sessions[ss]; ok {
		return id, nil
	}
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("naming the session: %w", err)
	}
	client := ""
	if p := ss.InitializeParams(); p != nil && p.ClientInfo != nil {
		client = p.ClientInfo.Name
	}
	id := fmt.Sprintf("mcp:%s:%x", client, b)
	s.sessions[ss] = id
	return id, nil
}

// decodeArguments reads a call's arguments as the map a Handler takes.
// The SDK hands a plain handler the raw JSON; nothing and null are no
// arguments, and anything that is not an object is refused before
// dispatch, since no tool here takes one.
func decodeArguments(raw any) (map[string]any, error) {
	var data []byte
	switch a := raw.(type) {
	case nil:
		return map[string]any{}, nil
	case map[string]any:
		return a, nil
	case json.RawMessage:
		data = a
	default:
		encoded, err := json.Marshal(a)
		if err != nil {
			return nil, fmt.Errorf("arguments: %w", err)
		}
		data = encoded
	}
	var args map[string]any
	if err := json.Unmarshal(data, &args); err != nil {
		return nil, fmt.Errorf("arguments are not a JSON object: %w", err)
	}
	if args == nil {
		return map[string]any{}, nil
	}
	return args, nil
}
