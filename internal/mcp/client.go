package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// StartTimeout bounds one server's start: spawning the process, the
// initialize handshake, and the tools/list that follows. A server that
// cannot say what it offers in this long is not one to build a run's
// registry on, and without a bound a stuck server would hang every run
// on the machine before its first node.
const StartTimeout = 30 * time.Second

// implementation is how this process names itself to a server during
// initialize.
var implementation = &sdk.Implementation{Name: "agentworker", Version: "dev"}

// Mounts holds the sessions Mount opened and the tools it built over
// them. The tools are only usable while the Mounts is open, since each
// Handler forwards to a session, so a composition root closes it when the
// run that registered the tools is over.
type Mounts struct {
	tools    []tools.Tool
	sessions []*sdk.ClientSession
	stderrs  []*serverStderr
}

// Mount starts every server cfg names, in name order, lists each one's
// tools, and returns them as tools.Tool values ready to register beside
// the builtins. stderr receives what the servers write to theirs, one
// line at a time and each prefixed with the server's name, since a
// server that fails to start usually says why there and nowhere else,
// and two servers' lines have to be told apart.
//
// Every server starts before any run uses one. The registry a run is
// checked against has to hold every tool the run could reach, and a
// server's tools are known only once it has answered tools/list, so
// there is no lazy start that keeps the contract pass honest.
//
// A server offering a tool whose name no permission rule can spell is
// refused the moment it lists it: every call to such a tool would be the
// default ask with no rule able to deny, ask about or allow it, and a
// grant written for it would fail every later load of the grants file.
// Two servers offering a tool by the same name is refused rather than
// resolved, because a rule names a tool and a graph names a tool, and
// neither says which server it meant. So is a server offering a name in
// reserved, which maps each name the caller's build keeps for itself to
// what it is reserved for: a builtin, a memory tool, the agent loop's
// finish call. The caller passes every such name whether or not this
// particular run registers it, because the refusal exists so that one
// graph cannot reach a remote tool on one invocation and the build's own
// on another, and a name is checked the moment its server lists it,
// which is the earliest a name is known, before the next server starts.
// Any failure closes what was already started: a half-mounted set of
// servers left running would be processes nothing owns.
func Mount(ctx context.Context, cfg Config, reserved map[string]string, stderr io.Writer) (*Mounts, error) {
	m := &Mounts{}
	offeredBy := map[string]string{}
	for _, name := range cfg.names() {
		lines := &serverStderr{name: name, w: stderr}
		m.stderrs = append(m.stderrs, lines)
		session, listed, err := start(ctx, name, cfg.Servers[name], lines)
		if err != nil {
			m.Close()
			return nil, err
		}
		m.sessions = append(m.sessions, session)
		for _, t := range listed {
			if err := nameable(t.Name); err != nil {
				m.Close()
				return nil, fmt.Errorf("mcp: server %q offers a tool named %q, which no permission rule can name, so no deny, ask or allow could govern it and a grant for it would be a rule the grants file could never load: %w", name, t.Name, err)
			}
			if what, taken := reserved[t.Name]; taken {
				m.Close()
				return nil, fmt.Errorf("mcp: server %q offers a tool named %q, which this build reserves for %s, and a graph naming it must reach the same implementation on every machine", name, t.Name, what)
			}
			if other, dup := offeredBy[t.Name]; dup {
				m.Close()
				return nil, fmt.Errorf("mcp: servers %q and %q both offer a tool named %q, and a call naming it could reach either", other, name, t.Name)
			}
			offeredBy[t.Name] = name
			tool := adapt(session, name, t)
			tool.Repeatable = slices.Contains(cfg.Servers[name].Repeatable, t.Name)
			m.tools = append(m.tools, tool)
		}
		for _, repeatable := range cfg.Servers[name].Repeatable {
			if offeredBy[repeatable] != name {
				m.Close()
				return nil, fmt.Errorf("mcp: server %q is configured with %q as repeatable, and offers no tool by that name", name, repeatable)
			}
		}
	}
	return m, nil
}

// nameable reports why no permission rule could name a tool called name,
// or nil when a bare rule spells it exactly. The test is the parser's own
// rather than a copy of its charset, so it cannot drift from what
// permissions.ParseRule accepts: a name is nameable when parsing it as a
// rule gives back a bare rule for that very name. Otherwise the character
// reported is the first the parser refuses on its own, since a colon, a
// slash, a space or a parenthesis each fail as a one-character rule.
func nameable(name string) error {
	if r, err := permissions.ParseRule(name); err == nil && r.Bare() && r.Tool == name {
		return nil
	}
	for _, c := range name {
		if r, err := permissions.ParseRule(string(c)); err != nil || r.Tool != string(c) {
			return fmt.Errorf("a rule's tool name may hold letters, digits, '_', '-' and '.', not %q", c)
		}
	}
	return errors.New("a rule's tool name cannot be empty")
}

// Tools returns the mounted tools, in server-name order and then the
// order each server listed them.
func (m *Mounts) Tools() []tools.Tool {
	return append([]tools.Tool(nil), m.tools...)
}

// Close ends every session, which closes each server's stdin and waits
// for it to exit, escalating to a signal if it does not. Every session is
// closed even when an earlier one fails. Whatever a server wrote to
// stderr without a final newline is written out once it has exited.
func (m *Mounts) Close() error {
	var errs []error
	for _, s := range m.sessions {
		if err := s.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	m.sessions = nil
	for _, lines := range m.stderrs {
		lines.flush()
	}
	m.stderrs = nil
	return errors.Join(errs...)
}

// serverStderr is where one server's stderr goes: each complete line is
// written to the destination as one write, prefixed with the server's
// name, so an operator reading a run's stderr can tell which server said
// what and two servers cannot interleave mid-line.
//
// It also stands between the process and the destination on purpose.
// exec copies a child's stderr into any writer that is not a file with
// io.Copy, which hands the whole pipe to a destination that can read
// from one, and a bytes.Buffer, the destination every test passes, reads
// it by growing in place and truncating back to the length it started
// from when the pipe ends: everything the composition root itself wrote
// to that buffer meanwhile is dropped. This type reads nothing, so the
// copy arrives as plain writes and the destination keeps what it had.
type serverStderr struct {
	name string
	w    io.Writer

	mu      sync.Mutex
	partial []byte
}

func (s *serverStderr) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.partial = append(s.partial, p...)
	for {
		i := bytes.IndexByte(s.partial, '\n')
		if i < 0 {
			return len(p), nil
		}
		s.emit(s.partial[:i+1])
		s.partial = s.partial[i+1:]
	}
}

// flush writes out a last line the server never terminated.
func (s *serverStderr) flush() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.partial) == 0 {
		return
	}
	s.emit(append(s.partial, '\n'))
	s.partial = nil
}

func (s *serverStderr) emit(line []byte) {
	fmt.Fprintf(s.w, "mcp %s: %s", s.name, line)
}

// start runs one server and asks it what it offers. The process outlives
// the StartTimeout context on purpose: the bound is on getting an answer,
// and Close, not a context, is how the process ends. It is given only the
// variables passedEnv names, never this process's whole environment.
func start(ctx context.Context, name string, srv Server, stderr io.Writer) (*sdk.ClientSession, []*sdk.Tool, error) {
	ctx, cancel := context.WithTimeout(ctx, StartTimeout)
	defer cancel()

	cmd := exec.Command(srv.Command, srv.Args...)
	cmd.Env = environment(passedEnv)
	cmd.Stderr = stderr
	client := sdk.NewClient(implementation, nil)
	session, err := client.Connect(ctx, &sdk.CommandTransport{Command: cmd}, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("mcp: starting server %q (%s): %w", name, srv.Command, err)
	}

	var listed []*sdk.Tool
	for t, err := range session.Tools(ctx, nil) {
		if err != nil {
			session.Close()
			return nil, nil, fmt.Errorf("mcp: listing server %q's tools: %w", name, err)
		}
		listed = append(listed, t)
	}
	return session, listed, nil
}

// adapt presents one remote tool as a tools.Tool. Parameters is the
// server's inputSchema as it arrived, which is the map the SDK decodes
// it into on the client side, so RequiredArgs reads the server's own
// "required" list and the model layer is told the server's own schema.
// Timeout is left at the package default: a remote tool has no author
// here to say what is reasonable for it. A call the runner abandons on
// that timeout is cancelled on the server too: the SDK's call sends
// notifications/cancelled for the request when the caller's context
// ends (v1.6.0 mcp/transport.go, call), the server's SDK cancels the
// handler's context on receiving it, and a handler that honours its
// context stops. What the timeout bounds is still the run, exactly as
// tools.ToolRunner.execute says of a builtin, since a handler that
// ignores its context runs on regardless; but a server built on the SDK
// is done with the call promptly, so Close, which closes its stdin and
// waits for it to exit, returns well within the SDK's five-second grace
// rather than escalating to a signal. TestCloseReturnsPromptlyAfterAn
// AbandonedCall pins both halves.
//
// The one channel a mounted tool writes is named after the tool: what
// fetch answers lands on "fetch". Declaring it is what lets
// engine.ValidateContracts check a graph that uses the tool before
// anything runs, exactly as it checks a builtin. It is per tool rather
// than one channel shared by every mounted tool, for the reason the
// memory tools each write channels of their own: two mounted tools
// forked into one super-step would collide on a shared channel, and one
// feeding the next would overwrite the answer a later node still needs.
func adapt(session *sdk.ClientSession, server string, t *sdk.Tool) tools.Tool {
	params, _ := t.InputSchema.(map[string]any)
	return tools.Tool{
		Name:        t.Name,
		Description: t.Description,
		Parameters:  params,
		Channels:    []string{t.Name},
		Surface:     Surface,
		Handler: func(ctx context.Context, args map[string]any) (engine.Writes, error) {
			res, err := session.CallTool(ctx, &sdk.CallToolParams{Name: t.Name, Arguments: args})
			if err != nil {
				return nil, fmt.Errorf("server %q: %w", server, err)
			}
			return resultWrites(t.Name, res)
		},
	}
}

// Surface renders a call's arguments as the string permission patterns
// match against: the arguments object as canonical JSON, keys sorted and
// no whitespace, so {"url":"https://x"} is one call and a rule reads
// fetch({"url":"https://docs.example.com/intro"}).
//
// The whole object rather than one designated argument, because nobody
// here designated one: a builtin's author picks the argument a pattern
// should see, and a remote tool arrives with only its schema. Reading a
// primary argument off that schema was considered and rejected, since
// the choice would flip when the server changed its schema, and a rule
// written over the old surface would then silently stop matching, which
// is fail-open on the server's say-so. JSON is unambiguous where a
// key=value rendering is not. A value holding "b=1" cannot pose as a
// second argument, since it arrives quoted. No arguments is "{}", so a
// scoped rule can still name that case.
//
// What that means for a rule, given that a pattern is an anchored match
// over the whole string (internal/permissions/match.go):
//
//   - A pattern with no wildcard names one exact argument object and no
//     other. A call adding any argument, {"text":"secret","zz":1}, is a
//     different object. That is the right shape for an allow of one exact
//     call, which is what "agent resume --grant" writes, and the wrong
//     shape for a deny meant to cover an argument's value.
//   - To deny by one argument, wrap the fragment in wildcards:
//     fake_echo(*"text":"secret"*). It refuses every call whose surface
//     carries the fragment anywhere, including inside a nested value,
//     which for a deny is the safe direction.
//   - The same wildcard form as an allow is the unsafe direction for the
//     same reason: a nested value in some other argument satisfies it. An
//     allow scoped to a value is at most a prefix anchored at the opening
//     brace, fetch({"url":"https://docs.example.com/*), and that holds
//     only while the gated key sorts first.
//
// A value that will not encode, which state read back from a checkpoint
// never produces, renders as a bracketed note rather than nothing. The
// call is then matched by bare rules only, the same standing a builtin
// with no primary argument has, and the span says why.
func Surface(args map[string]any) string {
	if len(args) == 0 {
		return "{}"
	}
	// An encoder rather than json.Marshal, because Marshal escapes <, >
	// and & as \u003c and friends for the benefit of a browser, and the
	// surface is read by a person writing a rule and by nothing else: a
	// value of a<b&c> has to appear as itself, or the rule they copy from
	// the surface is one nobody would write by hand.
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(args); err != nil {
		return "<arguments not encodable as JSON: " + err.Error() + ">"
	}
	return strings.TrimSuffix(buf.String(), "\n")
}

// patternEscaper escapes the two characters the pattern grammar reads
// specially, in the order the grammar unreads them: a backslash first,
// so the one that escapes a star is not itself doubled afterwards.
var patternEscaper = strings.NewReplacer(`\`, `\\`, `*`, `\*`)

// ExactPattern renders surface as the permission pattern that matches
// exactly it and nothing else: the grammar's two metacharacters, * and
// \, escaped as \* and \\ (internal/permissions/match.go), everything
// else literal. It is what every rule this program prints for a person
// to copy is built with: a surface holding a star copied verbatim would
// be a wildcard, and one holding a backslash would be a rule that misses
// the very surface it was copied from.
func ExactPattern(surface string) string {
	return patternEscaper.Replace(surface)
}

// resultWrites turns what the server answered into the one channel write
// a mounted tool produces, on the channel named after the tool.
//
// A result the server flagged as an error fails the call as a
// *tools.ArgumentError, with the text the server gave as the reason, and
// the span records that the call failed rather than ran. The MCP spec
// puts a tool's execution errors inside the result with isError set
// precisely so the model that made the call can read them and correct it,
// and keeps transport and protocol failures, a server that died or a
// request that timed out, as errors of the request itself. isError is
// therefore the server declaring the failure correctable by the caller,
// which is the declaration an *tools.ArgumentError carries: only the tool
// knows, and here the tool has said. It is made through tools.Reportedf,
// so the message says the tool reported the error rather than claiming
// the arguments caused it, which the server did not say. An agent loop
// shows the text to the model, as it does a builtin's refusal, and a tool
// node fails on it the way it fails on any error, since nothing in a run
// can change a tool node's arguments. Everything else the Handler can fail
// with, a session
// that broke or a call that was abandoned, stays fatal. This is checked
// before content is, since an error result's content is the message.
//
// Structured content wins when present: it is the result the server
// meant a program to read, and the text beside it is its rendering. Text
// content is joined into one string. Any other content, an image, audio,
// or a resource, is refused rather than carried: nothing in this build
// reads a channel holding one, and resources are out of scope for this
// client, so writing the bytes anyway would put something in the state
// that no node can act on and no rule can see.
func resultWrites(channel string, res *sdk.CallToolResult) (engine.Writes, error) {
	if res.IsError {
		return nil, tools.Reportedf("%s", textOf(res.Content))
	}
	if res.StructuredContent != nil {
		return engine.Writes{channel: res.StructuredContent}, nil
	}
	for _, c := range res.Content {
		if _, ok := c.(*sdk.TextContent); !ok {
			return nil, fmt.Errorf("the server returned %s content, which this build does not carry into a channel", contentKind(c))
		}
	}
	return engine.Writes{channel: textOf(res.Content)}, nil
}

// textOf joins the text blocks of a result, one per line, skipping any
// other kind. It renders an error message and a text result alike, so an
// error a server reports beside an image is still read.
func textOf(content []sdk.Content) string {
	var parts []string
	for _, c := range content {
		if t, ok := c.(*sdk.TextContent); ok {
			parts = append(parts, t.Text)
		}
	}
	return strings.Join(parts, "\n")
}

// contentKind names a content block the way the protocol does, for an
// error a person reads.
func contentKind(c sdk.Content) string {
	switch c.(type) {
	case *sdk.ImageContent:
		return "image"
	case *sdk.AudioContent:
		return "audio"
	case *sdk.ResourceLink:
		return "resource link"
	case *sdk.EmbeddedResource:
		return "embedded resource"
	default:
		return fmt.Sprintf("%T", c)
	}
}
