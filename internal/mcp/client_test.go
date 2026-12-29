package mcp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/mcp/mcptest"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// mountFake mounts the fake server under name and returns the mounts and
// the server's stderr, which is where the fake announces every call it
// handles. The mounts are closed when the test ends, and a test that
// reads stderr closes them first, since the announcements are only all
// there once the process has exited.
func mountFake(t *testing.T, name string) (*Mounts, *syncBuffer) {
	t.Helper()
	stderr := &syncBuffer{}
	m, err := Mount(context.Background(), Config{Servers: map[string]Server{name: fakeServer()}}, nil, stderr)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { m.Close() })
	return m, stderr
}

// runnerOver registers every mounted tool in a fresh registry and builds
// the real ToolRunner over it, which is the only way a mounted tool is
// ever called.
func runnerOver(t *testing.T, mounted []tools.Tool, rules permissions.RuleSet, rec observability.Recorder) *tools.ToolRunner {
	t.Helper()
	reg := tools.NewRegistry()
	for _, tool := range mounted {
		if err := reg.Register(tool); err != nil {
			t.Fatalf("registering %s: %v", tool.Name, err)
		}
	}
	tr, err := tools.NewToolRunner(reg, rules, rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}
	return tr
}

func rules(t *testing.T, deny, ask, allow []string) permissions.RuleSet {
	t.Helper()
	rs, err := permissions.ParseRuleSet(deny, ask, allow)
	if err != nil {
		t.Fatalf("ParseRuleSet: %v", err)
	}
	return rs
}

func calls(stderr *syncBuffer, tool string) int {
	return strings.Count(stderr.String(), "fake-mcp-server: call "+tool+"\n")
}

func TestMountPresentsEveryRemoteToolAsATool(t *testing.T) {
	m, _ := mountFake(t, "fake")

	byName := map[string]tools.Tool{}
	for _, tool := range m.Tools() {
		byName[tool.Name] = tool
	}
	var names []string
	for name := range byName {
		names = append(names, name)
	}
	sort.Strings(names)
	want := []string{mcptest.Add, mcptest.Echo, mcptest.Fail, mcptest.Image, mcptest.Sleep}
	if !reflect.DeepEqual(names, want) {
		t.Fatalf("tools = %v, want %v", names, want)
	}

	echo := byName[mcptest.Echo]
	if echo.Description != "fake echo" {
		t.Errorf("description = %q, want the server's", echo.Description)
	}
	// The server's inputSchema, as it arrived: required is the []any JSON
	// decoding produces, which is one of the two spellings RequiredArgs
	// reads.
	if got, want := echo.Parameters["required"], []any{"text"}; !reflect.DeepEqual(got, want) {
		t.Errorf("required = %#v, want %#v", got, want)
	}
	if got, want := echo.Channels, []string{mcptest.Echo}; !reflect.DeepEqual(got, want) {
		t.Errorf("channels = %v, want the tool's own name %v", got, want)
	}
	if echo.Timeout != 0 {
		t.Errorf("timeout = %s, want the package default (zero)", echo.Timeout)
	}
}

// The mounted tool's contract is the server's schema, read through the
// same ToolRunner methods engine.ValidateContracts calls, so a graph
// calling a remote tool wrongly is refused before anything runs.
func TestMountedToolContractIsTheServersSchema(t *testing.T) {
	m, _ := mountFake(t, "fake")
	tr := runnerOver(t, m.Tools(), permissions.RuleSet{}, &spanLog{})

	n := &engine.Node{ID: "sum", Kind: engine.KindTool, Tool: &engine.ToolNode{Tool: mcptest.Add}}
	if got, want := tr.RequiredArgs(n), []string{"a", "b"}; !reflect.DeepEqual(got, want) {
		t.Errorf("RequiredArgs = %v, want %v", got, want)
	}
	if got, want := tr.Writes(n), map[string]engine.WriteKind{mcptest.Add: engine.WriteAbsolute}; !reflect.DeepEqual(got, want) {
		t.Errorf("Writes = %v, want %v", got, want)
	}
}

// The constraint agentworker-rpn was filed to record: a mounted tool is
// dispatched through the same chokepoint as a builtin. A deny rule refuses
// the call before the server hears of it and leaves a Deny span, an allow
// rule runs it and leaves an Allow span with what followed, and a call no
// rule matches is an ask that runs nothing and records nothing. The deny
// is the wildcard form Surface documents, the one that scopes a rule by
// an argument's value.
func TestMountedToolIsDispatchedThroughTheChokepoint(t *testing.T) {
	m, stderr := mountFake(t, "fake")
	rec := &spanLog{}
	tr := runnerOver(t, m.Tools(), rules(t,
		[]string{mcptest.Echo + `(*"text":"secret"*)`},
		nil,
		[]string{mcptest.Echo},
	), rec)
	ctx := engine.WithThreadID(context.Background(), "t1")

	// Denied: the scoped rule matches the fragment in the JSON surface.
	writes, ask, err := tr.Dispatch(ctx, tools.Call{Tool: mcptest.Echo, Args: map[string]any{"text": "secret"}})
	var denied *tools.DeniedError
	if !errors.As(err, &denied) {
		t.Fatalf("err = %v, want a *tools.DeniedError", err)
	}
	if writes != nil || ask != nil {
		t.Errorf("denied call produced writes %v, ask %v", writes, ask)
	}
	if denied.Surface != `{"text":"secret"}` {
		t.Errorf("denied surface = %q, want the canonical JSON of the arguments", denied.Surface)
	}

	// Allowed: the bare rule, and the server's text answer lands on the
	// tool's channel.
	writes, ask, err = tr.Dispatch(ctx, tools.Call{Tool: mcptest.Echo, Args: map[string]any{"text": "hi"}})
	if err != nil || ask != nil {
		t.Fatalf("allowed call: writes %v, ask %v, err %v", writes, ask, err)
	}
	if got, want := writes, (engine.Writes{mcptest.Echo: "echo: hi"}); !reflect.DeepEqual(got, want) {
		t.Errorf("writes = %v, want %v", got, want)
	}

	// Asked: nothing configured for fake_add, so the verdict is the
	// engine's default ask, which runs nothing and records nothing.
	writes, ask, err = tr.Dispatch(ctx, tools.Call{Tool: mcptest.Add, Args: map[string]any{"a": 1, "b": 2}})
	if err != nil || writes != nil || ask == nil {
		t.Fatalf("unmatched call: writes %v, ask %v, err %v; want an ask and nothing else", writes, ask, err)
	}
	if ask.Tool != mcptest.Add || ask.Surface != `{"a":1,"b":2}` || ask.Rule != "" {
		t.Errorf("ask = %+v, want the call with no rule named", ask)
	}

	spans := rec.all()
	if len(spans) != 2 {
		t.Fatalf("recorded %d spans, want 2 (deny, allow): %+v", len(spans), spans)
	}
	deny, allow := spans[0], spans[1]
	if deny.Verdict != permissions.VerdictDeny || deny.Tool != mcptest.Echo || deny.Surface != `{"text":"secret"}` || deny.SessionID != "t1" {
		t.Errorf("deny span = %+v", deny)
	}
	if deny.Rule == nil || deny.Rule.String() != mcptest.Echo+`(*"text":"secret"*)` {
		t.Errorf("deny span names rule %v, want the scoped deny", deny.Rule)
	}
	if allow.Verdict != permissions.VerdictAllow || allow.Outcome != observability.OutcomeRan || allow.Surface != `{"text":"hi"}` || allow.SessionID != "t1" {
		t.Errorf("allow span = %+v", allow)
	}
	if allow.Rule == nil || allow.Rule.String() != mcptest.Echo {
		t.Errorf("allow span names rule %v, want the bare allow", allow.Rule)
	}

	// The server itself is the witness for what reached it: one call,
	// the allowed one. The announcements are complete once it has exited.
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := calls(stderr, mcptest.Echo); got != 1 {
		t.Errorf("the server handled %d %s calls, want exactly the allowed one:\n%s", got, mcptest.Echo, stderr.String())
	}
	if got := calls(stderr, mcptest.Add); got != 0 {
		t.Errorf("the server handled %d %s calls, want none for a call that was only asked about:\n%s", got, mcptest.Add, stderr.String())
	}
}

// The attack the whole-object surface invites, and the rule form that
// holds against it. A deny written as one exact object,
// fake_echo({"text":"secret"}), names that object and no other, so a
// call adding an argument the server ignores, {"text":"secret","zz":1},
// is a different surface: it matched the bare allow, ran, and the server
// echoed the secret. The wildcard form Surface documents has to refuse
// every variant of the call, the exact object, the object with junk
// added, and the value nested one level down, before the server hears of
// any of them, and a call without the fragment still runs.
func TestScopedDenyOnAMountedToolCoversACallAddingAnArgument(t *testing.T) {
	m, stderr := mountFake(t, "fake")
	rec := &spanLog{}
	tr := runnerOver(t, m.Tools(), rules(t,
		[]string{mcptest.Echo + `(*"text":"secret"*)`},
		nil,
		[]string{mcptest.Echo},
	), rec)
	ctx := engine.WithThreadID(context.Background(), "t1")

	for _, args := range []map[string]any{
		{"text": "secret"},
		{"text": "secret", "zz": 1},
		{"text": "innocent", "zz": map[string]any{"text": "secret"}},
	} {
		writes, ask, err := tr.Dispatch(ctx, tools.Call{Tool: mcptest.Echo, Args: args})
		var denied *tools.DeniedError
		if !errors.As(err, &denied) {
			t.Errorf("%s: writes %v, ask %v, err %v; want the scoped deny to refuse it", Surface(args), writes, ask, err)
		}
	}
	writes, ask, err := tr.Dispatch(ctx, tools.Call{Tool: mcptest.Echo, Args: map[string]any{"text": "hi", "zz": 1}})
	if err != nil || ask != nil || !reflect.DeepEqual(writes, engine.Writes{mcptest.Echo: "echo: hi"}) {
		t.Errorf("a call without the fragment: writes %v, ask %v, err %v; want the bare allow to run it", writes, ask, err)
	}

	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := calls(stderr, mcptest.Echo); got != 1 {
		t.Errorf("the server handled %d %s calls, want exactly the innocent one:\n%s", got, mcptest.Echo, stderr.String())
	}
	for i, span := range rec.all() {
		want := permissions.VerdictDeny
		if i == 3 {
			want = permissions.VerdictAllow
		}
		if span.Verdict != want {
			t.Errorf("span %d = %+v, want verdict %s", i, span, want)
		}
	}
}

// The other direction. An allow written as one exact object is a grant
// of that call and nothing wider, which is what "agent resume --grant"
// writes: the same call with an argument added matches no rule and is
// the engine's default ask, so a model cannot widen a grant by decorating
// the call it was given.
func TestExactAllowOnAMountedToolCoversOnlyThatObject(t *testing.T) {
	m, stderr := mountFake(t, "fake")
	tr := runnerOver(t, m.Tools(), rules(t, nil, nil, []string{mcptest.Echo + `({"text":"hi"})`}), &spanLog{})
	ctx := engine.WithThreadID(context.Background(), "t1")

	writes, ask, err := tr.Dispatch(ctx, tools.Call{Tool: mcptest.Echo, Args: map[string]any{"text": "hi"}})
	if err != nil || ask != nil || !reflect.DeepEqual(writes, engine.Writes{mcptest.Echo: "echo: hi"}) {
		t.Fatalf("the granted call: writes %v, ask %v, err %v", writes, ask, err)
	}
	writes, ask, err = tr.Dispatch(ctx, tools.Call{Tool: mcptest.Echo, Args: map[string]any{"text": "hi", "zz": 1}})
	if err != nil || writes != nil || ask == nil {
		t.Fatalf("the decorated call: writes %v, ask %v, err %v; want an ask and nothing run", writes, ask, err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := calls(stderr, mcptest.Echo); got != 1 {
		t.Errorf("the server handled %d %s calls, want only the granted one:\n%s", got, mcptest.Echo, stderr.String())
	}
}

func TestMountedToolStructuredContentWins(t *testing.T) {
	m, _ := mountFake(t, "fake")
	tr := runnerOver(t, m.Tools(), rules(t, nil, nil, []string{mcptest.Add}), &spanLog{})
	ctx := engine.WithThreadID(context.Background(), "t1")

	writes, _, err := tr.Dispatch(ctx, tools.Call{Tool: mcptest.Add, Args: map[string]any{"a": 2, "b": 3}})
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	// The structured object rather than its text rendering beside it, and
	// the number is the float64 JSON decoding produces.
	if got, want := writes, (engine.Writes{mcptest.Add: map[string]any{"sum": 5.0}}); !reflect.DeepEqual(got, want) {
		t.Errorf("writes = %#v, want %#v", got, want)
	}
}

// A result the server flags as an error fails the call: the span says the
// allowed call failed, and the error is not a denial. It is an
// *tools.ArgumentError, the server having said through isError that the
// caller can see and correct it, so an agent loop shows it to the model
// rather than failing the node.
func TestMountedToolErrorResultFailsTheCall(t *testing.T) {
	m, _ := mountFake(t, "fake")
	rec := &spanLog{}
	tr := runnerOver(t, m.Tools(), rules(t, nil, nil, []string{mcptest.Fail}), rec)
	ctx := engine.WithThreadID(context.Background(), "t1")

	writes, _, err := tr.Dispatch(ctx, tools.Call{Tool: mcptest.Fail, Args: map[string]any{"text": "file is locked by another process"}})
	// Verbatim, because this is what a model reads: it says the tool
	// reported the error and does not claim the arguments caused it.
	if want := `tool "fake_fail" reported an error: file is locked by another process`; err == nil || err.Error() != want {
		t.Fatalf("err = %v, want exactly %q", err, want)
	}
	var denied *tools.DeniedError
	if errors.As(err, &denied) {
		t.Errorf("a failed call came back as a denial: %v", err)
	}
	var invalid *tools.ArgumentError
	if !errors.As(err, &invalid) || invalid.Tool != mcptest.Fail {
		t.Errorf("err = %#v, want an *tools.ArgumentError stamped with the tool, so a loop shows the model what the server said", err)
	}
	if writes != nil {
		t.Errorf("writes = %v, want none", writes)
	}
	spans := rec.all()
	if len(spans) != 1 || spans[0].Verdict != permissions.VerdictAllow || spans[0].Outcome != observability.OutcomeFailed {
		t.Errorf("spans = %+v, want one allow span whose outcome is failed", spans)
	}
}

// A call that never got a result, here because the server is gone, is a
// transport failure the model cannot fix, so it must not come back as the
// correctable kind an isError result does.
func TestMountedToolTransportFailureIsNotCorrectable(t *testing.T) {
	m, _ := mountFake(t, "fake")
	tr := runnerOver(t, m.Tools(), rules(t, nil, nil, []string{mcptest.Echo}), &spanLog{})
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	ctx := engine.WithThreadID(context.Background(), "t1")

	_, _, err := tr.Dispatch(ctx, tools.Call{Tool: mcptest.Echo, Args: map[string]any{"text": "hi"}})
	if err == nil {
		t.Fatal("Dispatch on a closed session succeeded")
	}
	var invalid *tools.ArgumentError
	if errors.As(err, &invalid) {
		t.Errorf("err = %v, want a transport failure to stay fatal rather than read as correctable", err)
	}
}

func TestMountedToolRefusesContentItCannotCarry(t *testing.T) {
	m, _ := mountFake(t, "fake")
	tr := runnerOver(t, m.Tools(), rules(t, nil, nil, []string{mcptest.Image}), &spanLog{})
	ctx := engine.WithThreadID(context.Background(), "t1")

	writes, _, err := tr.Dispatch(ctx, tools.Call{Tool: mcptest.Image, Args: map[string]any{}})
	if err == nil || !strings.Contains(err.Error(), "returned image content") {
		t.Fatalf("err = %v, want a refusal naming the content kind", err)
	}
	if writes != nil {
		t.Errorf("writes = %v, want nothing carried into a channel", writes)
	}
}

// The per-tool timeout applies to a mounted tool unchanged: the runner
// abandons the call, the span records that the allowed call timed out,
// and the error is the runner's own TimeoutError.
func TestMountedToolRunsUnderTheToolTimeout(t *testing.T) {
	m, _ := mountFake(t, "fake")
	var mounted []tools.Tool
	for _, tool := range m.Tools() {
		if tool.Name == mcptest.Sleep {
			tool.Timeout = 200 * time.Millisecond
		}
		mounted = append(mounted, tool)
	}
	rec := &spanLog{}
	tr := runnerOver(t, mounted, rules(t, nil, nil, []string{mcptest.Sleep}), rec)
	ctx := engine.WithThreadID(context.Background(), "t1")

	start := time.Now()
	_, _, err := tr.Dispatch(ctx, tools.Call{Tool: mcptest.Sleep, Args: map[string]any{"ms": 1000}})
	var timedOut *tools.TimeoutError
	if !errors.As(err, &timedOut) {
		t.Fatalf("err = %v, want a *tools.TimeoutError", err)
	}
	if elapsed := time.Since(start); elapsed > 800*time.Millisecond {
		t.Errorf("the call was abandoned after %s, want around the 200ms timeout and well short of the server's 1s", elapsed)
	}
	spans := rec.all()
	if len(spans) != 1 || spans[0].Outcome != observability.OutcomeTimedOut {
		t.Errorf("spans = %+v, want one allow span whose outcome is timed_out", spans)
	}
}

// The runner abandons a call that overruns its timeout, and the SDK
// cancels it on the server: its call() sends notifications/cancelled for
// the request when the caller's context ends (v1.6.0 mcp/transport.go),
// the server cancels the handler, and a handler honouring its context
// stops. The fake announces that on stderr, which is the witness the
// cancellation reached the server and was acted on: a slept-through call
// would have answered "woke" instead. The abandoned session.CallTool
// flushes that notification on a goroutine the runner has let go of, so
// the test waits for the witness rather than assuming it beat this line.
//
// Once the server's handler has stopped, Close, which closes the
// server's stdin and waits for it to exit, returns promptly: well under
// the SDK's five-second grace before it escalates to a signal, and
// nowhere near the ten seconds the abandoned call asked to sleep. A
// server still running its handler would hold its own shutdown for the
// graceful-close wait and cost Close the whole grace.
func TestCloseReturnsPromptlyAfterAnAbandonedCall(t *testing.T) {
	m, stderr := mountFake(t, "fake")
	var mounted []tools.Tool
	for _, tool := range m.Tools() {
		if tool.Name == mcptest.Sleep {
			tool.Timeout = 200 * time.Millisecond
		}
		mounted = append(mounted, tool)
	}
	tr := runnerOver(t, mounted, rules(t, nil, nil, []string{mcptest.Sleep}), &spanLog{})

	_, _, err := tr.Dispatch(engine.WithThreadID(context.Background(), "t1"), tools.Call{Tool: mcptest.Sleep, Args: map[string]any{"ms": 10000}})
	var timedOut *tools.TimeoutError
	if !errors.As(err, &timedOut) {
		t.Fatalf("err = %v, want a *tools.TimeoutError", err)
	}

	witness := "fake-mcp-server: cancelled " + mcptest.Sleep + "\n"
	deadline := time.Now().Add(4 * time.Second)
	for !strings.Contains(stderr.String(), witness) {
		if time.Now().After(deadline) {
			t.Fatalf("the server never saw the cancellation, so the call ran on unwatched:\n%s", stderr.String())
		}
		time.Sleep(5 * time.Millisecond)
	}

	start := time.Now()
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("Close took %s after the call was cancelled, want well under the SDK's 5s grace", elapsed)
	}
}

func TestMountRefusesTwoServersOfferingOneToolName(t *testing.T) {
	exited := filepath.Join(t.TempDir(), "exited")
	first := fakeServer()
	first.Args = append(first.Args, mcptest.ExitFile, exited)

	_, err := Mount(context.Background(), Config{Servers: map[string]Server{
		"a": first,
		"b": fakeServer(),
	}}, nil, &syncBuffer{})
	if err == nil {
		t.Fatal("two servers offering the same tool mounted, so a call naming it could reach either")
	}
	for _, want := range []string{`"a"`, `"b"`, mcptest.Add} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("err = %v, want it to mention %s", err, want)
		}
	}
	// The server that did start was closed on the way out, or it would be
	// a process nothing owns.
	if _, err := os.Stat(exited); err != nil {
		t.Errorf("the first server is still running after Mount failed: %v", err)
	}
}

// A server offering a name the caller's build reserves is refused when
// that server lists it, whatever the run registers, and the server is
// closed on the way out.
func TestMountRefusesAToolNamedLikeAReservedOne(t *testing.T) {
	exited := filepath.Join(t.TempDir(), "exited")
	srv := fakeServer()
	srv.Args = append(srv.Args, mcptest.ExitFile, exited, mcptest.AlsoOffer, "load_memory")

	_, err := Mount(context.Background(), Config{Servers: map[string]Server{"fake": srv}},
		map[string]string{"load_memory": "a memory tool"}, &syncBuffer{})
	if err == nil {
		t.Fatal("a server offering a reserved name mounted")
	}
	for _, want := range []string{`server "fake"`, `"load_memory"`, "reserves", "a memory tool"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("err = %v, want it to mention %s", err, want)
		}
	}
	if _, err := os.Stat(exited); err != nil {
		t.Errorf("the server is still running after Mount refused it: %v", err)
	}
	// The same server under a build that reserves nothing by that name
	// mounts, so the refusal is the reservation and not the name.
	m, err := Mount(context.Background(), Config{Servers: map[string]Server{"fake": srv}}, nil, &syncBuffer{})
	if err != nil {
		t.Fatalf("Mount with nothing reserved: %v", err)
	}
	m.Close()
}

// A tool whose name the rule grammar cannot spell is ungovernable: no
// deny, ask or allow can name it, every call to it is the default ask,
// and a grant written for it is a rule the grants file can never load
// again, which is how "agent resume --grant" once bricked a thread. So a
// server offering one is refused the moment it lists it, before the next
// server starts, naming the server, the tool and the character, and is
// closed on the way out. Each name here fails the grammar in its own way:
// a colon, a slash, a space, a letter outside ASCII, whitespace the
// parser would trim into a different name, and a parenthesis the parser
// would read as a pattern on a shorter name.
func TestMountRefusesAToolNoRuleCanName(t *testing.T) {
	for _, tc := range []struct {
		name string
		char string
	}{
		{"a:b", "':'"},
		{"fs/read", "'/'"},
		{"with space", "' '"},
		{"üñí", "'ü'"},
		{" padded", "' '"},
		{"a(b)", "'('"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exited := filepath.Join(t.TempDir(), "exited")
			srv := fakeServer()
			srv.Args = append(srv.Args, mcptest.ExitFile, exited, mcptest.AlsoOffer, tc.name)

			m, err := Mount(context.Background(), Config{Servers: map[string]Server{"fake": srv}}, nil, &syncBuffer{})
			if err == nil {
				names := []string{}
				for _, tool := range m.Tools() {
					names = append(names, tool.Name)
				}
				m.Close()
				t.Fatalf("a server offering %q mounted with tools %q, and no permission rule can name that tool", tc.name, names)
			}
			for _, want := range []string{`server "fake"`, fmt.Sprintf("%q", tc.name), tc.char, "no permission rule can name"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("err = %v, want it to mention %s", err, want)
				}
			}
			if _, err := os.Stat(exited); err != nil {
				t.Errorf("the server is still running after Mount refused it: %v", err)
			}
		})
	}
}

func TestMountRefusesAServerThatDoesNotStart(t *testing.T) {
	_, err := Mount(context.Background(), Config{Servers: map[string]Server{
		"broken": {Command: filepath.Join(t.TempDir(), "no-such-server")},
	}}, nil, &syncBuffer{})
	if err == nil {
		t.Fatal("a server that cannot start mounted")
	}
	if !strings.Contains(err.Error(), `starting server "broken"`) || !strings.Contains(err.Error(), "no-such-server") {
		t.Errorf("err = %v, want it to name the server and its command", err)
	}
}

func TestMountWithNoServersMountsNothing(t *testing.T) {
	m, err := Mount(context.Background(), Config{}, nil, &syncBuffer{})
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	if got := m.Tools(); len(got) != 0 {
		t.Errorf("tools = %v, want none", got)
	}
	if err := m.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

func TestCloseEndsTheServers(t *testing.T) {
	exited := filepath.Join(t.TempDir(), "exited")
	srv := fakeServer()
	srv.Args = append(srv.Args, mcptest.ExitFile, exited)
	m, err := Mount(context.Background(), Config{Servers: map[string]Server{"fake": srv}}, nil, &syncBuffer{})
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { m.Close() })
	if _, err := os.Stat(exited); err == nil {
		t.Fatal("the server exited before Close")
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := os.Stat(exited); err != nil {
		t.Errorf("the server is still running after Close: %v", err)
	}
	// Idempotent, so a composition root's deferred Close after an
	// explicit one is not an error.
	if err := m.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
}

// Surface is the arguments as canonical JSON, so a scoped rule reads as
// the call it gates and a value cannot pose as a second argument.
func TestSurface(t *testing.T) {
	for _, tc := range []struct {
		name string
		args map[string]any
		want string
	}{
		{"none", nil, "{}"},
		{"empty", map[string]any{}, "{}"},
		{"sorted", map[string]any{"b": 1, "a": "x"}, `{"a":"x","b":1}`},
		{"nested", map[string]any{"q": map[string]any{"z": []any{1, "two"}, "y": true}}, `{"q":{"y":true,"z":[1,"two"]}}`},
		{"quoted", map[string]any{"a": "b=1", "b": 2}, `{"a":"b=1","b":2}`},
		{"html", map[string]any{"t": "a<b&c>"}, `{"t":"a<b&c>"}`},
		{"numbers", map[string]any{"i": int64(1e18), "f": 1.5}, `{"f":1.5,"i":1000000000000000000}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Surface(tc.args); got != tc.want {
				t.Errorf("Surface(%v) = %q, want %q", tc.args, got, tc.want)
			}
		})
	}
	// A value that will not encode is said so, rather than an empty
	// surface a bare rule would still match silently.
	if got := Surface(map[string]any{"c": make(chan int)}); !strings.HasPrefix(got, "<arguments not encodable as JSON: ") {
		t.Errorf("Surface of an unencodable value = %q", got)
	}
}

// A rule printed for a person to copy has to match the surface it was
// printed for, and only that. Each value here breaks a verbatim copy in
// its own way: < and & would be rendered as \u003c and \u0026 by a
// Marshal-built surface, a backslash in the surface is consumed by the
// grammar's \\ escape so the copy misses its own surface, a star in the
// surface is a wildcard in the copy, and a parenthesis has to survive
// ParseRule. The printed rule is checked three ways: it parses, it
// matches the surface the same call produces, and it allows that call
// through the real runner, plus that the star is not a wildcard.
func TestPrintedRuleMatchesItsOwnSurface(t *testing.T) {
	m, _ := mountFake(t, "fake")
	for _, v := range []string{`a<b&c>`, `back\slash`, `star*here`, `paren)close`} {
		t.Run(v, func(t *testing.T) {
			args := map[string]any{"text": v}
			surface := Surface(args)
			printed := permissions.Rule{Tool: mcptest.Echo, Pattern: ExactPattern(surface)}.String()
			rule, err := permissions.ParseRule(printed)
			if err != nil {
				t.Fatalf("printed rule %s does not parse: %v", printed, err)
			}
			if !permissions.Match(rule.Pattern, surface) {
				t.Errorf("printed rule %s does not match surface %s", printed, surface)
			}
			tr := runnerOver(t, m.Tools(), rules(t, nil, nil, []string{printed}), &spanLog{})
			writes, ask, err := tr.Dispatch(engine.WithThreadID(context.Background(), "t1"), tools.Call{Tool: mcptest.Echo, Args: args})
			if err != nil || ask != nil || !reflect.DeepEqual(writes, engine.Writes{mcptest.Echo: "echo: " + v}) {
				t.Errorf("under allow: [%s], the call it was printed for: writes %v, ask %v, err %v", printed, writes, ask, err)
			}
			if permissions.Match(rule.Pattern, `{"text":"starXhere"}`) {
				t.Errorf("printed rule %s matches a different surface: the star was copied as a wildcard", printed)
			}
		})
	}
}

// A server's stderr reaches the destination one prefixed line per write,
// however the process chunked it, and a last unterminated line is not
// lost.
func TestServerStderrPrefixesWholeLines(t *testing.T) {
	var dst syncBuffer
	s := &serverStderr{name: "docs", w: &dst}
	for _, chunk := range []string{"starting ", "up\nlisten", "ing\n", "bye"} {
		if _, err := s.Write([]byte(chunk)); err != nil {
			t.Fatalf("Write: %v", err)
		}
	}
	if got, want := dst.String(), "mcp docs: starting up\nmcp docs: listening\n"; got != want {
		t.Errorf("before flush:\n%q\nwant:\n%q", got, want)
	}
	s.flush()
	if got, want := dst.String(), "mcp docs: starting up\nmcp docs: listening\nmcp docs: bye\n"; got != want {
		t.Errorf("after flush:\n%q\nwant:\n%q", got, want)
	}
	// Nothing left to flush, so a second flush writes nothing.
	s.flush()
	if got := dst.String(); strings.Count(got, "bye") != 1 {
		t.Errorf("a second flush wrote again:\n%q", got)
	}
}

// What a mounted server writes to stderr carries its name, so the run's
// stderr says which server spoke.
func TestMountPrefixesServerOutputWithItsName(t *testing.T) {
	m, stderr := mountFake(t, "docs")
	tr := runnerOver(t, m.Tools(), rules(t, nil, nil, []string{mcptest.Echo}), &spanLog{})
	if _, _, err := tr.Dispatch(engine.WithThreadID(context.Background(), "t1"), tools.Call{Tool: mcptest.Echo, Args: map[string]any{"text": "x"}}); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	m.Close()
	if !strings.Contains(stderr.String(), "mcp docs: fake-mcp-server: call fake_echo\n") {
		t.Errorf("stderr:\n%s", stderr.String())
	}
}

// Which tools are safe to call twice is the operator's to say, per tool,
// and a name the server does not offer is a typo worth refusing: the tool
// meant would otherwise go on asking.
func TestRepeatableIsWhatTheConfigurationNames(t *testing.T) {
	server := Server{Command: os.Args[0], Args: []string{mcptest.Arg}, Repeatable: []string{mcptest.Echo}}
	m, err := Mount(context.Background(), Config{Servers: map[string]Server{"fake": server}}, nil, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	for _, tool := range m.Tools() {
		if want := tool.Name == mcptest.Echo; tool.Repeatable != want {
			t.Errorf("%s repeatable = %v, want %v", tool.Name, tool.Repeatable, want)
		}
	}

	server.Repeatable = []string{"fake_ecoh"}
	if m, err := Mount(context.Background(), Config{Servers: map[string]Server{"fake": server}}, nil, io.Discard); err == nil || !strings.Contains(err.Error(), "fake_ecoh") {
		if m != nil {
			m.Close()
		}
		t.Errorf("a repeatable tool the server does not offer: %v, want it refused by name", err)
	}
}
