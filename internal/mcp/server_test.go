package mcp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/goccy/go-yaml"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ishanphadke/agentworker/internal/memory"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/tools"
)

const group = "notes"

// keywordSearcher is the adapter cmd/agentworker wires read_memory over:
// the store's keyword search, records only.
type keywordSearcher struct{ store *memory.Store }

func (k keywordSearcher) Search(ctx context.Context, group, query string, limit int) ([]memory.Record, error) {
	hits, err := k.store.SearchKeyword(ctx, group, query, limit)
	if err != nil {
		return nil, err
	}
	recs := make([]memory.Record, len(hits))
	for i, h := range hits {
		recs[i] = h.Record
	}
	return recs, nil
}

func openStore(t *testing.T) *memory.Store {
	t.Helper()
	ctx := context.Background()
	store, err := memory.Open(ctx, t.TempDir(), memory.Options{})
	if err != nil {
		t.Fatalf("opening a memory store: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	if err := store.CreateGroup(ctx, group); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	return store
}

// served is one memory server with one fake client on it: the server
// speaking Serve's stdio-shaped protocol over two pipes, the client an
// SDK client on the other ends.
type served struct {
	store   *memory.Store
	rec     *spanLog
	session *sdk.ClientSession
	done    chan error
	closed  bool
}

// serve builds a server over a fresh store and rules, starts Serve over
// pipes, and connects a client with opts. The client is named
// "fake-client", which is the name the session id carries.
func serve(t *testing.T, store *memory.Store, rules permissions.RuleSet, opts *sdk.ClientOptions) *served {
	t.Helper()
	rec := &spanLog{}
	srv, err := NewMemoryServer(store, keywordSearcher{store}, nil, rules, rec)
	if err != nil {
		t.Fatalf("NewMemoryServer: %v", err)
	}
	return connect(t, srv, store, rec, opts)
}

func connect(t *testing.T, srv *MemoryServer, store *memory.Store, rec *spanLog, opts *sdk.ClientOptions) *served {
	t.Helper()
	clientIn, serverOut := io.Pipe()
	serverIn, clientOut := io.Pipe()
	done := make(chan error, 1)
	go func() { done <- srv.Serve(context.Background(), serverIn, serverOut) }()

	client := sdk.NewClient(&sdk.Implementation{Name: "fake-client", Version: "test"}, opts)
	session, err := client.Connect(context.Background(), &sdk.IOTransport{Reader: clientIn, Writer: clientOut}, nil)
	if err != nil {
		t.Fatalf("connecting the fake client: %v", err)
	}
	s := &served{store: store, rec: rec, session: session, done: done}
	t.Cleanup(func() {
		s.close(t)
		serverOut.Close()
	})
	return s
}

// close disconnects the client and waits for Serve to return, which it
// has to on a client disconnect, or the CLI would never exit. Once: the
// cleanup calls it after a test that already did.
func (s *served) close(t *testing.T) {
	t.Helper()
	if s.closed {
		return
	}
	s.closed = true
	s.session.Close()
	select {
	case err := <-s.done:
		if err != nil {
			t.Errorf("Serve returned %v after the client disconnected, want nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Serve did not return after the client disconnected")
	}
}

func (s *served) call(t *testing.T, tool string, args map[string]any) *sdk.CallToolResult {
	t.Helper()
	res, err := s.session.CallTool(context.Background(), &sdk.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatalf("calling %s: %v", tool, err)
	}
	return res
}

func resultText(res *sdk.CallToolResult) string {
	var parts []string
	for _, c := range res.Content {
		if tc, ok := c.(*sdk.TextContent); ok {
			parts = append(parts, tc.Text)
		}
	}
	return strings.Join(parts, "\n")
}

func structured(t *testing.T, res *sdk.CallToolResult, channel string) map[string]any {
	t.Helper()
	if res.IsError {
		t.Fatalf("the call failed: %s", resultText(res))
	}
	writes, ok := res.StructuredContent.(map[string]any)
	if !ok {
		t.Fatalf("structured content = %#v, want the channel writes as an object", res.StructuredContent)
	}
	v, ok := writes[channel].(map[string]any)
	if !ok {
		t.Fatalf("writes = %#v, want an object on %s", writes, channel)
	}
	return v
}

func liveRuns(t *testing.T, store *memory.Store) []memory.Run {
	t.Helper()
	runs, err := store.Runs(context.Background())
	if err != nil {
		t.Fatalf("Runs: %v", err)
	}
	return runs
}

func allowAll(t *testing.T) permissions.RuleSet {
	t.Helper()
	return rules(t, nil, nil, []string{"load_memory(" + group + ")", "read_memory", "update_memory(" + group + "/*)"})
}

func TestNewMemoryServerNeedsAStore(t *testing.T) {
	if _, err := NewMemoryServer(nil, nil, nil, permissions.RuleSet{}, &spanLog{}); err == nil {
		t.Fatal("a server over no store was built")
	}
}

func TestMemoryServerOffersTheThreeMemoryTools(t *testing.T) {
	s := serve(t, openStore(t), allowAll(t), nil)

	var names []string
	for tool, err := range s.session.Tools(context.Background(), nil) {
		if err != nil {
			t.Fatalf("listing tools: %v", err)
		}
		names = append(names, tool.Name)
		schema, ok := tool.InputSchema.(map[string]any)
		if !ok || schema["type"] != "object" {
			t.Errorf("%s: input schema = %#v, want the tool's own object schema", tool.Name, tool.InputSchema)
		}
	}
	sort.Strings(names)
	if want := []string{"load_memory", "read_memory", "update_memory"}; !reflect.DeepEqual(names, want) {
		t.Errorf("tools = %v, want %v", names, want)
	}
}

// The acceptance shape of issue #111: a client writes and reads the same
// group a graph run uses, every call through Dispatch, every call
// spanned under one session per connection, and every write settled into
// the group before the call answers.
func TestMemoryServerWritesAndReadsTheGroup(t *testing.T) {
	store := openStore(t)
	s := serve(t, store, allowAll(t), nil)
	ctx := context.Background()

	receipt := structured(t, s.call(t, "update_memory", map[string]any{
		"group": group, "tier": "block", "label": "persona", "content": "knows the release drill",
	}), memory.ChannelWrite)
	if receipt["label"] != "persona" || receipt["commit"] == "" || receipt["noop"] != false {
		t.Errorf("receipt = %v", receipt)
	}
	// The write is in the group, not parked on a run branch: a client that
	// reads next has to see what it wrote.
	if runs := liveRuns(t, store); len(runs) != 0 {
		t.Errorf("run branches after the call: %v, want none, the write merged", runs)
	}
	blocks, _, err := store.Snapshot(ctx, group)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if len(blocks) != 1 || blocks[0].Label != "persona" {
		t.Errorf("group blocks = %+v, want the persona block", blocks)
	}

	structured(t, s.call(t, "update_memory", map[string]any{
		"group": group, "tier": "record", "content": "the deploy needs a canary window",
	}), memory.ChannelWrite)

	loaded := structured(t, s.call(t, "load_memory", map[string]any{"group": group}), memory.ChannelBlocks)
	if loaded["persona"] != "knows the release drill" {
		t.Errorf("load_memory blocks = %v", loaded)
	}

	read := s.call(t, "read_memory", map[string]any{"group": group, "query": "canary"})
	results, _ := read.StructuredContent.(map[string]any)[memory.ChannelResults].([]any)
	if len(results) != 1 {
		t.Fatalf("read_memory results = %#v, want the one record", read.StructuredContent)
	}
	if rec, _ := results[0].(map[string]any); rec["content"] != "the deploy needs a canary window" {
		t.Errorf("record = %v", rec)
	}
	// The text content beside the structured result is the same writes,
	// for a client that reads only text.
	if !strings.Contains(resultText(read), "canary window") {
		t.Errorf("text content = %q, want the result rendered", resultText(read))
	}

	spans := s.rec.all()
	if len(spans) != 4 {
		t.Fatalf("recorded %d spans, want one per call: %+v", len(spans), spans)
	}
	for i, span := range spans {
		if span.Verdict != permissions.VerdictAllow || span.Outcome != observability.OutcomeRan {
			t.Errorf("span %d = %+v, want an allow that ran", i, span)
		}
		if !strings.HasPrefix(span.SessionID, "mcp:fake-client:") {
			t.Errorf("span %d session = %q, want mcp:<client>:<id>", i, span.SessionID)
		}
		if span.SessionID != spans[0].SessionID {
			t.Errorf("span %d is on session %q, span 0 on %q; one connection is one session", i, span.SessionID, spans[0].SessionID)
		}
	}
	if spans[0].Tool != "update_memory" || spans[0].Surface != group+"/block/persona" {
		t.Errorf("first span = %+v, want update_memory on its group/tier/label surface", spans[0])
	}
}

func TestMemoryServerDeniesByRule(t *testing.T) {
	store := openStore(t)
	s := serve(t, store, rules(t, []string{"load_memory"}, nil, []string{"load_memory(" + group + ")"}), nil)

	res := s.call(t, "load_memory", map[string]any{"group": group})
	if !res.IsError || !strings.Contains(resultText(res), `tool "load_memory" denied`) {
		t.Fatalf("result = error %v, %q; want the denial inside the result", res.IsError, resultText(res))
	}
	spans := s.rec.all()
	if len(spans) != 1 || spans[0].Verdict != permissions.VerdictDeny || spans[0].Rule == nil || spans[0].Rule.String() != "load_memory" {
		t.Errorf("spans = %+v, want one deny naming the bare deny rule", spans)
	}
}

// No rule and a client that cannot be asked: the ask becomes a denial
// that names the rule to write, and the span is the abandoned shape
// ExpireApprovals records, so the advisor still sees the question.
func TestMemoryServerAskBecomesADenialWhenTheClientCannotBeAsked(t *testing.T) {
	store := openStore(t)
	s := serve(t, store, permissions.RuleSet{}, nil)

	res := s.call(t, "load_memory", map[string]any{"group": group})
	if !res.IsError {
		t.Fatalf("an unmatched call ran with nobody to ask: %s", resultText(res))
	}
	want := "no rule matches load_memory(" + group + "), and this client does not support elicitation, so nobody can be asked: to allow it, add to permissions.yaml:\nallow:\n  - \"load_memory(" + group + ")\""
	if !strings.Contains(resultText(res), want) {
		t.Errorf("result = %q, want it to say %q", resultText(res), want)
	}
	spans := s.rec.all()
	if len(spans) != 1 {
		t.Fatalf("spans = %+v, want one", spans)
	}
	span := spans[0]
	if span.Verdict != permissions.VerdictAsk || !span.Abandoned || span.Waited <= 0 || span.Ask != nil || span.Rule != nil {
		t.Errorf("span = %+v, want an abandoned ask with a wait and no rule", span)
	}
	if span.Tool != "load_memory" || span.Surface != group {
		t.Errorf("span = %+v, want the call named", span)
	}
}

// The rule a denial names is one the operator pastes into the file, so it
// has to match exactly the surface it names: a query holding a star is
// allowed as that query, not as a wildcard over every query.
func TestMemoryServerDenialNamesARuleThatMatchesExactly(t *testing.T) {
	store := openStore(t)
	s := serve(t, store, permissions.RuleSet{}, nil)

	res := s.call(t, "read_memory", map[string]any{"group": group, "query": "star*here"})
	want := "allow:\n  - \"read_memory(star\\\\*here)\""
	if !res.IsError || !strings.Contains(resultText(res), want) {
		t.Fatalf("result = error %v, %q; want it to say %q", res.IsError, resultText(res), want)
	}
	rule, err := permissions.ParseRule(`read_memory(star\*here)`)
	if err != nil {
		t.Fatal(err)
	}
	if !permissions.Match(rule.Pattern, "star*here") || permissions.Match(rule.Pattern, "starXhere") {
		t.Errorf("the named rule matches star*here %v and starXhere %v, want exactly the first", permissions.Match(rule.Pattern, "star*here"), permissions.Match(rule.Pattern, "starXhere"))
	}
}

// A call whose surface is empty has no rule that names exactly it: the
// exact pattern for an empty surface is no pattern, so the rule renders
// bare, and a bare allow allows every call to the tool. The denial used
// to print exactly that, so load_memory({}) under no rules told the
// operator to add allow: [load_memory], which opens every group, and
// read_memory({"group":"g"}) to add allow: [read_memory], which opens
// every query. An empty surface now gets a remedy naming the argument the
// call left out, and no rule at all. The span is still the abandoned ask
// it was, so the advisor sees the question.
func TestMemoryServerDenialNamesTheMissingArgumentWhenTheSurfaceIsEmpty(t *testing.T) {
	for _, tc := range []struct {
		tool string
		args map[string]any
		arg  string
	}{
		{"load_memory", map[string]any{}, "group"},
		{"read_memory", map[string]any{"group": group}, "query"},
	} {
		t.Run(tc.tool, func(t *testing.T) {
			store := openStore(t)
			s := serve(t, store, permissions.RuleSet{}, nil)

			res := s.call(t, tc.tool, tc.args)
			if !res.IsError {
				t.Fatalf("a call with an empty surface ran under no rules: %s", resultText(res))
			}
			text := resultText(res)
			if strings.Contains(text, "allow:") {
				t.Errorf("the denial prints a rule for an empty surface, and the only rule that names it is bare:\n%s", text)
			}
			for _, want := range []string{"empty", fmt.Sprintf("%q", tc.arg)} {
				if !strings.Contains(text, want) {
					t.Errorf("the denial does not say %s:\n%s", want, text)
				}
			}
			spans := s.rec.all()
			if len(spans) != 1 || spans[0].Verdict != permissions.VerdictAsk || !spans[0].Abandoned || spans[0].Surface != "" {
				t.Errorf("spans = %+v, want one abandoned ask on the empty surface", spans)
			}
		})
	}
}

// The remedy names the argument each memory tool's Surface reads, which
// is the memory package's choice and not this one's, so the table here is
// pinned to those Surface functions: the named argument alone makes the
// surface, its absence leaves the surface empty, and update_memory is
// not in the table because its surface is never empty.
func TestEmptySurfaceRemedyNamesTheArgumentEachSurfaceReads(t *testing.T) {
	byName := map[string]tools.Tool{}
	for _, tool := range []tools.Tool{memory.LoadMemoryTool(nil), memory.ReadMemoryTool(nil), memory.UpdateMemoryTool(nil, nil)} {
		byName[tool.Name] = tool
	}
	for name, arg := range surfaceArg {
		tool, ok := byName[name]
		if !ok {
			t.Errorf("surfaceArg names %q, which the server does not serve", name)
			continue
		}
		if got := tool.Surface(map[string]any{arg: "x"}); got != "x" {
			t.Errorf("%s's surface with only %q = %q, want the argument's value", name, arg, got)
		}
		if got := tool.Surface(map[string]any{}); got != "" {
			t.Errorf("%s's surface with no arguments = %q, want empty, or the remedy never applies", name, got)
		}
	}
	for name, tool := range byName {
		if _, ok := surfaceArg[name]; ok {
			continue
		}
		if got := tool.Surface(map[string]any{}); got == "" {
			t.Errorf("%s's surface with no arguments is empty and surfaceArg has no argument to name for it", name)
		}
	}
}

// The rule a denial prints is pasted into permissions.yaml, so the text
// around it has to be YAML that loads. The flow form it used to print,
// allow: [read_memory(what is, the answer)], is not: a comma, a closing
// bracket, a " #", a ": ", a brace or a newline in the value each break
// flow syntax, and read_memory's surface is the raw query, so ordinary
// queries did. The rule is now printed in block form as a double-quoted
// scalar. Each query here breaks the flow form in its own way, plus one
// with a quote and a backslash to escape and one with the grammar's
// star; for each, the printed snippet is loaded the way the rules file
// is, strict, the rule it yields must name the query, and a second
// server under exactly that rule must then run the very call.
func TestMemoryServerDenialPrintsARuleThatLoadsBack(t *testing.T) {
	for _, query := range []string{
		"what is, the answer",
		"a]b",
		"a #b",
		"key: value",
		"{brace}",
		"line\nbreak",
		`quote"and\back`,
		"star*here",
	} {
		t.Run(query, func(t *testing.T) {
			store := openStore(t)
			s := serve(t, store, permissions.RuleSet{}, nil)
			args := map[string]any{"group": group, "query": query}

			res := s.call(t, "read_memory", args)
			if !res.IsError {
				t.Fatalf("the call ran under no rules: %s", resultText(res))
			}
			text := resultText(res)
			i := strings.Index(text, "allow:")
			if i < 0 {
				t.Fatalf("the denial prints no allow snippet:\n%s", text)
			}
			snippet := text[i:]
			var f struct {
				Allow []string `yaml:"allow"`
			}
			if err := yaml.UnmarshalWithOptions([]byte(snippet), &f, yaml.Strict()); err != nil {
				t.Fatalf("the printed snippet does not load as a rules file:\n%s\n%v", snippet, err)
			}
			if len(f.Allow) != 1 {
				t.Fatalf("the snippet loads as %q, want one rule", f.Allow)
			}
			rule, err := permissions.ParseRule(f.Allow[0])
			if err != nil {
				t.Fatalf("the loaded rule %q does not parse: %v", f.Allow[0], err)
			}
			if rule.Tool != "read_memory" || !permissions.Match(rule.Pattern, query) {
				t.Errorf("the loaded rule %s does not name read_memory(%q)", rule, query)
			}

			allowed := serve(t, store, rules(t, nil, nil, f.Allow), nil)
			res = allowed.call(t, "read_memory", args)
			spans := allowed.rec.all()
			if len(spans) != 1 || spans[0].Verdict != permissions.VerdictAllow {
				t.Errorf("under the loaded rule the call was not allowed: %s\nspans: %+v", resultText(res), spans)
			}
		})
	}
}

// elicitor is a fake client's elicitation handler: it keeps the message
// it was shown and answers as told.
type elicitor struct {
	action   string
	mu       sync.Mutex
	messages []string
}

func (e *elicitor) options() *sdk.ClientOptions {
	return &sdk.ClientOptions{ElicitationHandler: func(_ context.Context, req *sdk.ElicitRequest) (*sdk.ElicitResult, error) {
		e.mu.Lock()
		e.messages = append(e.messages, req.Params.Message)
		e.mu.Unlock()
		return &sdk.ElicitResult{Action: e.action, Content: map[string]any{}}, nil
	}}
}

func (e *elicitor) shown() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.messages...)
}

func TestMemoryServerAsksTheClientThroughElicitation(t *testing.T) {
	for _, tc := range []struct {
		action   string
		approved bool
	}{
		{"accept", true},
		{"decline", false},
		{"cancel", false},
	} {
		t.Run(tc.action, func(t *testing.T) {
			store := openStore(t)
			person := &elicitor{action: tc.action}
			s := serve(t, store, rules(t, nil, []string{"load_memory"}, nil), person.options())

			res := s.call(t, "load_memory", map[string]any{"group": group})
			if res.IsError == tc.approved {
				t.Fatalf("approved %v but result error = %v: %s", tc.approved, res.IsError, resultText(res))
			}
			if !tc.approved && !strings.Contains(resultText(res), "denied by the person asked") {
				t.Errorf("result = %q, want the person's denial", resultText(res))
			}
			shown := person.shown()
			if len(shown) != 1 || !strings.Contains(shown[0], "allow load_memory("+group+")?") || !strings.Contains(shown[0], `rule "load_memory" asks`) {
				t.Errorf("the person was shown %q, want the call and the rule that asked", shown)
			}

			spans := s.rec.all()
			if len(spans) != 1 {
				t.Fatalf("spans = %+v, want one", spans)
			}
			span := spans[0]
			if span.Verdict != permissions.VerdictAsk || span.Ask == nil || span.Ask.Approved != tc.approved || span.Ask.Latency <= 0 || span.Abandoned {
				t.Errorf("span = %+v, want an answered ask, approved %v, with a latency", span, tc.approved)
			}
			if span.Rule == nil || span.Rule.String() != "load_memory" {
				t.Errorf("span rule = %v, want the ask rule", span.Rule)
			}
		})
	}
}

// A write that fails after it forked its branch is discarded, so the
// next write from this connection does not inherit a half-done one and
// the store carries no branch nothing owns.
func TestMemoryServerDiscardsTheBranchOfAFailedWrite(t *testing.T) {
	store := openStore(t)
	s := serve(t, store, allowAll(t), nil)

	res := s.call(t, "update_memory", map[string]any{
		"group": group, "tier": "block", "label": "persona", "content": strings.Repeat("x", memory.DefaultBlockLimit+1),
	})
	if !res.IsError {
		t.Fatal("a block over its limit was written")
	}
	if runs := liveRuns(t, store); len(runs) != 0 {
		t.Errorf("run branches after the failed write: %v, want none", runs)
	}
	spans := s.rec.all()
	if len(spans) != 1 || spans[0].Outcome != observability.OutcomeFailed {
		t.Errorf("spans = %+v, want one allow that failed", spans)
	}
}

// Arguments that are not an object never reach dispatch: no tool here
// takes one, so it is a protocol error rather than a call.
func TestMemoryServerRefusesArgumentsThatAreNotAnObject(t *testing.T) {
	store := openStore(t)
	s := serve(t, store, allowAll(t), nil)

	_, err := s.session.CallTool(context.Background(), &sdk.CallToolParams{Name: "load_memory", Arguments: []any{group}})
	if err == nil || !strings.Contains(err.Error(), "not a JSON object") {
		t.Fatalf("err = %v, want a protocol error about the arguments", err)
	}
	if spans := s.rec.all(); len(spans) != 0 {
		t.Errorf("spans = %+v, want none for a call that was never dispatched", spans)
	}
	// Absent arguments are an empty object, which the tool then refuses
	// on its own terms, through dispatch.
	res, err := s.session.CallTool(context.Background(), &sdk.CallToolParams{Name: "load_memory"})
	if err != nil || !res.IsError {
		t.Fatalf("no arguments: err %v, result %+v; want the tool's own refusal inside the result", err, res)
	}
}

func TestMemoryServerNamesOneSessionPerConnection(t *testing.T) {
	store := openStore(t)
	rec := &spanLog{}
	srv, err := NewMemoryServer(store, keywordSearcher{store}, nil, allowAll(t), rec)
	if err != nil {
		t.Fatalf("NewMemoryServer: %v", err)
	}

	first := connect(t, srv, store, rec, nil)
	first.call(t, "load_memory", map[string]any{"group": group})
	first.close(t)

	second := connect(t, srv, store, rec, nil)
	second.call(t, "load_memory", map[string]any{"group": group})

	spans := rec.all()
	if len(spans) != 2 {
		t.Fatalf("spans = %+v, want one per call", spans)
	}
	if spans[0].SessionID == spans[1].SessionID {
		t.Errorf("two connections share session %q", spans[0].SessionID)
	}
	for _, span := range spans {
		if !strings.HasPrefix(span.SessionID, "mcp:fake-client:") {
			t.Errorf("session %q, want mcp:fake-client:<id>", span.SessionID)
		}
	}
}

// settle's merge-conflict arm: a connection's write that collides with
// what the group accumulated meanwhile is discarded, not left on a
// branch, and the error names the collision. The state is built by hand
// because a conflict needs the group to move between a branch's fork and
// its merge, which one connection's serialized calls never let happen on
// their own: the connection forks a branch and writes it, another writer
// moves the same block in the group, and only then does settle merge the
// connection's branch. Without the arm the conflict would fall to the
// generic merge-failure path, which leaves the branch in place, so the
// discard is the half a mutant drops.
func TestSettleDiscardsAConflictingBranch(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	rec := &spanLog{}
	srv, err := NewMemoryServer(store, keywordSearcher{store}, nil, allowAll(t), rec)
	if err != nil {
		t.Fatalf("NewMemoryServer: %v", err)
	}
	const session = "mcp:fake-client:conflict"

	// The connection's own branch, forked off the group and written but
	// not yet settled.
	connRun, err := store.Fork(ctx, group, session)
	if err != nil {
		t.Fatalf("forking the connection's run: %v", err)
	}
	if _, err := store.PutBlock(ctx, connRun, memory.Origin{Thread: session}, "persona", "from the connection"); err != nil {
		t.Fatalf("PutBlock on the connection's branch: %v", err)
	}

	// Meanwhile the group moves the same block, via another run merged in.
	otherRun, err := store.Fork(ctx, group, "other")
	if err != nil {
		t.Fatalf("forking the other run: %v", err)
	}
	if _, err := store.PutBlock(ctx, otherRun, memory.Origin{Thread: "other"}, "persona", "from elsewhere"); err != nil {
		t.Fatalf("PutBlock on the other branch: %v", err)
	}
	if err := store.Merge(ctx, otherRun); err != nil {
		t.Fatalf("merging the other run must succeed: %v", err)
	}

	// settle now merges the connection's branch and must find the
	// collision, discard the branch, and report it.
	err = srv.settle(ctx, session, nil)
	if err == nil {
		t.Fatal("settle returned nil for a conflicting write")
	}
	if !strings.Contains(err.Error(), "conflicts") || !strings.Contains(err.Error(), "discarded") {
		t.Errorf("settle error = %v, want it to say the write conflicted and was discarded", err)
	}
	var conflict *memory.MergeConflictError
	if !errors.As(err, &conflict) {
		t.Errorf("settle error does not wrap *MergeConflictError: %v", err)
	}

	// The branch is gone, so the next call does not inherit it, and the
	// group is what the other run left, untouched by the discarded write.
	runs, err := store.RunsForThread(ctx, session)
	if err != nil {
		t.Fatalf("RunsForThread: %v", err)
	}
	if len(runs) != 0 {
		t.Errorf("the conflicting branch survived settle: %v", runs)
	}
	blocks, _, err := store.Snapshot(ctx, group)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if len(blocks) != 1 || blocks[0].Label != "persona" || blocks[0].Content != "from elsewhere" {
		t.Errorf("group blocks = %+v, want only the other run's write, the discarded one gone", blocks)
	}
}

// gatedSearcher blocks in Search until its gate is closed, and announces
// on entered each time a call reaches it. It is how the serialization
// test holds one call inside dispatch while a second tries to start.
type gatedSearcher struct {
	entered chan struct{}
	gate    chan struct{}
}

func (g *gatedSearcher) Search(context.Context, string, string, int) ([]memory.Record, error) {
	g.entered <- struct{}{}
	<-g.gate
	return nil, nil
}

// The per-connection serialization s.calls provides: the SDK dispatches
// every call on its own goroutine (jsonrpc2.Async), so two calls on one
// connection would run their fork, commit, merge and settle interleaved
// were the lock gone. The lock is held across dispatch and settle, so a
// second call cannot even enter dispatch while the first holds it. A
// blocking Search pins the first call inside dispatch; the second must
// not reach Search until the first is released, and must then run.
func TestMemoryServerSerializesCallsOnAConnection(t *testing.T) {
	store := openStore(t)
	gs := &gatedSearcher{entered: make(chan struct{}, 2), gate: make(chan struct{})}
	rec := &spanLog{}
	srv, err := NewMemoryServer(store, gs, nil, allowAll(t), rec)
	if err != nil {
		t.Fatalf("NewMemoryServer: %v", err)
	}
	s := connect(t, srv, store, rec, nil)

	call := func() <-chan error {
		done := make(chan error, 1)
		go func() {
			_, err := s.session.CallTool(context.Background(), &sdk.CallToolParams{
				Name: "read_memory", Arguments: map[string]any{"group": group, "query": "x"},
			})
			done <- err
		}()
		return done
	}

	first := call()
	select {
	case <-gs.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the first call never reached Search")
	}

	second := call()
	select {
	case <-gs.entered:
		t.Fatal("a second call entered dispatch while the first held the connection: s.calls does not serialize, and two calls' settles can interleave")
	case <-time.After(500 * time.Millisecond):
	}

	// Release the first; the second may now run, and both must succeed.
	close(gs.gate)
	select {
	case <-gs.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the second call never ran after the first was released")
	}
	for i, done := range []<-chan error{first, second} {
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("call %d: %v", i, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("call %d never returned", i)
		}
	}
}

// A cancelled context ends Serve even with the client still connected,
// which is what lets an interrupt close the store and free its lock.
func TestServeEndsWhenItsContextDoes(t *testing.T) {
	store := openStore(t)
	srv, err := NewMemoryServer(store, keywordSearcher{store}, nil, allowAll(t), &spanLog{})
	if err != nil {
		t.Fatalf("NewMemoryServer: %v", err)
	}
	clientIn, serverOut := io.Pipe()
	serverIn, clientOut := io.Pipe()
	defer serverOut.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, serverIn, serverOut) }()

	client := sdk.NewClient(&sdk.Implementation{Name: "fake-client", Version: "test"}, nil)
	session, err := client.Connect(context.Background(), &sdk.IOTransport{Reader: clientIn, Writer: clientOut}, nil)
	if err != nil {
		t.Fatalf("connecting: %v", err)
	}
	defer session.Close()

	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Serve returned %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Serve did not return after its context was cancelled")
	}
}
