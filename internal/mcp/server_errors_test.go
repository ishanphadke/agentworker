package mcp

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/memory"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// throughClient calls one of the memory server's tools the way an agent
// loop in another agentworker would: through this package's own client
// adapter and a ToolRunner, so the error that comes back is the one the
// loop classifies.
func throughClient(t *testing.T, s *served, name string, args map[string]any) error {
	t.Helper()
	ctx := context.Background()
	var remote tools.Tool
	for tool, err := range s.session.Tools(ctx, nil) {
		if err != nil {
			t.Fatalf("listing the server's tools: %v", err)
		}
		if tool.Name == name {
			remote = adapt(s.session, "agentworker", tool)
		}
	}
	if remote.Name == "" {
		t.Fatalf("the server does not offer %s", name)
	}
	tr := runnerOver(t, []tools.Tool{remote}, rules(t, nil, nil, []string{name}), &spanLog{})
	_, _, err := tr.Dispatch(engine.WithThreadID(ctx, "client"), tools.Call{Tool: name, Args: args})
	return err
}

// A failure the caller fixes by changing the call crosses the protocol in
// isError and reaches the client as correctable: arguments a tool refused,
// and a denial.
func TestMemoryServerSendsCorrectableFailuresInTheResult(t *testing.T) {
	store := openStore(t)
	s := serve(t, store, allowAll(t), nil)

	for name, tc := range map[string]struct {
		tool string
		args map[string]any
		says string
	}{
		"refused arguments": {"update_memory", map[string]any{
			"group": group, "tier": "block", "label": "persona", "content": strings.Repeat("x", memory.DefaultBlockLimit+1),
		}, "update_memory"},
		"a denial": {"load_memory", map[string]any{"group": "elsewhere"}, "denied"},
	} {
		t.Run(name, func(t *testing.T) {
			err := throughClient(t, s, tc.tool, tc.args)
			var invalid *tools.ArgumentError
			if !errors.As(err, &invalid) || !invalid.Reported {
				t.Fatalf("err = %v, want a reported *tools.ArgumentError the loop shows the model", err)
			}
			if !strings.Contains(err.Error(), tc.says) {
				t.Errorf("err = %q, want it to carry the server's reason (%q)", err, tc.says)
			}
		})
	}
}

// A failure the caller cannot fix by changing the call, here a handler
// failing at its own work, crosses the protocol as an error of the request
// and reaches the client as fatal. In isError it would have been shown to
// the model as an invitation to try again.
func TestMemoryServerSendsInternalFailuresAsProtocolErrors(t *testing.T) {
	store := openStore(t)
	srv, err := NewMemoryServer(store, nil, nil, allowAll(t), &spanLog{})
	if err != nil {
		t.Fatalf("NewMemoryServer: %v", err)
	}
	s := connect(t, srv, store, &spanLog{}, nil)

	err = throughClient(t, s, "read_memory", map[string]any{"group": group, "query": "canary"})
	if err == nil {
		t.Fatal("the call succeeded with no searcher wired")
	}
	var invalid *tools.ArgumentError
	if errors.As(err, &invalid) {
		t.Errorf("err = %v, want it fatal rather than correctable", err)
	}
	if !strings.Contains(err.Error(), "no searcher wired") {
		t.Errorf("err = %q, want the server's reason carried", err)
	}
}

// A denial is the caller's to fix, but not when the server then failed to
// settle the connection's memory branches: the joined error says the store
// is broken, which no change to the call fixes, so it is a protocol error.
func TestMemoryServerSendsADenialJoinedByASettlingFailureAsProtocolError(t *testing.T) {
	store := openStore(t)
	s := serve(t, store, rules(t, []string{"load_memory"}, nil, nil), nil)
	if err := store.Close(); err != nil {
		t.Fatalf("closing the store: %v", err)
	}

	err := throughClient(t, s, "load_memory", map[string]any{"group": group})
	if err == nil {
		t.Fatal("the call succeeded")
	}
	var invalid *tools.ArgumentError
	if errors.As(err, &invalid) {
		t.Errorf("err = %v, want it fatal: the store could not be settled", err)
	}
	if !strings.Contains(err.Error(), "denied") {
		t.Errorf("err = %q, want the denial still named", err)
	}
}

// A write that conflicted with another writer's is the caller's to fix:
// read the group again and retry. It arrives through the client as a
// reported ArgumentError carrying settle's advice, not as a protocol
// error. The collision is built by hand, as TestSettleDiscardsAConflicting
// Branch explains: a branch under this connection's session holds a block
// write, and the group moves the same block before the next call settles.
func TestMemoryServerSendsAMergeConflictInTheResult(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	s := serve(t, store, allowAll(t), nil)

	// One call to learn the session id the server keys this connection by.
	if err := throughClient(t, s, "load_memory", map[string]any{"group": group}); err != nil {
		t.Fatalf("first load_memory: %v", err)
	}
	spans := s.rec.all()
	if len(spans) == 0 {
		t.Fatal("no span recorded the session")
	}
	session := spans[0].SessionID

	connRun, err := store.Fork(ctx, group, session)
	if err != nil {
		t.Fatalf("forking the connection's run: %v", err)
	}
	if _, err := store.PutBlock(ctx, connRun, memory.Origin{Thread: session}, "persona", "from the connection"); err != nil {
		t.Fatalf("PutBlock on the connection's branch: %v", err)
	}
	otherRun, err := store.Fork(ctx, group, "other")
	if err != nil {
		t.Fatalf("forking the other run: %v", err)
	}
	if _, err := store.PutBlock(ctx, otherRun, memory.Origin{Thread: "other"}, "persona", "from elsewhere"); err != nil {
		t.Fatalf("PutBlock on the other branch: %v", err)
	}
	if err := store.Merge(ctx, otherRun); err != nil {
		t.Fatalf("merging the other run: %v", err)
	}

	err = throughClient(t, s, "load_memory", map[string]any{"group": group})
	var invalid *tools.ArgumentError
	if !errors.As(err, &invalid) || !invalid.Reported {
		t.Fatalf("err = %v, want a reported *tools.ArgumentError the loop shows the model", err)
	}
	if !strings.Contains(err.Error(), "read the group again and retry") {
		t.Errorf("err = %q, want settle's advice carried to the model", err)
	}
}

func TestCorrectableReadsTheType(t *testing.T) {
	cases := map[string]struct {
		err  error
		want bool
	}{
		"denial":         {&tools.DeniedError{Tool: "x", Reason: "no"}, true},
		"argument error": {tools.Invalidf("needs a word"), true},
		"timeout":        {&tools.TimeoutError{Tool: "x"}, false},
		"plain":          {errors.New("the store is closed"), false},
		"merge conflict": {&memory.MergeConflictError{}, false},
	}
	for name, tc := range cases {
		if got := correctable(tc.err); got != tc.want {
			t.Errorf("%s: correctable = %v, want %v", name, got, tc.want)
		}
	}
}
