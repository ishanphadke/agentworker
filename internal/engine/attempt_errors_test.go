package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/observability"
)

// Each attempt's message is cut to the limit a span's error is held to, so
// a verbose server cannot make a node failure, or the failed checkpoint
// that stores it, grow with every retry. The errors underneath are still
// whole.
func TestExecuteNodeFailureCapsEachAttemptsMessage(t *testing.T) {
	const def = `
version: v1
name: verbose
entry: work
nodes:
  work:
    kind: tool
    tool: web_fetch
    retry: { per_entry: 3, max_entries: 1 }
`
	huge := strings.Repeat("x", 100*1024)
	r := RunnerFunc(func(ctx context.Context, n *Node, _ *State) (Result, error) {
		return Result{}, errors.New(huge)
	})
	e, cp := newExec(t, def, r)
	_, err := e.Run(context.Background(), "t1")
	if err == nil {
		t.Fatal("every attempt failed, so the run should have")
	}
	if limit := 3*observability.MaxErrorBytes + 200; len(err.Error()) > limit {
		t.Errorf("node failure is %d bytes, over the %d three capped attempts allow", len(err.Error()), limit)
	}
	for i := 1; i <= 3; i++ {
		if !strings.Contains(err.Error(), fmt.Sprintf("attempt %d: xxx", i)) {
			t.Errorf("node failure does not carry attempt %d's message", i)
		}
	}
	got, lerr := cp.Latest(context.Background(), "t1")
	if lerr != nil {
		t.Fatalf("Latest: %v", lerr)
	}
	if got.Error != err.Error() {
		t.Errorf("failed checkpoint holds a %d-byte error, want the %d-byte one Run returned", len(got.Error), len(err.Error()))
	}
	var attempts attemptErrors
	if !errors.As(err, &attempts) || len(attempts) != 3 || len(attempts[0].err.Error()) != len(huge) {
		t.Errorf("the attempts' own errors were not kept whole")
	}
}

// errFirst is a typed error the first attempt fails with, so the test can
// show errors.As still reaching it behind the attempt that came after.
type errFirst struct{}

func (errFirst) Error() string { return "the server rejected the write: retry with mode" }

// A node that fails every attempt reports each attempt's error, not only
// the last. The first is often the one that says what went wrong, and
// the retry's own failure, built on what the first left behind, is what
// used to reach stderr alone.
func TestExecuteNodeFailureListsEveryAttemptsError(t *testing.T) {
	const def = `
version: v1
name: aggregate
entry: work
nodes:
  work:
    kind: tool
    tool: web_fetch
    retry: { per_entry: 2, max_entries: 1 }
`
	calls := 0
	r := RunnerFunc(func(ctx context.Context, n *Node, _ *State) (Result, error) {
		calls++
		if calls == 1 {
			return Result{}, errFirst{}
		}
		return Result{}, errors.New("models: response has empty content")
	})
	e, _ := newExec(t, def, r)
	_, err := e.Run(context.Background(), "t1")
	if err == nil {
		t.Fatal("both attempts failed, so the run should have")
	}
	want := `node "work" failed with no error route: node "work" failed 2 times in one entry: attempt 1: the server rejected the write: retry with mode; attempt 2: models: response has empty content`
	if err.Error() != want {
		t.Errorf("error =\n  %s\nwant\n  %s", err, want)
	}
	if !errors.As(err, new(errFirst)) {
		t.Errorf("errors.As cannot reach the first attempt's typed error through %v", err)
	}
}

// When the run-scoped ceiling stops an entry early, the attempts that did
// run in it are still all reported. Two entries that each fail twice and
// then succeed spend four of the six attempts, so the third entry gets two
// before the ceiling stops it, one short of its per-entry three.
func TestExecuteCeilingReportsTheAttemptsThatRan(t *testing.T) {
	const def = `
version: v1
name: ceiling
entry: work
nodes:
  work:
    kind: tool
    tool: web_fetch
    routes: [next]
    retry: { per_entry: 3, max_entries: 2 }
  back: { kind: function, fn: notify, routes: [next] }
edges:
  work:
    next: back
  back:
    next: work
`
	calls := 0
	r := RunnerFunc(func(ctx context.Context, n *Node, _ *State) (Result, error) {
		if n.ID == "back" {
			return Result{Route: "next"}, nil
		}
		calls++
		if calls%3 == 0 {
			return Result{Route: "next"}, nil
		}
		return Result{}, fmt.Errorf("failure on call %d", calls)
	})
	e, _ := newExec(t, def, r)
	_, err := e.Run(context.Background(), "t1")
	if err == nil {
		t.Fatal("the third entry ran out of attempts, so the run should have failed")
	}
	want := `node "work" failed with no error route: attempt 5: failure on call 7; attempt 6: failure on call 8`
	if err.Error() != want {
		t.Errorf("error =\n  %s\nwant\n  %s", err, want)
	}
}
