package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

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
