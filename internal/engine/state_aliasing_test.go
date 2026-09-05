package engine

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
)

// aliasGraph fans out to two nodes that both read one array channel.
// mutator runs first because step takes cur.Next in sorted order, so
// whatever it does to the state is done before watcher looks.
const aliasGraph = `
version: v1
name: alias
entry: seed
state:
  items: array
  seen: { type: array, reducer: append }
nodes:
  seed: { kind: function, fn: noop, routes: [go] }
  mutator: { kind: function, fn: noop }
  watcher: { kind: function, fn: noop }
edges:
  seed:
    go: [mutator, watcher]
`

// A node that mutates the state it was handed must not be able to change
// what its siblings in the same super-step read. They all observe the
// state as it stood at the start of the step, which is the whole of the
// Runner contract's "every node in a step sees the same input".
//
// This is what the copy does on its own, so the check is off here: the
// point is that a run nobody is watching survives a mutating node, not
// that a test catches one.
func TestNodeCannotMutateWhatItsSiblingsRead(t *testing.T) {
	undetected(t)

	r := RunnerFunc(func(ctx context.Context, n *Node, s *State) (Result, error) {
		switch n.ID {
		case "seed":
			return Result{Route: "go", Writes: Writes{"items": []any{"c", "a", "b"}}}, nil
		case "mutator":
			items, _ := s.Get("items")
			list := items.([]any)
			list[0], list[2] = list[2], list[0]
			return Result{}, nil
		default:
			items, _ := s.Get("items")
			return Result{Writes: Writes{"seen": []any{items}}}, nil
		}
	})

	e, _ := newExec(t, aliasGraph, r)
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	seen, _ := final.State.Get("seen")
	got := seen.([]any)[0]
	if !reflect.DeepEqual(got, []any{"c", "a", "b"}) {
		t.Errorf("watcher read %#v, want the state as it stood at the start of the step", got)
	}

	items, _ := final.State.Get("items")
	if !reflect.DeepEqual(items, []any{"c", "a", "b"}) {
		t.Errorf("checkpoint items = %#v, want the value seed wrote", items)
	}
}

// The copy makes a mutation harmless, which also makes it silent: the node
// believes it changed something and nothing downstream ever sees it. The
// check is what turns that back into something the author can see.
func TestMutatingTheStateIsCaught(t *testing.T) {
	r := RunnerFunc(func(ctx context.Context, n *Node, s *State) (Result, error) {
		if n.ID == "seed" {
			return Result{Route: "go", Writes: Writes{"items": []any{"c", "a", "b"}}}, nil
		}
		items, _ := s.Get("items")
		list := items.([]any)
		list[0], list[2] = list[2], list[0]
		return Result{}, nil
	})

	e, _ := newExec(t, aliasGraph, r)
	got := mutationPanic(t, e)
	if got == "" {
		t.Fatal("a node that mutated its state ran to completion unreported")
	}
	for _, want := range []string{`node "mutator"`, `channel "items"`, "Result.Writes"} {
		if !strings.Contains(got, want) {
			t.Errorf("panic message %q does not mention %s", got, want)
		}
	}
}

// The check reports a mutation whatever shape the value had, not only the
// JSON shapes a decoded checkpoint holds.
//
// Rendering the state up front rather than comparing it to the original
// it was copied from is what keeps that true independently of Clone. The
// copy now reaches a []string, so a comparison against the original would
// see this one too, but only because the copy reaches it: the rendering
// costs a string per channel under go test and owes the copy nothing, so
// the check does not quietly narrow if Clone ever falls short again.
func TestMutationThroughATypedValueIsCaught(t *testing.T) {
	r := RunnerFunc(func(ctx context.Context, n *Node, s *State) (Result, error) {
		if n.ID == "seed" {
			return Result{Route: "go", Writes: Writes{"items": []string{"c", "a", "b"}}}, nil
		}
		items, _ := s.Get("items")
		list := items.([]string)
		list[0], list[2] = list[2], list[0]
		return Result{}, nil
	})

	e, _ := newExec(t, aliasGraph, r)
	if got := mutationPanic(t, e); got == "" {
		t.Fatal("a mutation the copy could not contain went unreported")
	}
}

// Clone is what the copy above is worth, so how deep it goes is worth
// pinning rather than assuming. It reaches all the way down through
// nested []any and map[string]any, and past them: a []string used to be
// carried over by reference, which is the hole agentworker-wzc closed.
// TestCloneCopiesAValueOfAnyShape covers the shapes; this covers the
// depth.
func TestCloneReachesEveryNestedJSONValue(t *testing.T) {
	channels := []Channel{{Name: "deep", Type: TypeObject}, {Name: "typed", Type: TypeArray}}
	s := NewState(channels)
	if err := s.Merge(channels, map[string]Writes{"n": {
		"deep": map[string]any{
			"list": []any{
				map[string]any{"inner": []any{map[string]any{"leaf": 1}}},
			},
		},
		"typed": []string{"a"},
	}}); err != nil {
		t.Fatalf("Merge: %v", err)
	}

	copied := s.Clone()

	live, _ := s.Get("deep")
	leaf := live.(map[string]any)["list"].([]any)[0].(map[string]any)["inner"].([]any)[0].(map[string]any)
	leaf["leaf"] = 99

	got, _ := copied.Get("deep")
	want := map[string]any{"list": []any{map[string]any{"inner": []any{map[string]any{"leaf": 1}}}}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("copy = %#v, want the value at clone time", got)
	}

	liveTyped, _ := s.Get("typed")
	liveTyped.([]string)[0] = "changed"
	copiedTyped, _ := copied.Get("typed")
	if copiedTyped.([]string)[0] != "a" {
		t.Errorf("copy of the []string channel = %q, want the value at clone time", copiedTyped.([]string)[0])
	}
}

// undetected turns the check off for the duration of one test, following
// nowFunc's precedent for the same reason: a test that needs the
// unguarded behaviour should say so rather than route around it. Nothing
// in this package runs in parallel, so the package level flip cannot
// reach another test.
func undetected(t *testing.T) {
	t.Helper()
	was := detectMutation
	detectMutation = false
	t.Cleanup(func() { detectMutation = was })
}

// mutationPanic runs e and returns the panic a mutating node provoked, or
// an empty string when the run finished without one.
func mutationPanic(t *testing.T, e *Executor) (msg string) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			msg, _ = r.(string)
		}
	}()
	if _, err := e.Run(context.Background(), "t1"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	return ""
}

// The check has to cover every attempt, not the first one. A node whose
// mutation lives in its error path fails cleanly the first time and
// changes what it was handed on the way out of the second, and a check
// that only looked at the object attempt 0 was given would watch the
// wrong one from then on.
func TestMutatingTheStateOnARetryIsCaught(t *testing.T) {
	const def = `
version: v1
name: retrymutate
entry: work
state:
  items: array
nodes:
  work:
    kind: tool
    tool: web_fetch
    retry: { per_entry: 3, max_entries: 1 }
`
	attempts := 0
	r := RunnerFunc(func(ctx context.Context, n *Node, s *State) (Result, error) {
		attempts++
		if attempts == 1 {
			return Result{}, errors.New("failed without touching anything")
		}
		items, _ := s.Get("items")
		items.([]any)[0] = "mutated on the retry"
		return Result{}, nil
	})

	e, _ := newExec(t, def, r)
	if _, err := e.Start(context.Background(), "t1", Writes{"items": []any{"original"}}); err != nil {
		t.Fatalf("Start: %v", err)
	}

	got := mutationPanic(t, e)
	if got == "" {
		t.Fatalf("a node that mutated its state on attempt %d ran to completion unreported", attempts)
	}
	for _, want := range []string{`node "work"`, `channel "items"`, "mutated on the retry"} {
		if !strings.Contains(got, want) {
			t.Errorf("panic message %q does not mention %s", got, want)
		}
	}
}
