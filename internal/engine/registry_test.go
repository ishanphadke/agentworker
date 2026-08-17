package engine

import (
	"context"
	"strings"
	"testing"
)

// stubRunner is a minimal backend that records whether it ran, standing in
// for a real function/tool/model/agent runner in registry tests.
type stubRunner struct {
	ran bool
	res Result
	err error
}

func (s *stubRunner) Run(ctx context.Context, n *Node, st *State) (Result, error) {
	s.ran = true
	return s.res, s.err
}

// Every runtime kind but human gets its own backend, and a node of that
// kind must reach it and no other.
func TestRegistryDispatchesEachKindToItsOwnBackend(t *testing.T) {
	kinds := []NodeKind{KindFunction, KindTool, KindModel, KindAgent}

	backends := map[NodeKind]*stubRunner{}
	reg := NewRegistry()
	for _, k := range kinds {
		b := &stubRunner{res: Result{Route: k.String()}}
		backends[k] = b
		reg.Register(k, b)
	}

	for _, kind := range kinds {
		t.Run(kind.String(), func(t *testing.T) {
			for _, b := range backends {
				b.ran = false
			}

			res, err := reg.Run(context.Background(), &Node{ID: "n", Kind: kind}, nil)
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if res.Route != kind.String() {
				t.Errorf("route = %q, want %q", res.Route, kind.String())
			}
			for other, b := range backends {
				if b.ran != (other == kind) {
					t.Errorf("backend for %q ran = %v, want %v", other, b.ran, other == kind)
				}
			}
		})
	}
}

// The executor parks on a human node rather than ever running it, so one
// reaching the registry is a bug worth a clear error, not silent
// acceptance, even if a backend happens to be registered for it.
func TestRegistryRejectsAHumanNode(t *testing.T) {
	reg := NewRegistry().Register(KindHuman, &stubRunner{})

	_, err := reg.Run(context.Background(), &Node{ID: "review", Kind: KindHuman}, nil)
	if err == nil {
		t.Fatal("a human node reaching the registry should be rejected")
	}
	if !strings.Contains(err.Error(), "human") {
		t.Errorf("want an error naming the human node, got: %v", err)
	}
}

// Nobody has built an agent backend yet, so this is the case that matters
// most in practice, not just in principle.
func TestRegistryRejectsAKindWithNoBackendRegistered(t *testing.T) {
	reg := NewRegistry().Register(KindFunction, &stubRunner{})

	_, err := reg.Run(context.Background(), &Node{ID: "plan", Kind: KindAgent}, nil)
	if err == nil {
		t.Fatal("a kind with no registered backend should be rejected")
	}
	if !strings.Contains(err.Error(), "agent") {
		t.Errorf("want an error naming the missing kind, got: %v", err)
	}
}

// The registry's whole reason to exist is to drop into Executor{Runner: reg}
// in place of a hand-written stub, dispatching a real graph's nodes to
// different backends by kind.
func TestRegistryDropsIntoAnExecutor(t *testing.T) {
	const def = `
version: v1
name: dispatch
entry: build
state:
  seen: string
nodes:
  build: { kind: function, fn: compile, routes: [done] }
  ship: { kind: tool, tool: upload }
edges:
  build:
    done: ship
`
	reg := NewRegistry().
		Register(KindFunction, RunnerFunc(func(ctx context.Context, n *Node, s *State) (Result, error) {
			return Result{Route: "done", Writes: Writes{"seen": "built"}}, nil
		})).
		Register(KindTool, RunnerFunc(func(ctx context.Context, n *Node, s *State) (Result, error) {
			return Result{Writes: Writes{"seen": "shipped"}}, nil
		}))

	e, _ := newExec(t, def, reg)
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != StatusSucceeded {
		t.Errorf("status = %v, want succeeded", final.Status)
	}
	if v, _ := final.State.Get("seen"); v != "shipped" {
		t.Errorf("seen = %v, want the tool backend's write, made after the function backend's", v)
	}
}

// Run's unregistered-kind branch exists so a missing backend fails with a
// named error rather than a nil dereference. A nil backend registered under
// a real kind walked straight past that branch and dereferenced nil inside
// the super-step instead, which is the same crash arriving later and with
// nothing in the message to say which kind was miswired.
func TestRegistryRejectsANilBackend(t *testing.T) {
	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("registering a nil backend was accepted, and it will dereference nil mid-run")
		}
		if msg, ok := r.(string); !ok || !strings.Contains(msg, "tool") {
			t.Errorf("panic message = %v, want it to name the kind that was miswired", r)
		}
	}()
	NewRegistry().Register(KindTool, nil)
}
