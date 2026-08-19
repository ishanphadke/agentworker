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

// A Registry implements Resumer whatever its backends do, so the executor's
// own park check cannot see a backend that parked and cannot finish. The
// Registry has to make that check itself, at the moment the park crosses
// back out of the backend, rather than letting it surface only once a
// person has answered it.
func TestRegistryRejectsAParkFromABackendThatCannotResume(t *testing.T) {
	reg := NewRegistry().Register(KindTool, RunnerFunc(func(ctx context.Context, n *Node, s *State) (Result, error) {
		return Result{Park: true}, nil
	}))

	_, err := reg.Run(context.Background(), &Node{ID: "risky", Kind: KindTool}, nil)
	if err == nil {
		t.Fatal("a backend that parks without implementing Resumer should be rejected")
	}
	if !strings.Contains(err.Error(), "tool") || !strings.Contains(err.Error(), "Resumer") {
		t.Errorf("error should name the kind that parked and what it is missing, got: %v", err)
	}
}

// parkingBackend parks on Run and finishes on Resume, the shape any backend
// that can stop for a person has to take once Result.Park is in play.
type parkingBackend struct{ resumed bool }

func (b *parkingBackend) Run(ctx context.Context, n *Node, s *State) (Result, error) {
	return Result{Park: true}, nil
}

func (b *parkingBackend) Resume(ctx context.Context, n *Node, s *State, a Answer) (Result, error) {
	b.resumed = true
	return Result{Route: a.Route}, nil
}

// A Registry sitting in Executor.Runner is what the executor hands an answer
// to, so it has to carry that answer down to the one backend that parked and
// to no other, the same way Run dispatches by kind.
func TestRegistryResumesThroughTheBackendThatParked(t *testing.T) {
	parked := &parkingBackend{}
	other := &parkingBackend{}
	reg := NewRegistry().Register(KindTool, parked).Register(KindFunction, other)

	node := &Node{ID: "risky", Kind: KindTool}
	res, err := reg.Run(context.Background(), node, nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !res.Park {
		t.Fatal("the backend parked but the Registry did not pass it on")
	}

	res, err = reg.Resume(context.Background(), node, nil, Answer{Node: "risky", Route: "approve"})
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if res.Route != "approve" {
		t.Errorf("route = %q, want the backend's own answer to the resume", res.Route)
	}
	if !parked.resumed {
		t.Error("the backend that parked was never resumed")
	}
	if other.resumed {
		t.Error("the answer reached a backend of another kind entirely")
	}
}

// Run rejects a park from a backend that cannot resume, so reaching Resume
// with one means the wiring changed between the park and the answer, which a
// park outliving its process makes possible. It names the kind rather than
// panicking on the failed assertion.
func TestRegistryResumeRejectsABackendThatIsNotAResumer(t *testing.T) {
	reg := NewRegistry().Register(KindTool, &stubRunner{})

	_, err := reg.Resume(context.Background(), &Node{ID: "risky", Kind: KindTool}, nil, Answer{Node: "risky", Route: "approve"})
	if err == nil {
		t.Fatal("resuming through a backend that cannot resume should be rejected")
	}
	if !strings.Contains(err.Error(), "tool") {
		t.Errorf("error should name the kind that cannot resume, got: %v", err)
	}
}
