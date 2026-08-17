package engine

import (
	"context"
	"fmt"
)

// Registry dispatches a node to the backend registered for its NodeKind. It
// implements Runner itself, so it drops straight into Executor{Runner: reg}
// once the sibling packages that build real backends (internal/tools,
// internal/models, and so on) have something to register.
//
// A Registry is not safe for concurrent Register calls, but that only
// matters during setup. Dispatch through Run is read-only.
type Registry struct {
	backends map[NodeKind]Runner
}

// NewRegistry returns an empty Registry, ready for backends to be added
// with Register.
func NewRegistry() *Registry {
	return &Registry{backends: map[NodeKind]Runner{}}
}

// Register sets the backend that handles kind, replacing any backend
// already registered for it, and returns the Registry so calls can chain.
//
// Backends land in separate packages on separate schedules, one per kind,
// which is why this is a method that accumulates entries rather than a
// single constructor argument that would force them all to exist at once.
//
// A nil backend panics. Registering one would otherwise satisfy the lookup
// in Run and then dereference nil partway through a super-step, which is
// the failure the unregistered-kind branch exists to avoid, arriving by a
// different route and much later. This is a wiring mistake, it is made
// once at setup, and setup is where it should be heard about.
func (r *Registry) Register(kind NodeKind, backend Runner) *Registry {
	if backend == nil {
		panic(fmt.Sprintf("registry: nil backend registered for kind %q", kind))
	}
	r.backends[kind] = backend
	return r
}

// Run looks up n.Kind and calls the matching backend.
//
// KindHuman never reaches a Runner in a real run: the executor parks on a
// human node before it becomes part of any super-step, rather than handing
// it to Run (see Executor.parkedOn). A human node arriving here anyway is a
// bug in the caller, so it is rejected rather than run or silently skipped.
//
// A kind with no registered backend, including KindAgent before anything
// builds one, fails with an error naming the kind rather than a nil-pointer
// panic or a silent no-op.
func (r *Registry) Run(ctx context.Context, n *Node, s *State) (Result, error) {
	if n.Kind == KindHuman {
		return Result{}, fmt.Errorf("registry: node %q is a human node, which the executor should have parked on instead of dispatching to a runner", n.ID)
	}

	backend, ok := r.backends[n.Kind]
	if !ok {
		return Result{}, fmt.Errorf("registry: no runner registered for kind %q (node %q)", n.Kind, n.ID)
	}
	return backend.Run(ctx, n, s)
}
