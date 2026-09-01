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
// A backend that returns Result.Park has to be able to resume it, and one
// that cannot is rejected here rather than when a person answers. The
// executor makes the same check against its own Runner, but that check
// cannot see this case: a Registry satisfies Resumer whatever its backends
// do, so the backend that actually parked has to be checked where the park
// crosses back out of it.
func (r *Registry) Run(ctx context.Context, n *Node, s *State) (Result, error) {
	backend, err := r.backend(n)
	if err != nil {
		return Result{}, err
	}

	res, err := backend.Run(ctx, n, s)
	if err != nil || !res.Park {
		return res, err
	}
	if _, ok := backend.(Resumer); !ok {
		return Result{}, fmt.Errorf("registry: the %q backend %T parked node %q but does not implement Resumer, so nothing could finish the call once a person answered", n.Kind, backend, n.ID)
	}
	return res, nil
}

// Resume implements Resumer by dispatching to the backend that parked, so a
// Registry drops into Executor.Runner without a park losing its way back to
// the one backend that knows how to finish it.
//
// Run rejects a park from a backend that cannot resume, so reaching here
// with one means the wiring changed between the park and the answer, which
// a park outliving its process makes possible.
func (r *Registry) Resume(ctx context.Context, n *Node, s *State, a Answer) (Result, error) {
	backend, err := r.backend(n)
	if err != nil {
		return Result{}, err
	}

	resumer, ok := backend.(Resumer)
	if !ok {
		return Result{}, fmt.Errorf("registry: the %q backend %T cannot resume node %q, though something parked it", n.Kind, backend, n.ID)
	}
	return resumer.Resume(ctx, n, s, a)
}

// AskRoutes implements Asker by dispatching to the backend registered for
// n.Kind, the same delegation Resume and RequiredArgs make and for the
// same reason: which choices a parked node offers is known to the one
// backend that parks it, and a Registry can only repeat what that backend
// says.
//
// A Registry satisfies Asker whatever its backends do, so nil here means
// the backend had nothing to say, or there is none, rather than that the
// Registry did not ask. Approve treats that silence as a route it cannot
// check, not as one it refuses.
func (r *Registry) AskRoutes(n *Node) []string {
	backend, err := r.backend(n)
	if err != nil {
		return nil
	}
	a, ok := backend.(Asker)
	if !ok {
		return nil
	}
	return a.AskRoutes(n)
}

// RequiredArgs implements Contract by dispatching to the backend
// registered for n.Kind, the same delegation Resume does and for the same
// reason: what a node reads is known to the one backend that runs it, and
// a Registry can only repeat what that backend says.
//
// A Registry satisfies Contract whatever its backends do, exactly as it
// satisfies Resumer whatever they do, so silence here means the backend
// had nothing to say rather than that the Registry did not ask.
func (r *Registry) RequiredArgs(n *Node) []string {
	c, ok := r.contract(n)
	if !ok {
		return nil
	}
	return c.RequiredArgs(n)
}

// Writes implements Contract, dispatching the way RequiredArgs does.
func (r *Registry) Writes(n *Node) map[string]WriteKind {
	c, ok := r.contract(n)
	if !ok {
		return nil
	}
	return c.Writes(n)
}

// AlwaysWrites implements CertainWriter, dispatching the way Writes does.
//
// A backend that is not a CertainWriter has not separated the writes it
// makes on every call from the ones it makes only on some routes, and a
// Registry can only repeat that silence rather than invent the
// distinction on the backend's behalf.
func (r *Registry) AlwaysWrites(n *Node) map[string]WriteKind {
	backend, err := r.backend(n)
	if err != nil {
		return nil
	}
	w, ok := backend.(CertainWriter)
	if !ok {
		return nil
	}
	return w.AlwaysWrites(n)
}

// contract returns the backend for n.Kind when it declares one.
//
// A kind with no backend, a human node, and a backend that is not a
// Contract all come back as nothing to say rather than as an error.
// Describing a node is optional, and ValidateContracts is the one place
// that decides what silence means.
func (r *Registry) contract(n *Node) (Contract, bool) {
	backend, err := r.backend(n)
	if err != nil {
		return nil, false
	}
	c, ok := backend.(Contract)
	return c, ok
}

// Describes implements Describer. RequiredArgs and Writes return one nil
// for two silences: a backend that declares no Contract for its kind, and
// a Contract asked about a capability it does not implement. Only the
// Registry knows which one it is repeating, so it says so here, and
// ValidateContracts warns on the second without tagging every node of a
// kind the first covers.
func (r *Registry) Describes(n *Node) bool {
	_, ok := r.contract(n)
	return ok
}

// backend returns the Runner registered for n.Kind.
//
// KindHuman never reaches a Runner in a real run: the executor parks on a
// human node before it becomes part of any super-step, rather than handing
// it to Run (see Executor.parkedOn). A human node arriving here anyway is a
// bug in the caller, so it is rejected rather than run or silently skipped.
//
// A kind with no registered backend, including KindAgent before anything
// builds one, fails with an error naming the kind rather than a nil-pointer
// panic or a silent no-op.
func (r *Registry) backend(n *Node) (Runner, error) {
	if n.Kind == KindHuman {
		return nil, fmt.Errorf("registry: node %q is a human node, which the executor should have parked on instead of dispatching to a runner", n.ID)
	}

	backend, ok := r.backends[n.Kind]
	if !ok {
		return nil, fmt.Errorf("registry: no runner registered for kind %q (node %q)", n.Kind, n.ID)
	}
	return backend, nil
}
