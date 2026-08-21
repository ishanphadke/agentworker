package functions

import (
	"context"
	"fmt"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// Func is one builtin's implementation. It receives its declared arguments
// already read from state, keyed by the name the node's Args map assigns
// them, and returns the channel writes it produces along with the route
// label to leave by.
//
// A builtin with only one way out may return an empty label, the same
// convention engine.Result.Route uses: the executor infers the sole edge.
type Func func(args map[string]any) (engine.Writes, string, error)

// Builtin is one entry in the library: an implementation together with the
// arguments it reads and the channels it writes.
//
// The three travel as one value because they are one fact. A table of
// contracts kept beside the table of implementations is the same thing
// declared twice, which is precisely the separation that let
// increment_attempts write a delta with nothing anywhere recording that it
// does. Registering a builtin now means filling in a struct, so the
// contract is written where the implementation is registered rather than
// somewhere a later edit can forget.
type Builtin struct {
	// Args names every argument Call reads out of the node's args map. A
	// node that leaves one of these unmapped parses and validates clean
	// today and dies mid-run with "missing arg", which is what
	// engine.ValidateContracts uses this to catch first.
	Args []string

	// Writes names every channel Call may write, on any route it can
	// take, and says whether the value is the channel's or an amount to
	// fold into it. See engine.WriteKind.
	Writes map[string]engine.WriteKind

	// Call is the implementation.
	Call Func
}

// Runner dispatches a function node to the builtin named in n.Function.Fn,
// looked up in the registry it was built with. It implements engine.Runner,
// so it is what a Registry registers for engine.KindFunction, and
// engine.Contract, so what a graph asks of a builtin can be checked before
// the graph runs.
type Runner struct {
	builtins map[string]Builtin
}

var (
	_ engine.Runner   = (*Runner)(nil)
	_ engine.Contract = (*Runner)(nil)
)

// NewRunner returns a Runner that dispatches to builtins. Most callers pass
// Builtins(), possibly with entries added or overridden first; a test that
// only needs a couple of stubs can pass its own map instead.
func NewRunner(builtins map[string]Builtin) *Runner {
	return &Runner{builtins: builtins}
}

// Run implements engine.Runner.
func (r *Runner) Run(ctx context.Context, n *engine.Node, s *engine.State) (engine.Result, error) {
	if n.Function == nil {
		return engine.Result{}, fmt.Errorf("functions: node %q is kind %q, not a function node", n.ID, n.Kind)
	}

	b, ok := r.builtins[n.Function.Fn]
	if !ok {
		return engine.Result{}, fmt.Errorf("functions: no builtin registered for %q (node %q)", n.Function.Fn, n.ID)
	}

	args := make(map[string]any, len(n.Function.Args))
	for arg, channel := range n.Function.Args {
		v, ok := s.Get(channel)
		if !ok {
			return engine.Result{}, fmt.Errorf("functions: node %q maps arg %q to channel %q, which the graph does not declare", n.ID, arg, channel)
		}
		args[arg] = v
	}

	writes, route, err := b.Call(args)
	if err != nil {
		return engine.Result{}, fmt.Errorf("functions: builtin %q (node %q): %w", n.Function.Fn, n.ID, err)
	}
	return engine.Result{Writes: writes, Route: route}, nil
}

// RequiredArgs implements engine.Contract, naming what the builtin a node
// calls will read.
//
// A node whose fn this Runner does not have returns nil, which is how a
// Contract says it has no implementation for the node at all. A builtin
// that reads nothing returns an empty slice instead, because it does
// exist; engine.ValidateContracts tells the two apart and reports them
// differently.
func (r *Runner) RequiredArgs(n *engine.Node) []string {
	b, ok := r.builtin(n)
	if !ok {
		return nil
	}
	// Built rather than returned, so an argless builtin comes back empty
	// and non-nil, and so a caller cannot edit the shared library through
	// what it was handed. Writes copies for the same two reasons.
	return append(make([]string, 0, len(b.Args)), b.Args...)
}

// Writes implements engine.Contract, naming the channels the builtin may
// write on any route it takes.
func (r *Runner) Writes(n *engine.Node) map[string]engine.WriteKind {
	b, ok := r.builtin(n)
	if !ok {
		return nil
	}
	out := make(map[string]engine.WriteKind, len(b.Writes))
	for channel, kind := range b.Writes {
		out[channel] = kind
	}
	return out
}

// builtin returns the library entry a function node names.
func (r *Runner) builtin(n *engine.Node) (Builtin, bool) {
	if n.Function == nil {
		return Builtin{}, false
	}
	b, ok := r.builtins[n.Function.Fn]
	return b, ok
}
