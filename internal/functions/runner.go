package functions

import (
	"context"
	"fmt"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// Func is one builtin. It receives its declared arguments already read from
// state, keyed by the name the node's Args map assigns them, and returns
// the channel writes it produces along with the route label to leave by.
//
// A builtin with only one way out may return an empty label, the same
// convention engine.Result.Route uses: the executor infers the sole edge.
type Func func(args map[string]any) (engine.Writes, string, error)

// Runner dispatches a function node to the builtin named in n.Function.Fn,
// looked up in the registry it was built with. It implements engine.Runner,
// so it is what a Registry registers for engine.KindFunction.
type Runner struct {
	funcs map[string]Func
}

// NewRunner returns a Runner that dispatches to funcs. Most callers pass
// Builtins(), possibly with entries added or overridden first; a test that
// only needs a couple of stubs can pass its own map instead.
func NewRunner(funcs map[string]Func) *Runner {
	return &Runner{funcs: funcs}
}

// Run implements engine.Runner.
func (r *Runner) Run(ctx context.Context, n *engine.Node, s *engine.State) (engine.Result, error) {
	if n.Function == nil {
		return engine.Result{}, fmt.Errorf("functions: node %q is kind %q, not a function node", n.ID, n.Kind)
	}

	fn, ok := r.funcs[n.Function.Fn]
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

	writes, route, err := fn(args)
	if err != nil {
		return engine.Result{}, fmt.Errorf("functions: builtin %q (node %q): %w", n.Function.Fn, n.ID, err)
	}
	return engine.Result{Writes: writes, Route: route}, nil
}
