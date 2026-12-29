// Package tools is the native-tool dispatch chokepoint: every call a
// ToolNode makes passes through permission evaluation, then execution, then
// tracing, in that fixed order. See README.md for the order itself and why
// it is fixed, and runner.go for the dispatcher that enforces it.
package tools

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// Tool is one native capability the ToolRunner can dispatch to.
//
// Surface builds the permission string for one call from its resolved
// arguments. Only the tool itself knows which argument, if any, is the one
// a pattern should match against. internal/permissions never inspects
// structured arguments, so a tool that returns "" here can still be
// gated by a bare rule naming it, but never by a scoped one.
//
// Handler does the work and returns the channel writes the call produced.
// It must not be called for a call permissions did not allow; ToolRunner
// enforces that, not the Handler itself.
//
// The context Handler is given carries Timeout as a deadline, and it is
// cancelled when the run is. A Handler should pass it to everything it
// calls that takes one, which is every database and network call in the
// standard library: that is what lets work in flight stop rather than
// run on unwatched. It is not what bounds the call. ToolRunner abandons
// a Handler that overruns whether or not it cooperates, because Go's
// file operations take no context at all and a stalled mount would
// otherwise block forever (see ToolRunner.execute for what abandoning
// does and does not buy).
type Tool struct {
	Name        string
	Description string

	// Parameters is the tool's JSON Schema, for the model layer and the
	// future UI's component palette. ToolRunner does not interpret it,
	// but ToolRunner.RequiredArgs reads its "required" list, so that a
	// tool states which parameters are optional in one place.
	Parameters map[string]any

	// Channels names the channels Handler writes, which is what lets
	// engine.ValidateContracts check a tool node before anything runs.
	// It is optional, the way engine.Contract itself is: a tool that
	// declares nothing is still dispatchable, and the checks that need a
	// declaration are the ones that cannot run for it.
	//
	// Only a tool whose Handler writes the same channels on every call
	// can declare them, which is every tool in this build. One choosing
	// channels from its arguments would have to leave this empty and
	// stay unchecked, the limit engine.Contract's doc names.
	Channels []string

	// Timeout bounds one call to Handler. Zero means DefaultToolTimeout,
	// and a negative value is a registration error.
	//
	// It is declared with the tool because only the tool's author knows
	// what is reasonable for it, and because a tool is dispatched from an
	// agent loop as well as from a graph node, so there is no node to
	// hang it on in every case. engine.Budget says the same from its own
	// side: a token budget only counts what a model spends generating, so
	// time inside a hanging tool is bounded here or nowhere.
	//
	// There is no way to say "no timeout", unlike engine.Expiry's Never.
	// A review step a person is expected to sit on for a week is a thing
	// a graph author asks for on purpose; a call nothing bounds is the
	// failure this field exists to close. A tool that genuinely runs long
	// says how long.
	Timeout time.Duration

	// Repeatable says that making the same call twice does no harm, which
	// is true of a tool that only reads or computes. A run whose process
	// died during such a call is continued and makes it again. During any
	// other, a person is asked first (see Notebook), so leaving this unset
	// is the safe mistake.
	Repeatable bool

	Surface func(args map[string]any) string

	// SurfaceOrRefuse is Surface for a tool that cannot always build the
	// string truthfully. An error from it refuses the call before
	// internal/permissions sees it: no rule is consulted, Handler does
	// not run, the span records a deny with no rule, and the caller gets
	// a *DeniedError carrying the reason. The surface is the one string
	// a rule is matched against, so a tool that cannot stand behind one
	// has to say so rather than offer its best guess, which would be a
	// string the rule's author never saw (agentworker-lds).
	// DocumentExtractTool has the case: a name the filesystem will not
	// confirm.
	//
	// A tool sets exactly one of Surface and SurfaceOrRefuse.
	SurfaceOrRefuse func(args map[string]any) (string, error)

	Handler func(ctx context.Context, args map[string]any) (engine.Writes, error)
}

// timeout is the bound one call to t gets: its own if it declared one,
// and the package default otherwise.
func (t Tool) timeout() time.Duration {
	if t.Timeout == 0 {
		return DefaultToolTimeout
	}
	return t.Timeout
}

// surface builds t's permission string for args through whichever of
// Surface and SurfaceOrRefuse it declared, so the dispatcher has one call
// to make and one refusal to act on.
func (t Tool) surface(args map[string]any) (string, error) {
	if t.SurfaceOrRefuse != nil {
		return t.SurfaceOrRefuse(args)
	}
	return t.Surface(args), nil
}

func (t Tool) validate() error {
	if t.Name == "" {
		return fmt.Errorf("tool has no name")
	}
	if t.Surface == nil && t.SurfaceOrRefuse == nil {
		return fmt.Errorf("tool %q supplies no Surface func: internal/permissions matches against Surface and never inspects arguments, so a tool without one cannot be gated", t.Name)
	}
	if t.Surface != nil && t.SurfaceOrRefuse != nil {
		return fmt.Errorf("tool %q supplies both Surface and SurfaceOrRefuse, and only one of them can be the string internal/permissions matches against", t.Name)
	}
	if t.Handler == nil {
		return fmt.Errorf("tool %q has no Handler", t.Name)
	}
	// A negative timeout would put the deadline in the past and abandon
	// every call before its Handler ran, which no author means. Zero is
	// the default and is not the same thing.
	if t.Timeout < 0 {
		return fmt.Errorf("tool %q declares a negative timeout %s", t.Name, t.Timeout)
	}
	for _, c := range t.Channels {
		if c == "" {
			return fmt.Errorf("tool %q declares an empty channel name, which no graph can declare", t.Name)
		}
	}
	// Registration is where the tool's author is standing, and it is the
	// last point at which a schema this cannot read can still be said
	// out loud. Past here RequiredArgs would check a node against nothing
	// and report the tool as requiring nothing at all.
	if _, err := requiredParams(t.Parameters); err != nil {
		return fmt.Errorf("tool %q has a malformed schema: %w", t.Name, err)
	}
	return nil
}

// Registry holds the native tools a ToolRunner can dispatch to, keyed by
// name.
type Registry struct {
	mu    sync.RWMutex
	tools map[string]Tool
}

// NewRegistry returns an empty Registry.
func NewRegistry() *Registry {
	return &Registry{tools: map[string]Tool{}}
}

// Register adds t, replacing any tool already registered under t.Name. It
// rejects a tool with no Surface func rather than accepting an entry
// internal/permissions can never gate.
func (r *Registry) Register(t Tool) error {
	if err := t.validate(); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tools[t.Name] = t
	return nil
}

// Get returns the tool registered under name.
func (r *Registry) Get(name string) (Tool, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	t, ok := r.tools[name]
	return t, ok
}

// Names returns every registered tool's name, sorted so callers get a
// deterministic list regardless of registration order.
func (r *Registry) Names() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.tools))
	for name := range r.tools {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}
