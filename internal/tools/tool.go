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
type Tool struct {
	Name        string
	Description string

	// Parameters is the tool's JSON Schema, for the model layer and the
	// future UI's component palette. ToolRunner does not interpret it.
	Parameters map[string]any

	Surface func(args map[string]any) string
	Handler func(ctx context.Context, args map[string]any) (engine.Writes, error)
}

func (t Tool) validate() error {
	if t.Name == "" {
		return fmt.Errorf("tool has no name")
	}
	if t.Surface == nil {
		return fmt.Errorf("tool %q supplies no Surface func: internal/permissions matches against Surface and never inspects arguments, so a tool without one cannot be gated", t.Name)
	}
	if t.Handler == nil {
		return fmt.Errorf("tool %q has no Handler", t.Name)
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
