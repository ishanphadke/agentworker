// Package subgraphs holds the first-party subgraph definitions this
// build ships and the engine.Resolver that serves them.
//
// A shipped step is a subgraph rather than a Go tool, and the difference
// is visibility rather than packaging. A tool is one opaque dispatch: one
// permission check, one span, and the engine cannot see inside. A Go tool
// that ran an executor behind that dispatch would hide its model calls
// from budgets and its memory writes from their own permission surfaces,
// which is the second dispatch path the architecture forbids. A subgraph
// inlines at load time, so every step inside it is an ordinary node:
// separately checkpointed, separately gated, separately spanned, and
// parkable if an ask fires halfway through.
//
// Nothing here needs anything from the engine that was not already there.
// engine.Resolver's own doc says callers decide what a source means, so
// serving "builtin:" from an embedded file is a composition-root
// decision, and the definitions are ordinary YAML the same loader reads
// off disk.
package subgraphs

import (
	"embed"
	"fmt"
	"io/fs"
	"sort"
	"strings"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// Prefix marks a source as naming a definition this build ships rather
// than a file on disk.
const Prefix = "builtin:"

//go:embed *.yaml
var definitions embed.FS

// Resolver serves a source of the form "builtin:<name>" from the
// definitions this build ships, and hands every other source to Next.
//
// The layering is the point. An author writes "source: builtin:ingest"
// and gets a step they did not have to vendor, while every relative path
// keeps meaning what it meant, resolved by Next against the file system.
// A Next of nil is legal and serves shipped definitions only, which is
// what a caller with no file system to fall back on wants.
type Resolver struct {
	Next engine.Resolver
}

var _ engine.Resolver = Resolver{}

// Resolve implements engine.Resolver. A shipped definition is parsed and
// not validated, the same contract every resolver has: a subgraph is
// checked as part of the graph it gets pasted into, never on its own.
func (r Resolver) Resolve(source string) (*engine.Graph, error) {
	name, shipped := strings.CutPrefix(source, Prefix)
	if !shipped {
		if r.Next == nil {
			return nil, fmt.Errorf("source %q is not a shipped subgraph and there is nowhere else to look for it", source)
		}
		return r.Next.Resolve(source)
	}

	data, err := definitions.ReadFile(name + ".yaml")
	if err != nil {
		return nil, fmt.Errorf("this build ships no subgraph named %q, only %s", name, strings.Join(Names(), ", "))
	}
	return engine.Parse(data)
}

// Names returns every shipped definition's name, sorted, in the form a
// source names them without the prefix.
func Names() []string {
	entries, err := fs.Glob(definitions, "*.yaml")
	if err != nil {
		return nil
	}
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		out = append(out, strings.TrimSuffix(e, ".yaml"))
	}
	sort.Strings(out)
	return out
}
