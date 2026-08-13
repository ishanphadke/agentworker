package engine

import (
	"errors"
	"fmt"
	"strings"
)

// NamespaceSeparator joins a subgraph node's id to the ids of the nodes it
// brings in. Two uses of one subgraph produce distinct ids, and the
// original id stays readable in traces and error messages.
const NamespaceSeparator = "."

// Resolver loads a subgraph by the source its parent names. Callers decide
// what a source means, so the engine stays free of file system access and
// tests can resolve from a map.
type Resolver interface {
	Resolve(source string) (*Graph, error)
}

// ResolverFunc adapts a function to Resolver.
type ResolverFunc func(source string) (*Graph, error)

func (f ResolverFunc) Resolve(source string) (*Graph, error) { return f(source) }

// MaxInlineDepth bounds how deep subgraphs may nest. A subgraph that
// includes itself is caught by cycle detection, so this only guards
// against a chain long enough to suggest a mistake.
const MaxInlineDepth = 10

// Inline replaces every subgraph node with the nodes it names, returning a
// graph the executor can run. After Inline no node has KindSubgraph.
//
// The paste happens at load time, which is what keeps subgraphs out of the
// runtime entirely. Node kinds, checkpointing, threading, and budgets are
// untouched by composition because none of them ever sees a subgraph.
//
// Inline is a no-op on a graph with no subgraph nodes, and it does not
// modify its argument. r may be nil for such a graph, since nothing needs
// resolving. A graph that does name subgraphs gets an error rather than a
// panic.
//
// Load calls this in the right place. Reach for it directly only when
// inspecting the stages separately.
func Inline(g *Graph, r Resolver) (*Graph, error) {
	if r == nil && hasSubgraph(g) {
		return nil, errors.New("graph has subgraph nodes but no resolver was given")
	}
	return inline(g, r, nil)
}

func inline(g *Graph, r Resolver, stack []string) (*Graph, error) {
	if len(stack) > MaxInlineDepth {
		return nil, fmt.Errorf("subgraphs nest deeper than %d levels: %s", MaxInlineDepth, strings.Join(stack, " -> "))
	}
	if !hasSubgraph(g) {
		return g, nil
	}

	out := &Graph{
		Version:     g.Version,
		Name:        g.Name,
		Description: g.Description,
		Entry:       g.Entry,
		Channels:    append([]Channel(nil), g.Channels...),
		Retention:   g.Retention,
	}

	// rewrites maps a subgraph node's id to the id that replaces it as an
	// edge target, which is the namespaced entry of the graph pasted in.
	rewrites := map[string]string{}
	var errs []error

	for _, n := range g.Nodes {
		if n.Kind != KindSubgraph {
			out.Nodes = append(out.Nodes, n)
			continue
		}

		source := n.Subgraph.Source
		if err := checkCycle(stack, source); err != nil {
			errs = append(errs, fmt.Errorf("node %q: %w", n.ID, err))
			continue
		}

		sub, err := r.Resolve(source)
		if err != nil {
			errs = append(errs, fmt.Errorf("node %q: resolving %q: %w", n.ID, source, err))
			continue
		}

		sub, err = inline(sub, r, append(stack, source))
		if err != nil {
			errs = append(errs, fmt.Errorf("node %q: %w", n.ID, err))
			continue
		}

		nodes, edges, entry, err := paste(n, sub)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		out.Nodes = append(out.Nodes, nodes...)
		out.Edges = append(out.Edges, edges...)
		rewrites[n.ID] = entry
	}

	for _, e := range g.Edges {
		from := e.From
		// An edge block belonging to a subgraph node is dropped, because
		// that node no longer exists. Its routes are re-attached by paste
		// to the subgraph's exits.
		if _, replaced := rewrites[from]; replaced {
			continue
		}
		routes := map[string][]string{}
		for label, targets := range e.Routes {
			rewritten := make([]string, 0, len(targets))
			for _, t := range targets {
				if entry, ok := rewrites[t]; ok {
					rewritten = append(rewritten, entry)
					continue
				}
				rewritten = append(rewritten, t)
			}
			routes[label] = rewritten
		}
		out.Edges = append(out.Edges, Edge{From: from, Routes: routes})
	}

	if entry, ok := rewrites[out.Entry]; ok {
		out.Entry = entry
	}

	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return out, nil
}

// paste namespaces a subgraph's nodes and edges under the id of the node
// it replaces, applies the parent's channel mapping, and returns the id
// that now stands in for the subgraph node.
func paste(host Node, sub *Graph) (nodes []Node, edges []Edge, entry string, err error) {
	ns := func(id string) string { return host.ID + NamespaceSeparator + id }

	inputs := host.Subgraph.Inputs
	outputs := host.Subgraph.Outputs

	declared := map[string]bool{}
	for _, c := range sub.Channels {
		declared[c.Name] = true
	}
	for inner := range inputs {
		if !declared[inner] {
			return nil, nil, "", fmt.Errorf("node %q maps input %q, which subgraph %q does not declare", host.ID, inner, host.Subgraph.Source)
		}
	}
	for inner := range outputs {
		if !declared[inner] {
			return nil, nil, "", fmt.Errorf("node %q maps output %q, which subgraph %q does not declare", host.ID, inner, host.Subgraph.Source)
		}
	}

	// A channel the parent maps is read and written under the parent's
	// name, so the subgraph reaches only the state it was handed.
	rename := map[string]string{}
	for inner, outer := range inputs {
		rename[inner] = outer
	}
	for inner, outer := range outputs {
		rename[inner] = outer
	}

	for _, n := range sub.Nodes {
		n.ID = ns(n.ID)
		nodes = append(nodes, renameNodeChannels(n, rename))
	}

	for _, e := range sub.Edges {
		routes := map[string][]string{}
		for label, targets := range e.Routes {
			out := make([]string, 0, len(targets))
			for _, t := range targets {
				out = append(out, ns(t))
			}
			routes[label] = out
		}
		edges = append(edges, Edge{From: ns(e.From), Routes: routes})
	}

	return nodes, edges, ns(sub.Entry), nil
}

// renameNodeChannels rewrites channel references a node carries so they
// point at the parent's channels. Only function and tool args name
// channels today, so those are what get rewritten.
func renameNodeChannels(n Node, rename map[string]string) Node {
	if len(rename) == 0 {
		return n
	}
	switch n.Kind {
	case KindFunction:
		if n.Function != nil && n.Function.Args != nil {
			n.Function = &FunctionNode{Fn: n.Function.Fn, Args: renameArgs(n.Function.Args, rename)}
		}
	case KindTool:
		if n.Tool != nil && n.Tool.Args != nil {
			n.Tool = &ToolNode{Tool: n.Tool.Tool, Args: renameArgs(n.Tool.Args, rename)}
		}
	}
	return n
}

func renameArgs(args, rename map[string]string) map[string]string {
	out := make(map[string]string, len(args))
	for k, v := range args {
		if outer, ok := rename[v]; ok {
			out[k] = outer
			continue
		}
		out[k] = v
	}
	return out
}

func hasSubgraph(g *Graph) bool {
	for _, n := range g.Nodes {
		if n.Kind == KindSubgraph {
			return true
		}
	}
	return false
}

// checkCycle reports a subgraph that is already being inlined further up
// the chain, which would otherwise paste forever.
func checkCycle(stack []string, source string) error {
	for i, s := range stack {
		if s == source {
			return fmt.Errorf("subgraph %q includes itself: %s", source, strings.Join(append(stack[i:], source), " -> "))
		}
	}
	return nil
}
