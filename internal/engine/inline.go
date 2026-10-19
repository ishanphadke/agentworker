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
	// exits maps a subgraph node's id to the namespaced ids of the nodes
	// its onward edge was hung on, which is what a join in this graph that
	// names the subgraph node waits on instead.
	exits := map[string][]string{}
	// own indexes this graph's own nodes in out.Nodes. Only their wait
	// lists can name a subgraph node of this graph: a pasted node's list
	// was rewritten at its own level and namespaced on the way in.
	var own []int
	// collected holds every edge before target rewriting, both the ones
	// paste produced and the parent's own.
	var collected []Edge
	var errs []error

	for _, n := range g.Nodes {
		if n.Kind != KindSubgraph {
			own = append(own, len(out.Nodes))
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

		// Whatever left the subgraph node has to be re-attached to the
		// nodes the subgraph ends on, or the parent's edge would vanish
		// with the node it belonged to.
		onward, _ := g.Edge(n.ID)

		nodes, edges, channels, entry, exit, err := paste(n, sub, onward)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		out.Nodes = append(out.Nodes, nodes...)
		out.Channels = append(out.Channels, channels...)
		collected = append(collected, edges...)
		rewrites[n.ID] = entry
		exits[n.ID] = exit
	}

	for _, i := range own {
		j, err := joinAcrossSubgraphs(out.Nodes[i], exits)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		out.Nodes[i].Join = j
	}

	for _, e := range g.Edges {
		// The edge block belonging to a subgraph node is dropped here
		// because that node no longer exists. paste has already re-hung
		// those routes on the nodes the subgraph ends at.
		if _, replaced := rewrites[e.From]; replaced {
			continue
		}
		collected = append(collected, e)
	}

	// Every edge is rewritten in one pass, including the ones paste
	// produced. Those carry the parent's raw targets, so a subgraph whose
	// exit leads into another subgraph would otherwise point at a node id
	// that inlining has already removed.
	for _, e := range collected {
		routes := make(map[string][]string, len(e.Routes))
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
		out.Edges = append(out.Edges, Edge{From: e.From, Routes: routes})
	}

	if entry, ok := rewrites[out.Entry]; ok {
		out.Entry = entry
	}

	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return out, nil
}

// The rewrite list: everything a paste has to re-point, and what it
// cannot reach.
//
// Pasting a subgraph into a parent moves every name it contains into a
// graph that already has names of its own, so each one either has to be
// re-pointed or deliberately left alone. That set was never written
// down, and three separate misses were each found by whoever hit them
// rather than by anyone reading (agentworker-jws, agentworker-m6b). This
// is the list. A field added to Node, Edge or Graph that carries a node
// id or a channel name belongs on it, and paste has to handle it before
// that field ships.
//
// Node ids, namespaced under the id of the subgraph node being replaced:
//
//   - Node.ID
//   - Node.Join.Wait, the predecessors a wait-mode join holds for
//   - Node.Join.Wait in the parent, where an entry naming the subgraph
//     node becomes the namespaced ids of the subgraph's exits, meaning
//     the nodes the parent's onward edge is hung on. A join waits on
//     arrivals and those are what arrive, so under wait mode the
//     subgraph has arrived when every exit has, which is the reading
//     that leaves the author's join modes meaning what they ordinarily
//     mean (agentworker-b59).
//   - Edge.From
//   - Edge.Routes values, the ids each label leads to
//   - Graph.Entry, which becomes the id the subgraph node is replaced by
//
// Channel names. A channel the subgraph declares is the subgraph's own:
// mapped, it becomes the parent's channel, and unmapped it becomes a
// private channel under the namespace. A name a node references that the
// subgraph does not declare is left alone and means the parent's channel
// of that name, which is the deliberate exception the last paragraph but
// one explains.
//
//   - Graph.Channels, the declarations themselves
//   - FunctionNode.Args values
//   - ToolNode.Args values
//   - ModelNode.Inputs values
//   - ModelNode.Outputs values
//   - AgentNode.Outputs values
//
// Names that look like references and are not, so rewriting them would
// be a bug:
//
//   - Node.Routes, and the keys of Edge.Routes, are labels local to the
//     node that emits them. Two subgraphs may both emit "done".
//   - FunctionNode.Fn, ToolNode.Tool, ModelNode.Model, AgentNode.Model
//     and AgentNode.Tools name implementations in the registries rather
//     than anything in the graph.
//   - ModelNode.OutputSchema property names belong to the model call.
//     ModelNode.Outputs is what maps them onto channels.
//   - The keys of an Args, Inputs or Outputs map are the node's own
//     names for its values. Only the values are channels.
//   - Graph.Version, Name, Description and Retention are the whole
//     definition's, so a pasted subgraph's copies are dropped rather
//     than merged. Retention is a policy for a run, and a run has one
//     graph.
//
// What inlining cannot reach, and will not be able to: the channel names
// a tool's or a builtin's handler returns in engine.Writes. Those are
// hardcoded Go strings that never appear in the definition, so no
// rewrite here can find them, and a node inside a subgraph whose handler
// writes "attempts" writes "attempts" whatever the subgraph mapped
// (agentworker-jws, third instance). Nothing at this layer fixes that,
// and pretending otherwise is what leaves an author debugging a run that
// wrote to a channel they never named. Leaving an undeclared reference
// bare is the escape hatch: a subgraph that has to meet such a handler
// omits the channel from its own state block and says in its header that
// the host declares it, which is what internal/subgraphs/ingest.yaml
// does with the six names its extractor, chunker and memory tool write.

// paste namespaces a subgraph's nodes and edges under the id of the node
// it replaces, applies the parent's channel mapping, and returns the id
// that now stands in for the subgraph node along with the exits it hung
// the parent's onward edge on.
//
// onward is the edge block that left the subgraph node, or nil when the
// subgraph ends the branch. It is re-hung on the subgraph's exit nodes,
// meaning the ones it never routes onward from. Dropping it instead would
// leave everything downstream unreachable without saying so, since a node
// nothing points at is not an error.
//
// The contract that makes this predictable: a subgraph meant to be chained
// declares its exit labels on its terminal nodes and leaves them without
// edges, and the parent names the same labels on its subgraph node.
func paste(host Node, sub *Graph, onward *Edge) (nodes []Node, edges []Edge, channels []Channel, entry string, exits []string, err error) {
	ns := func(id string) string { return host.ID + NamespaceSeparator + id }

	inputs := host.Subgraph.Inputs
	outputs := host.Subgraph.Outputs

	declared := map[string]bool{}
	for _, c := range sub.Channels {
		declared[c.Name] = true
	}
	for inner := range inputs {
		if !declared[inner] {
			return nil, nil, nil, "", nil, fmt.Errorf("node %q maps input %q, which subgraph %q does not declare", host.ID, inner, host.Subgraph.Source)
		}
	}
	for inner := range outputs {
		if !declared[inner] {
			return nil, nil, nil, "", nil, fmt.Errorf("node %q maps output %q, which subgraph %q does not declare", host.ID, inner, host.Subgraph.Source)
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

	// Everything else the subgraph declares is its own, and comes across
	// as a private channel under the namespace. Without this the pasted
	// graph held the parent's declarations alone, so a subgraph channel
	// the parent had not thought to declare failed to load, and one it had
	// declared for its own purposes was shared by accident. Two uses of a
	// subgraph get separate copies for the same reason they get separate
	// node ids.
	for _, c := range sub.Channels {
		if _, mapped := rename[c.Name]; mapped {
			continue
		}
		rename[c.Name] = ns(c.Name)
		channels = append(channels, Channel{Name: ns(c.Name), Type: c.Type, Reducer: c.Reducer})
	}

	for _, n := range sub.Nodes {
		n.ID = ns(n.ID)
		n.Join = namespaceJoin(n.Join, ns)
		nodes = append(nodes, renameNodeChannels(n, rename))
	}

	// Indexed by the namespaced id so an inherited route can be merged into
	// the block a node already has rather than producing a second one. Two
	// blocks for one node is invalid, and validation says so against the
	// pasted graph, so a duplicate is appended untouched rather than folded
	// away here.
	at := map[string]int{}
	for _, e := range sub.Edges {
		routes := map[string][]string{}
		for label, targets := range e.Routes {
			out := make([]string, 0, len(targets))
			for _, t := range targets {
				out = append(out, ns(t))
			}
			routes[label] = out
		}
		from := ns(e.From)
		if _, seen := at[from]; !seen {
			at[from] = len(edges)
		}
		edges = append(edges, Edge{From: from, Routes: routes})
	}

	// Hand the parent's onward edge to the labels the subgraph leaves
	// unwired. Targets are the parent's own ids, so they are not
	// namespaced.
	//
	// An exit takes only the labels it declares. Giving it the whole route
	// map would hand a node an edge for a label it never emits, which
	// validation rejects, and rightly: an exit that reports "clean" has no
	// business owning the edge for "rejected".
	//
	// This works label by label rather than node by node, so a node that
	// carries on inside the subgraph under one label can still leave it
	// under another. A gate that loops back on "retry" and exits on "done"
	// is the ordinary shape of that, and treating any internal edge as
	// proof the node never exits would strand everything downstream.
	if onward != nil {
		for _, n := range sub.Nodes {
			from := ns(n.ID)
			var wired map[string][]string
			if i, ok := at[from]; ok {
				wired = edges[i].Routes
			}

			routes := map[string][]string{}
			for _, label := range n.Routes {
				if _, taken := wired[label]; taken {
					continue
				}
				if targets, ok := onward.Routes[label]; ok {
					routes[label] = append([]string(nil), targets...)
				}
			}
			if len(routes) == 0 {
				continue
			}
			exits = append(exits, from)
			if wired != nil {
				for label, targets := range routes {
					wired[label] = targets
				}
				continue
			}
			edges = append(edges, Edge{From: from, Routes: routes})
		}
	}

	return nodes, edges, channels, ns(sub.Entry), exits, nil
}

// namespaceJoin moves a wait-mode join's list onto the namespaced ids its
// predecessors now have. A join names nodes, so it travels with them, and
// validateJoins compares the list against the node's direct predecessors
// in the pasted graph, which are namespaced too.
//
// The Join is copied rather than rewritten through the pointer because a
// resolver is free to hand the same *Graph to two uses of one subgraph,
// and namespacing the second use over the first would leave one of them
// waiting on ids that do not exist.
func namespaceJoin(j *Join, ns func(string) string) *Join {
	if j == nil {
		return nil
	}
	out := *j
	if len(j.Wait) > 0 {
		out.Wait = make([]string, len(j.Wait))
		for i, w := range j.Wait {
			out.Wait[i] = ns(w)
		}
	}
	return &out
}

// joinAcrossSubgraphs rewrites a wait list that names a subgraph node of
// this graph to name that subgraph's exits, which are the nodes that can
// arrive. A join: any names no nodes and needs nothing.
//
// A subgraph nothing leaves has no exit to wait on. Dropping the entry
// would leave the join waiting on whatever else it named as though the
// author had never mentioned the subgraph, and validation would accept
// that, so it is refused here instead.
//
// The Join is copied for the reason namespaceJoin copies it: the node is
// the caller's, and Inline promises not to modify its argument.
func joinAcrossSubgraphs(n Node, exits map[string][]string) (*Join, error) {
	j := n.Join
	if j == nil || j.Any {
		return j, nil
	}
	var wait []string
	rewritten := false
	for _, w := range j.Wait {
		exit, subgraph := exits[w]
		if !subgraph {
			wait = append(wait, w)
			continue
		}
		if len(exit) == 0 {
			return nil, fmt.Errorf("node %q joins on %q, a subgraph nothing leaves, so no exit of it can arrive", n.ID, w)
		}
		wait = append(wait, exit...)
		rewritten = true
	}
	if !rewritten {
		return j, nil
	}
	out := *j
	out.Wait = wait
	return &out, nil
}

// renameNodeChannels rewrites channel references a node carries so they
// point at the parent's channels. Function and tool args, a model node's
// inputs and outputs, and an agent node's outputs are what name channels
// today.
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
	case KindModel:
		if n.Model != nil && (n.Model.Inputs != nil || n.Model.Outputs != nil) {
			m := *n.Model
			if m.Inputs != nil {
				m.Inputs = renameArgs(m.Inputs, rename)
			}
			if m.Outputs != nil {
				m.Outputs = renameArgs(m.Outputs, rename)
			}
			n.Model = &m
		}
	case KindAgent:
		if n.Agent != nil && n.Agent.Outputs != nil {
			a := *n.Agent
			a.Outputs = renameArgs(a.Outputs, rename)
			n.Agent = &a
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
