package engine

import (
	"errors"
	"fmt"
	"sort"
)

// Validate checks that a loaded graph hangs together.
//
// Load already established that every field has a legal value. Validate
// answers the questions a single node cannot: does the entry exist, does
// every route have somewhere to go, does every edge point at a real node,
// and does the graph stay inside the limits v1 imposes.
//
// Every problem is reported, joined into one error, so a user fixing a
// definition sees the whole list.
func Validate(g *Graph) error {
	var errs []error
	add := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf(format, args...))
	}

	if g.Name == "" {
		add("graph has no name")
	}

	ids := map[string]bool{}
	for _, n := range g.Nodes {
		if n.ID == "" {
			add("a node has an empty id")
			continue
		}
		if ids[n.ID] {
			add("node %q is declared more than once", n.ID)
		}
		ids[n.ID] = true
	}

	if len(g.Nodes) == 0 {
		add("graph has no nodes")
	}
	if g.Entry == "" {
		add("graph has no entry node")
	} else if !ids[g.Entry] {
		add("entry node %q does not exist", g.Entry)
	}

	channels := map[string]bool{}
	for _, c := range g.Channels {
		if c.Name == "" {
			add("a channel has an empty name")
			continue
		}
		if channels[c.Name] {
			add("channel %q is declared more than once", c.Name)
		}
		if c.Type == TypeInvalid {
			add("channel %q has no type", c.Name)
		}
		if c.Reducer == ReducerAppend && c.Type != TypeArray {
			add("channel %q uses the append reducer but is a %s, which cannot accumulate", c.Name, c.Type)
		}
		if c.Reducer == ReducerAdd && c.Type != TypeInteger && c.Type != TypeNumber {
			add("channel %q uses the add reducer but is a %s, which cannot be summed", c.Name, c.Type)
		}
		channels[c.Name] = true
	}

	for _, n := range g.Nodes {
		validateNode(n, &errs)
	}

	edges := map[string]bool{}
	for _, e := range g.Edges {
		if edges[e.From] {
			add("node %q has more than one edge block", e.From)
		}
		edges[e.From] = true

		if !ids[e.From] {
			add("edges are declared for %q, which is not a node", e.From)
		}
		for label, targets := range e.Routes {
			if len(targets) == 0 {
				add("route %q from %q names no target", label, e.From)
			}
			for _, t := range targets {
				if !ids[t] {
					add("route %q from %q leads to %q, which is not a node", label, e.From, t)
				}
			}
		}
	}

	validateRoutes(g, &errs)
	validateReachable(g, ids, &errs)
	validateParallelAgents(g, &errs)
	validateHumanForks(g, &errs)

	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return nil
}

func validateNode(n Node, errs *[]error) {
	add := func(format string, args ...any) {
		*errs = append(*errs, fmt.Errorf(format, args...))
	}

	if n.Kind == KindInvalid {
		add("node %q has no kind", n.ID)
		return
	}

	// Exactly one config struct is set and it matches Kind. Load builds
	// these, so a mismatch here means a caller assembled a Graph by hand.
	set := map[NodeKind]bool{
		KindFunction: n.Function != nil,
		KindTool:     n.Tool != nil,
		KindModel:    n.Model != nil,
		KindAgent:    n.Agent != nil,
		KindHuman:    n.Human != nil,
		KindSubgraph: n.Subgraph != nil,
	}
	for kind, isSet := range set {
		if isSet && kind != n.Kind {
			add("node %q is a %s but carries %s config", n.ID, n.Kind, kind)
		}
	}
	if !set[n.Kind] {
		add("node %q is a %s but carries no %s config", n.ID, n.Kind, n.Kind)
		return
	}

	if n.Retry.PerEntry < 1 {
		add("node %q allows %d attempts per entry, want at least 1", n.ID, n.Retry.PerEntry)
	}
	if n.Retry.MaxEntries < 1 {
		add("node %q allows %d entries, want at least 1", n.ID, n.Retry.MaxEntries)
	}

	switch n.Kind {
	case KindFunction:
		if n.Function.Fn == "" {
			add("node %q names no function", n.ID)
		}
	case KindTool:
		if n.Tool.Tool == "" {
			add("node %q names no tool", n.ID)
		}
	case KindModel:
		if n.Model.Model == "" {
			add("node %q names no model", n.ID)
		}
		if n.Model.Prompt == "" {
			add("node %q has no prompt", n.ID)
		}
		// A route label has to come from a declared enum, or load-time
		// checking against the edges is not possible.
		if len(n.Routes) > 0 && n.Model.OutputSchema == nil {
			add("node %q declares routes but no output_schema, so its labels cannot be checked", n.ID)
		}
	case KindAgent:
		if n.Agent.Model == "" {
			add("node %q names no model", n.ID)
		}
		if n.Agent.Budget.Tokens < 1 {
			add("node %q has no token budget, which is required on agent nodes", n.ID)
		}
	case KindHuman:
		if n.Human.Prompt == "" {
			add("node %q has no prompt to show the person approving it", n.ID)
		}
	case KindSubgraph:
		if n.Subgraph.Source == "" {
			add("node %q names no source to inline", n.ID)
		}
	}
}

// validateRoutes checks the contract between a node's declared labels and
// the edges leaving it. A label with no edge strands the run, and an edge
// for a label the node never emits is dead config that usually means a
// typo.
func validateRoutes(g *Graph, errs *[]error) {
	add := func(format string, args ...any) {
		*errs = append(*errs, fmt.Errorf(format, args...))
	}

	for _, n := range g.Nodes {
		e, hasEdges := g.Edge(n.ID)

		declared := map[string]bool{}
		for _, label := range n.Routes {
			declared[label] = true
		}

		for _, label := range n.Routes {
			if !hasEdges {
				add("node %q can emit route %q but has no edges", n.ID, label)
				continue
			}
			if _, ok := e.Routes[label]; !ok {
				add("node %q can emit route %q, which has no edge", n.ID, label)
			}
		}

		if !hasEdges {
			continue
		}
		for _, label := range sortedKeys(e.Routes) {
			// The error route is always available, whether or not the
			// node declares it, because any node can exhaust its retries.
			if label == ErrorRoute {
				continue
			}
			if !declared[label] {
				add("node %q has an edge for route %q, which it never emits", n.ID, label)
			}
		}
	}
}

// validateReachable rejects a node no route can arrive at.
//
// A node nothing points at can never run, so it is either a leftover from
// an edit or a wiring mistake, and both are worth saying out loud. Treating
// it as legal also hides worse problems: when a graph loses an edge, the
// nodes past it go quiet rather than failing, and the run simply stops
// early while every other check still passes.
//
// Reachability is computed after inlining, so a node reached only through
// a subgraph counts as reached. The error route counts as an edge like any
// other, since a node only ever entered on failure is still entered.
func validateReachable(g *Graph, ids map[string]bool, errs *[]error) {
	// A missing entry is already reported, and continuing from one would
	// call every node unreachable on top of it.
	if g.Entry == "" || !ids[g.Entry] {
		return
	}

	reached := map[string]bool{g.Entry: true}
	queue := []string{g.Entry}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]

		e, ok := g.Edge(id)
		if !ok {
			continue
		}
		for _, label := range sortedKeys(e.Routes) {
			for _, target := range e.Routes[label] {
				if reached[target] {
					continue
				}
				reached[target] = true
				queue = append(queue, target)
			}
		}
	}

	// Reported in document order so the message matches the file.
	for _, n := range g.Nodes {
		if !reached[n.ID] {
			*errs = append(*errs, fmt.Errorf("node %q is unreachable: no route leads to it", n.ID))
		}
	}
}

// validateParallelAgents rejects a fork that activates more than one agent
// node in the same super-step.
//
// Agent nodes checkpoint every step, which breaks the alignment between
// checkpoints and super-step boundaries. One agent stays linear and loses
// nothing. Two agents writing to one thread interleave, and no checkpoint
// represents a consistent state of both. Because subgraphs are inlined
// before this runs, an agent hidden inside a forked subgraph is caught
// here too.
func validateParallelAgents(g *Graph, errs *[]error) {
	kinds := map[string]NodeKind{}
	for _, n := range g.Nodes {
		kinds[n.ID] = n.Kind
	}

	for _, e := range g.Edges {
		for _, label := range sortedKeys(e.Routes) {
			targets := e.Routes[label]
			if len(targets) < 2 {
				continue
			}
			var agents []string
			for _, t := range targets {
				if kinds[t] == KindAgent {
					agents = append(agents, t)
				}
			}
			if len(agents) > 1 {
				sort.Strings(agents)
				*errs = append(*errs, fmt.Errorf(
					"route %q from %q runs agent nodes %v in one super-step, which v1 does not support",
					label, e.From, agents))
			}
		}
	}
}

// validateHumanForks rejects a fork that activates a human node alongside
// anything else in the same super-step.
//
// A human node is not executed. It parks the run and waits, and the whole
// super-step waits with it, so the nodes forked beside it never get to run.
// The person then answers for their node alone, the run advances from that
// answer, and the siblings are left behind: their work never happens, their
// writes never land, and the run still reports success. Rejecting the shape
// is the only way to say so, since nothing at runtime can tell a sibling
// that was skipped from one that was never there.
//
// Sequence the work instead. A step placed before the human node runs and
// its writes are on the table when the question is asked, which is usually
// what an author fanning out beside an approval wanted.
func validateHumanForks(g *Graph, errs *[]error) {
	kinds := map[string]NodeKind{}
	for _, n := range g.Nodes {
		kinds[n.ID] = n.Kind
	}

	for _, e := range g.Edges {
		for _, label := range sortedKeys(e.Routes) {
			targets := e.Routes[label]
			if len(targets) < 2 {
				continue
			}
			var humans, others []string
			for _, t := range targets {
				if kinds[t] == KindHuman {
					humans = append(humans, t)
				} else {
					others = append(others, t)
				}
			}
			if len(humans) == 0 {
				continue
			}
			sort.Strings(humans)
			// The active set is sorted, so the run parks on the first human
			// and everything else in the step is what gets stranded.
			stranded := append(append([]string(nil), humans[1:]...), others...)
			sort.Strings(stranded)
			*errs = append(*errs, fmt.Errorf(
				"route %q from %q activates human node %q alongside %v in one super-step, and the run parks before those can run",
				label, e.From, humans[0], stranded))
		}
	}
}

func sortedKeys(m map[string][]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
