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
//
// It stays pure: no runners, because everyone who loads a graph runs this
// and most of them have none. What a graph asks of the runners that will
// execute it is a stricter question and a separate pass, ValidateContracts.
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
		validateNode(n, channels, &errs)
		validateAgentOutputs(g, n, &errs)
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
	validateJoins(g, ids, &errs)

	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return nil
}

func validateNode(n Node, channels map[string]bool, errs *[]error) {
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
		// A tool node's args map a parameter name onto a channel name,
		// and nothing else checks the channel exists. At runtime the
		// missing channel reads as the zero value, the tool builds its
		// permission Surface out of an empty string, and the call
		// proceeds: no error, just a tool acting on nothing. It is the
		// read-side twin of the write validateModelIO rejects, and the
		// quieter of the two.
		for _, param := range sortedMapKeys(n.Tool.Args) {
			if channel := n.Tool.Args[param]; !channels[channel] {
				add("node %q reads arg %q from channel %q, which the graph does not declare", n.ID, param, channel)
			}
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
		validateModelRoutes(n, errs)
		validateModelIO(n, channels, errs)
	case KindAgent:
		if n.Agent.Model == "" {
			add("node %q names no model", n.ID)
		}
		if n.Agent.Budget.Tokens < 1 {
			add("node %q has no token budget, which is required on agent nodes", n.ID)
		}
		if n.Agent.MaxConsecutiveErrors < 0 {
			add("node %q has max_consecutive_errors %d, which must be a positive integer", n.ID, n.Agent.MaxConsecutiveErrors)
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

// validateModelIO checks a model node's inputs and outputs against the
// graph, which is everything needed to know a call's values have somewhere
// to come from and somewhere to go before the call is paid for.
//
// A write that names an undeclared channel is otherwise discovered by
// State.Merge partway through the first run, with the model call already
// spent. The rest is the same class of problem one step earlier: a
// property no channel holds, a channel no property fills, or two
// properties aimed at one channel, where the writes map is keyed by
// channel and Go's randomized iteration order would decide which value
// survives.
//
// The write-reducer pairing is deliberately not here. Whether a write is
// a value or a delta is a fact about the runner rather than the graph, so
// models.Runner declares it through Contract and ValidateContracts checks
// it, the same pass that checks builtins. This keeps what needs no runner,
// which is why Load can call it.
func validateModelIO(n Node, channels map[string]bool, errs *[]error) {
	add := func(format string, args ...any) {
		*errs = append(*errs, fmt.Errorf(format, args...))
	}

	for _, name := range sortedMapKeys(n.Model.Inputs) {
		if channel := n.Model.Inputs[name]; !channels[channel] {
			add("node %q reads input %q from channel %q, which the graph does not declare", n.ID, name, channel)
		}
	}

	// A schema whose values are mapped nowhere would leave the node
	// writing nothing and the run reporting success, which hides the
	// mistake better than the crash this replaces. Omitting outputs is
	// what that mistake looks like, so it is the case this rejects.
	//
	// An empty outputs says something different and is allowed: a node
	// that only chooses a branch stores nothing on purpose, which is what
	// the route property being independent of writes makes possible. The
	// two are distinguishable because an absent mapping parses to a nil
	// map and an empty one does not, so an author says which they mean.
	if n.Model.OutputSchema != nil && n.Model.Outputs == nil {
		add("node %q declares an output_schema but no outputs, so nothing it produces would be stored: map a property to a channel, or write outputs: {} for a node that only routes", n.ID)
		return
	}
	if len(n.Model.Outputs) == 0 {
		return
	}
	if n.Model.OutputSchema == nil {
		add("node %q declares outputs but no output_schema, so there are no properties to map", n.ID)
		return
	}

	props, _ := n.Model.OutputSchema["properties"].(map[string]any)
	// claimed records which property already targets a channel, so a
	// collision names both sides.
	claimed := map[string]string{}
	for _, prop := range sortedMapKeys(n.Model.Outputs) {
		channel := n.Model.Outputs[prop]
		if _, declared := props[prop]; !declared {
			add("node %q maps output %q, which its output_schema does not declare as a property", n.ID, prop)
		}
		if !channels[channel] {
			add("node %q writes output %q to channel %q, which the graph does not declare", n.ID, prop, channel)
		}
		if first, taken := claimed[channel]; taken {
			add("node %q maps outputs %q and %q to the same channel %q, and one would silently overwrite the other", n.ID, first, prop, channel)
			continue
		}
		claimed[channel] = prop
	}
}

// validateAgentOutputs checks an agent node's outputs against the graph,
// the half of the mapping that needs no runner: every channel it names is
// declared, and no replace channel is the target of two keys.
//
// Two keys on one replace channel are two tools' results competing for one
// slot, and which survives would be whichever the model happened to call
// last. That is the agent node's version of two model outputs aimed at one
// channel, which validateModelIO refuses for the same reason. An append
// channel is the supported way to collect several results, as it is for
// several writers in one super-step.
//
// Whether a key names a channel one of the node's tools writes needs the
// tool registry, so the agents runner checks it in ValidateContracts. So
// is the add reducer, which a tool's absolute write cannot feed: see
// validateModelIO for why the write-reducer pairing is left to Contract.
func validateAgentOutputs(g *Graph, n Node, errs *[]error) {
	if n.Kind != KindAgent || n.Agent == nil {
		return
	}
	claimed := map[string]string{}
	for _, key := range sortedMapKeys(n.Agent.Outputs) {
		channel := n.Agent.Outputs[key]
		ch, declared := g.Channel(channel)
		if !declared {
			*errs = append(*errs, fmt.Errorf("node %q writes tool result %q to channel %q, which the graph does not declare", n.ID, key, channel))
			continue
		}
		if first, taken := claimed[channel]; taken && ch.Reducer == ReducerReplace {
			*errs = append(*errs, fmt.Errorf("node %q maps tool results %q and %q to the same replace channel %q, so which one it holds would depend on the order the model calls them in: declare it with the append reducer, or map each to its own channel", n.ID, first, key, channel))
			continue
		}
		claimed[channel] = key
	}
}

// validateModelRoutes checks that a routing model node's output_schema
// actually offers the labels the node says it can emit.
//
// Requiring a schema alongside routes is only half the contract. The runner
// reads the route label out of one property and finds which property that
// is by matching the property's declared enum against the node's routes, so
// a schema whose enums say something else leaves it with nothing to read.
// The node then fails on its first entry, every time, after the model call
// has already been paid for. Every fact the rule needs is in the graph, so
// load is where it belongs, the same reasoning that put the output channel
// check in validateModelIO.
//
// This duplicates models.routeProperty on purpose. internal/engine must not
// import internal/models, and the alternative to restating the rule here is
// not checking it at all, which is the same tradeoff sequence assignment
// settled. Nothing but a test holds the two together, so a change to
// routeProperty has to be mirrored here. Three parts of it are load-bearing
// and easy to drift from:
//
//   - Matching is exact equality over the whole list, so a schema offering
//     more labels than the node routes on fails just as one offering fewer
//     does.
//   - Fewer than two routes needs no property at all, because a node with
//     one way out may leave its label unstated and a node with none emits
//     nothing to match.
//   - Two properties whose enums both match is ambiguous rather than a
//     match, because which one carries the label would otherwise depend on
//     map iteration order.
func validateModelRoutes(n Node, errs *[]error) {
	// A node declaring routes without a schema is already reported by the
	// caller, and saying it twice in different words helps nobody.
	if n.Model.OutputSchema == nil || len(n.Routes) <= 1 {
		return
	}

	matches := routePropertyNames(n.Model.OutputSchema, n.Routes)
	switch len(matches) {
	case 1:
		return
	case 0:
		*errs = append(*errs, fmt.Errorf(
			"node %q declares routes %v but its output_schema has no property whose enum matches them, so nothing in the response would say which route to take",
			n.ID, n.Routes))
	default:
		*errs = append(*errs, fmt.Errorf(
			"node %q declares routes %v and output_schema properties %v all declare an enum matching them, so which one carries the route label is ambiguous",
			n.ID, n.Routes, matches))
	}
}

// routePropertyNames returns, sorted, every property in schema whose
// declared enum is exactly routes. A property with no enum, an enum holding
// anything but strings, or an enum listing something else cannot carry the
// route label and is not returned.
func routePropertyNames(schema map[string]any, routes []string) []string {
	props, _ := schema["properties"].(map[string]any)

	var matches []string
	for prop, raw := range props {
		def, isObject := raw.(map[string]any)
		if !isObject {
			continue
		}
		enum, hasEnum := def["enum"].([]any)
		if !hasEnum {
			continue
		}
		got := make([]string, 0, len(enum))
		for _, v := range enum {
			s, isString := v.(string)
			if !isString {
				got = nil
				break
			}
			got = append(got, s)
		}
		if got == nil || !sameStringsSorted(got, routes) {
			continue
		}
		matches = append(matches, prop)
	}
	sort.Strings(matches)
	return matches
}

// sameStringsSorted reports whether a and b hold the same strings in the
// same numbers. This is the comparison models.routeProperty makes: it sorts
// copies and compares element by element, so a duplicate on one side has to
// be matched by a duplicate on the other. sameStringSet, which this file
// uses for join predecessors, reduces each side to a set first and would
// accept a schema routeProperty turns down.
func sameStringsSorted(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	x := append([]string(nil), a...)
	y := append([]string(nil), b...)
	sort.Strings(x)
	sort.Strings(y)
	for i := range x {
		if x[i] != y[i] {
			return false
		}
	}
	return true
}

func sortedMapKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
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

// validateJoins checks that every node more than one fork branch can reach
// says whether it waits, and that what it says matches the graph.
//
// A fork has no way to tell a shared node "not yet" on its own, so a
// branch one step longer than its siblings reaches that node early and
// runs it before the others have written anything. join is how a node
// says which shape it wants: wait for named predecessors before running,
// or run once on the first arrival and absorb the rest. Leaving this to
// inference is what let two of the sample workflows ship with the bug
// this closes: the graph loaded, the run finished, and only a node that
// ran twice gave it away.
func validateJoins(g *Graph, ids map[string]bool, errs *[]error) {
	add := func(format string, args ...any) {
		*errs = append(*errs, fmt.Errorf(format, args...))
	}

	required := requiredJoinNodes(g)

	for _, n := range g.Nodes {
		if n.Join == nil {
			if required[n.ID] {
				add("node %q is where more than one fork branch can converge and must declare join", n.ID)
			}
			continue
		}

		if isErrorTarget(g, n.ID) {
			add("node %q declares join but is also reached by an error route, which v1 does not support", n.ID)
		}

		if n.Join.Any {
			continue
		}

		if len(n.Join.Wait) == 0 {
			add("node %q declares join but names no predecessors", n.ID)
			continue
		}
		for _, w := range n.Join.Wait {
			if !ids[w] {
				add("node %q joins on %q, which is not a node", n.ID, w)
			}
		}

		want := directPredecessors(g, n.ID)
		if !sameStringSet(want, n.Join.Wait) {
			add("node %q joins on %v, want exactly its direct predecessors %v", n.ID, sortedUnique(n.Join.Wait), want)
		}

		if nodeParticipatesInCycle(g, n.ID) {
			add("node %q declares join but sits in a cycle, which v1 does not support", n.ID)
			continue
		}
		for _, w := range n.Join.Wait {
			if nodeParticipatesInCycle(g, w) {
				add("node %q joins on %q, which sits in a cycle, which v1 does not support", n.ID, w)
			}
		}
	}
}

// requiredJoinNodes returns the nodes a fork can reach by more than one of
// its branches, which is exactly where an unequal branch length would run
// a node early: the shorter branch gets there first, and nothing marks the
// node as still waiting on the other.
//
// A node reached this way only through another such node does not count
// on its own. Once a fork's branches converge once, everything past that
// point is a single thread again, and forcing every node downstream to
// repeat the same declaration would make the file say the same thing over
// and over for no reason.
func requiredJoinNodes(g *Graph) map[string]bool {
	reachedByTwoOrMore := map[string]bool{}
	for _, e := range g.Edges {
		for _, label := range sortedKeys(e.Routes) {
			if label == ErrorRoute {
				continue
			}
			targets := e.Routes[label]
			if len(targets) < 2 {
				continue
			}
			count := map[string]int{}
			for _, t := range targets {
				for n := range reachableIgnoringError(g, t) {
					count[n]++
				}
			}
			for n, c := range count {
				if c >= 2 {
					reachedByTwoOrMore[n] = true
				}
			}
		}
	}

	required := map[string]bool{}
	for n := range reachedByTwoOrMore {
		for _, p := range directPredecessors(g, n) {
			if !reachedByTwoOrMore[p] {
				required[n] = true
				break
			}
		}
	}
	return required
}

// reachableIgnoringError returns every node reachable from start, itself
// included, following every route but the error one. A node only ever
// entered on failure is not a fork sibling, so it must not count as one
// when deciding where branches converge.
func reachableIgnoringError(g *Graph, start string) map[string]bool {
	reached := map[string]bool{start: true}
	queue := []string{start}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]

		e, ok := g.Edge(id)
		if !ok {
			continue
		}
		for _, label := range sortedKeys(e.Routes) {
			if label == ErrorRoute {
				continue
			}
			for _, t := range e.Routes[label] {
				if reached[t] {
					continue
				}
				reached[t] = true
				queue = append(queue, t)
			}
		}
	}
	return reached
}

// directPredecessors returns the nodes with a non-error route leading
// straight to id, sorted so a declared join can be compared against it
// without depending on edge order.
func directPredecessors(g *Graph, id string) []string {
	seen := map[string]bool{}
	var out []string
	for _, e := range g.Edges {
		for label, targets := range e.Routes {
			if label == ErrorRoute {
				continue
			}
			for _, t := range targets {
				if t == id && !seen[e.From] {
					seen[e.From] = true
					out = append(out, e.From)
				}
			}
		}
	}
	sort.Strings(out)
	return out
}

// nodeParticipatesInCycle reports whether id can reach itself by any
// non-error route.
//
// join does not support sitting inside a cycle in v1. Resetting a join's
// arrivals for a second pass through the loop, and proving a predecessor
// will never come back around a second time, are both open questions the
// design defers.
func nodeParticipatesInCycle(g *Graph, id string) bool {
	e, ok := g.Edge(id)
	if !ok {
		return false
	}

	var queue []string
	for _, label := range sortedKeys(e.Routes) {
		if label == ErrorRoute {
			continue
		}
		queue = append(queue, e.Routes[label]...)
	}

	visited := map[string]bool{}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if cur == id {
			return true
		}
		if visited[cur] {
			continue
		}
		visited[cur] = true

		ce, ok := g.Edge(cur)
		if !ok {
			continue
		}
		for _, label := range sortedKeys(ce.Routes) {
			if label == ErrorRoute {
				continue
			}
			queue = append(queue, ce.Routes[label]...)
		}
	}
	return false
}

// isErrorTarget reports whether any edge reaches id by its error route.
func isErrorTarget(g *Graph, id string) bool {
	for _, e := range g.Edges {
		for _, t := range e.Routes[ErrorRoute] {
			if t == id {
				return true
			}
		}
	}
	return false
}

func sameStringSet(a, b []string) bool {
	x, y := sortedUnique(a), sortedUnique(b)
	if len(x) != len(y) {
		return false
	}
	for i := range x {
		if x[i] != y[i] {
			return false
		}
	}
	return true
}

func sortedUnique(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}

func sortedKeys(m map[string][]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
