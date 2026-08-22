package engine

import (
	"fmt"
	"sort"
	"strings"
)

// WriteKind says whether a write is the value a channel should hold or an
// amount to fold into the value already there.
//
// Nothing in the write itself carries the difference. A node returning
// {"attempts": 1} means "one more" under an add reducer and "exactly one"
// under replace, and the number cannot say which was meant. Declaring the
// kind is what turns that into something checkable, instead of a counter
// that pins at 1 and a retry loop that only ends at DefaultMaxSteps.
type WriteKind int

const (
	// WriteAbsolute is a value that stands on its own: it means the same
	// thing whatever the channel already holds, so any reducer can take
	// it. The failures one check found are absolute even under an append
	// reducer, since accumulating them is the channel's decision and the
	// write does not assume it.
	WriteAbsolute WriteKind = iota

	// WriteDelta is an amount to combine with what is already there, so
	// it means nothing on its own. Only the add reducer can apply one.
	WriteDelta
)

func (k WriteKind) String() string {
	switch k {
	case WriteAbsolute:
		return "absolute"
	case WriteDelta:
		return "delta"
	default:
		return fmt.Sprintf("WriteKind(%d)", int(k))
	}
}

// Contract is what a Runner can say about a node before it runs: the
// arguments the implementation reads, and the channels it writes.
//
// It is optional and checked by type assertion, the way Resumer is, since
// a Runner that cannot describe itself is still a Runner. Registry
// implements it by delegating to the backend registered for the node's
// kind, which is why both methods take a *Node rather than being
// properties of the type.
//
// A Contract with no implementation for a node returns nil from both
// methods. That is distinct from an implementation that reads no arguments
// or writes nothing, which returns an empty non-nil value, and
// ValidateContracts reports the two differently: the first is a capability
// that does not exist yet, and the second is one that does.
//
// The honest limit: this covers only what a runner states about itself. A
// runner that misdeclares, or one whose writes depend on the values it is
// given, is past what any declaration can catch. Pregel and LangGraph stop
// in the same place.
type Contract interface {
	RequiredArgs(n *Node) []string
	Writes(n *Node) map[string]WriteKind
}

// CertainWriter narrows Contract.Writes to the writes a node makes on
// every call.
//
// Writes names every channel a node may write on any route it can take,
// which is not a promise that it writes them. A builtin reporting the
// failures it found on one route and a pass count on another declares
// both, and two of those in one super-step collide only on the runs where
// both take the reporting route. A tool whose handler returns the same
// channels whatever it is given does promise them, and two of those in
// one super-step is a collision the definition guarantees.
//
// Only the second can be reported as an error, so a runner that can tell
// the two apart says so here, returning the subset of Writes that carries
// no "if". Optional and checked by type assertion, the way Resumer and
// Contract are: a runner that does not implement it has drawn no such
// distinction, and nothing it declares is treated as certain.
type CertainWriter interface {
	AlwaysWrites(n *Node) map[string]WriteKind
}

// Severity separates a problem the author can fix from one they may not be
// able to yet.
type Severity int

const (
	// Warning is something ValidateContracts could not check rather than
	// something it found wrong, such as an fn no registered runner
	// implements. The built-in library is deliberately smaller than what
	// the definitions reference, so this is a roadmap item and not a
	// mistake. A collision the pass can see the shape of but cannot
	// establish is the other kind: real enough to point at, not settled
	// enough to fail a run over.
	Warning Severity = iota

	// Error is a capability that does exist being used wrongly. That is a
	// mistake in the definition, and it will fail the run.
	Error
)

func (s Severity) String() string {
	switch s {
	case Warning:
		return "warning"
	case Error:
		return "error"
	default:
		return fmt.Sprintf("Severity(%d)", int(s))
	}
}

// Diagnostic is one thing ValidateContracts found, named against the node
// it concerns so a caller can point at it.
type Diagnostic struct {
	Severity Severity
	Node     string
	Message  string
}

func (d Diagnostic) String() string {
	return fmt.Sprintf("%s: node %q %s", d.Severity, d.Node, d.Message)
}

// ValidateContracts reports what a graph will do wrong against these
// specific runners.
//
// It is deliberately stricter than Validate and deliberately separate from
// it. Validate answers "can this graph be built?" and needs no runners,
// which is what lets Load call it. This answers "will it run against
// these?" and cannot be asked until they exist, so Load does not call it
// and anything that has wired its runners should call both.
//
// Diagnostics rather than an error, because warnings and errors are two
// outcomes and one pass should report every problem: a graph naming three
// builtins that do not exist yet and calling a fourth wrongly should say
// so once, and only the last of those should stop anything.
func ValidateContracts(g *Graph, r Runner) []Diagnostic {
	c, ok := r.(Contract)
	if !ok || g == nil {
		return nil
	}

	var out []Diagnostic
	add := func(s Severity, id, format string, args ...any) {
		out = append(out, Diagnostic{Severity: s, Node: id, Message: fmt.Sprintf(format, args...)})
	}

	for i := range g.Nodes {
		n := &g.Nodes[i]

		required, writes := c.RequiredArgs(n), c.Writes(n)
		if required == nil && writes == nil {
			// Only the kinds whose runners describe themselves say this
			// out loud. Nothing in this build declares a contract for a
			// model or agent node, so warning on those would report the
			// state of the runners rather than anything about the graph,
			// and would bury the warnings an author can act on.
			if n.Kind == KindFunction || n.Kind == KindTool {
				add(Warning, n.ID, "calls %q, which no registered runner implements, so how it is called cannot be checked", nodeCapability(n))
			}
			continue
		}

		args := nodeArgs(n)
		for _, arg := range required {
			if _, mapped := args[arg]; !mapped {
				add(Error, n.ID, "does not map arg %q, which %s reads", arg, nodeCapability(n))
			}
		}

		for _, name := range sortedWriteKinds(writes) {
			ch, declared := g.Channel(name)
			if !declared {
				add(Error, n.ID, "writes channel %q, which the graph does not declare", name)
				continue
			}
			if writes[name] == WriteDelta && ch.Reducer != ReducerAdd {
				add(Error, n.ID, "writes a delta into channel %q, whose %s reducer cannot apply one: only add can", name, ch.Reducer)
			}
		}
	}

	validateSuperStepWrites(g, c, add)
	return out
}

// validateSuperStepWrites reports two declared writers of one
// replace-reduced channel that the graph can put in a single super-step.
//
// The nodes of a super-step all observe the state as it stood when the
// step began, and their writes meet at the barrier that ends it. A
// replace reducer has no way to combine two, so State.Merge fails the
// step. That failure arrives after both nodes' side effects have already
// happened, and it belongs to the step rather than to either node, so it
// bypasses the error routes the author wired and stops the run outright.
// Declaring what a node writes is what turns it into something the
// definition can be rejected for instead.
//
// Two places in a definition put nodes together, and they carry different
// weight. One route's targets are one super-step, the same reading
// validateParallelAgents and validateHumanForks take, so a collision
// among them is an error. A wait-mode join names every branch that
// converges on it, which says the branches meet and not that they meet in
// one step: a join exists so branches of unequal length can converge at
// all, and refusing one on that ground would reject the very shape it
// serves. That is a warning. Nodes further down two branches can land in
// a step together as well, but which ones depends on the routes taken,
// and assuming a combination that never happens would reject graphs that
// are fine, so neither walk goes looking for them.
//
// Certainty about the writes is the other half of an error. See
// CertainWriter: a declaration saying only that a channel may be written
// cannot carry a diagnostic saying it will be.
//
// A shared append channel is not a finding. That is the supported way to
// fan several writers into one channel, and rejecting it would break the
// graphs that took the advice.
func validateSuperStepWrites(g *Graph, c Contract, add func(Severity, string, string, ...any)) {
	may := map[string]map[string]WriteKind{}
	always := map[string]map[string]WriteKind{}
	certain, _ := c.(CertainWriter)
	for i := range g.Nodes {
		n := &g.Nodes[i]
		if w := c.Writes(n); len(w) > 0 {
			may[n.ID] = w
		}
		if certain == nil {
			continue
		}
		if w := certain.AlwaysWrites(n); len(w) > 0 {
			always[n.ID] = w
		}
	}
	if len(may) < 2 {
		return
	}

	// A pair two edges both fan out to, or one a route and a join both
	// name, is one finding rather than the same sentence twice. The route
	// walk runs first, so the stronger reading of a pair wins.
	said := map[string]bool{}
	once := func(channel string, nodes []string) bool {
		key := channel + "\x00" + strings.Join(nodes, ",")
		if said[key] {
			return false
		}
		said[key] = true
		return true
	}

	for _, e := range g.Edges {
		for _, label := range sortedKeys(e.Routes) {
			// Targets are deduplicated and sorted, so the writers of a
			// channel come out in node order and a route naming one
			// target twice does not collide with itself.
			shared := sharedReplaceWrites(g, may, activatedTogether(g, sortedUnique(e.Routes[label])))
			for _, name := range sortedKeys(shared) {
				nodes := shared[name]
				if !once(name, nodes) {
					continue
				}
				if allCertain(always, nodes, name) {
					add(Error, nodes[0], "writes channel %q in the same super-step as %v, and its replace reducer cannot combine them: route %q from %q activates them together, so declare the channel with the append reducer or sequence the nodes", name, nodes[1:], label, e.From)
					continue
				}
				add(Warning, nodes[0], "may write channel %q in the same super-step as %v, and its replace reducer could not combine them: route %q from %q activates them together, but each only declares the channel as one it may write, so whether they meet depends on the route each takes", name, nodes[1:], label, e.From)
			}
		}
	}

	for i := range g.Nodes {
		n := &g.Nodes[i]
		if n.Join == nil || n.Join.Any {
			continue
		}
		shared := sharedReplaceWrites(g, may, sortedUnique(n.Join.Wait))
		for _, name := range sortedKeys(shared) {
			nodes := shared[name]
			if !once(name, nodes) {
				continue
			}
			add(Warning, nodes[0], "writes channel %q, which %v also writes, and node %q joins on all of them: its replace reducer cannot combine two writes, so the join reads whichever branch ran last, and a run landing them in one super-step stops at the merge barrier", name, nodes[1:], n.ID)
		}
	}
}

// activatedTogether drops the targets a route names but does not put into
// the next super-step.
//
// advance does not run a wait-mode join the moment a route names it. It
// records the arrival and holds the node until every predecessor the join
// names has settled, which is a later super-step whenever one of those
// runs after this route fires. Reading such a target as a sibling of the
// rest is what reported a correctly sequenced graph as a collision. An
// any-mode join is not held back: it runs on the first arrival, so a
// route naming one does activate it.
func activatedTogether(g *Graph, targets []string) []string {
	out := make([]string, 0, len(targets))
	for _, t := range targets {
		if n, ok := g.Node(t); ok && n.Join != nil && !n.Join.Any {
			continue
		}
		out = append(out, t)
	}
	return out
}

// sharedReplaceWrites returns the replace-reduced channels at least two of
// nodes declare a write to, each naming its writers in the order given.
//
// An undeclared channel is already reported once per node by the caller,
// and reporting the collision as well would say twice that a channel
// nothing declares is wrong, the second time about a reducer that does
// not exist.
func sharedReplaceWrites(g *Graph, writes map[string]map[string]WriteKind, nodes []string) map[string][]string {
	if len(nodes) < 2 {
		return nil
	}
	byChannel := map[string][]string{}
	for _, id := range nodes {
		for _, name := range sortedWriteKinds(writes[id]) {
			byChannel[name] = append(byChannel[name], id)
		}
	}
	for name, ids := range byChannel {
		ch, declared := g.Channel(name)
		if len(ids) < 2 || !declared || ch.Reducer != ReducerReplace {
			delete(byChannel, name)
		}
	}
	return byChannel
}

// allCertain reports whether every node named promises the write rather
// than only allowing for it.
func allCertain(always map[string]map[string]WriteKind, nodes []string, channel string) bool {
	for _, id := range nodes {
		if _, ok := always[id][channel]; !ok {
			return false
		}
	}
	return true
}

// nodeArgs returns the arguments a node maps onto channels, for the kinds
// that take any. A kind with no args map maps nothing.
func nodeArgs(n *Node) map[string]string {
	switch {
	case n.Function != nil:
		return n.Function.Args
	case n.Tool != nil:
		return n.Tool.Args
	}
	return nil
}

// nodeCapability names what a node calls, so a diagnostic can say which
// implementation reads the argument that is missing.
func nodeCapability(n *Node) string {
	switch {
	case n.Function != nil:
		return n.Function.Fn
	case n.Tool != nil:
		return n.Tool.Tool
	case n.Model != nil:
		return n.Model.Model
	}
	return n.Kind.String()
}

func sortedWriteKinds(m map[string]WriteKind) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
