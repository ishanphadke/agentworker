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
	// thing whatever the channel already holds. replace takes it as the
	// new value and append collects it alongside the others, so under
	// either the channel holds exactly what was written: the failures one
	// check found are absolute even under an append reducer, since
	// collecting them is the channel's decision and the write does not
	// assume it. add cannot take one. It folds the write into a running
	// total, so a value that means "exactly this" compounds with every
	// write and the channel ends up holding something nobody wrote.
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

// Describer answers the question Contract cannot: whether the Runner has
// an implementation that can describe a node's kind at all.
//
// Contract's methods return one nil for two silences a dispatching Runner
// can tell apart: a backend that describes its kind was asked about a
// capability it does not have, and a kind whose backend declares no
// Contract, or has no backend yet. The first is worth a warning, because
// the definition names something nobody has written. The second says
// nothing about the definition, only about the state of the runners, and
// warning on it would tag every human node in every graph. Optional and
// checked by type assertion, the way Contract itself is. A Runner without
// it is taken to describe everything, which is right for the single-kind
// Contract a test hands in directly, and Registry implements it so a full
// dispatch table stays silent about the kinds no backend describes.
type Describer interface {
	Describes(n *Node) bool
}

// Diagnoser reports what a Runner can check about a node that is neither
// an argument it reads nor a channel it writes.
//
// An agent node is the case it exists for. Its outputs map is keyed by the
// channels its tools write, and only the tool registry knows which those
// are, so whether a key names anything is a question for the runner that
// holds the registry. That runner may also be unable to answer: a tool
// mounted over MCP is in the registry a run builds and not in the one
// validate builds, and a key that only such a tool could write is one it
// can warn about and cannot refuse.
//
// A runner may also need the rest of the graph to judge one node. A graph
// written before agent nodes stopped storing unmapped tool results
// declares a channel per tool and maps none, and saying so needs the
// graph's channels and whether any other node writes them. So Diagnose is
// handed the graph and writers, which names, for each channel, every node
// whose Contract declares a write to it.
//
// Optional and checked by type assertion, the way Contract is. Registry
// implements it by delegating to the backend for the node's kind.
type Diagnoser interface {
	Diagnose(g *Graph, n *Node, writers map[string][]string) []Diagnostic
}

var _ Diagnoser = (*Registry)(nil)

// Diagnose implements Diagnoser, dispatching the way Writes does. It lives
// beside the interface rather than with Registry's other delegations so
// the one optional check this file adds is read in one place.
func (r *Registry) Diagnose(g *Graph, n *Node, writers map[string][]string) []Diagnostic {
	backend, err := r.backend(n)
	if err != nil {
		return nil
	}
	d, ok := backend.(Diagnoser)
	if !ok {
		return nil
	}
	return d.Diagnose(g, n, writers)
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
	// mistake in the definition. Some fail the run outright, a missing arg
	// for one. Others corrupt state and let the run go on, a delta or an
	// absolute value into a reducer that cannot take it, which is the worse
	// outcome and the reason these are errors rather than warnings.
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
	describer, _ := r.(Describer)
	diagnoser, _ := r.(Diagnoser)
	var writers map[string][]string
	if diagnoser != nil {
		writers = declaredWriters(g, c)
	}

	var out []Diagnostic
	add := func(s Severity, id, format string, args ...any) {
		out = append(out, Diagnostic{Severity: s, Node: id, Message: fmt.Sprintf(format, args...)})
	}

	for i := range g.Nodes {
		n := &g.Nodes[i]
		if diagnoser != nil {
			out = append(out, diagnoser.Diagnose(g, n, writers)...)
		}

		required, writes := c.RequiredArgs(n), c.Writes(n)
		if required == nil && writes == nil {
			// Any kind the runner describes says this out loud, whatever
			// the kind is. A kind it does not describe is skipped in
			// silence: that nil reports the state of the runners rather
			// than anything about the graph, and would bury the warnings
			// an author can act on. See Describer.
			if describer == nil || describer.Describes(n) {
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
			switch {
			case writes[name] == WriteDelta && ch.Reducer != ReducerAdd:
				add(Error, n.ID, "writes a delta into channel %q, whose %s reducer cannot apply one: only add can", name, ch.Reducer)
			case writes[name] == WriteAbsolute && ch.Reducer == ReducerAdd:
				add(Error, n.ID, "writes an absolute value into channel %q, whose add reducer cannot hold one: add accumulates, so the value would compound with every write", name)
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

// declaredWriters maps each channel to the nodes whose Contract declares a
// write to it, in node order.
func declaredWriters(g *Graph, c Contract) map[string][]string {
	out := map[string][]string{}
	for i := range g.Nodes {
		n := &g.Nodes[i]
		for _, name := range sortedWriteKinds(c.Writes(n)) {
			out[name] = append(out[name], n.ID)
		}
	}
	return out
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

// Readers maps each channel to the nodes that read it, in node order. A
// node reads the channels named by the values of its args (function and
// tool nodes) or its inputs (model and subgraph nodes). The other kinds
// read none:
//   - an agent node starts from its prompt alone (see AgentNode.Prompt)
//   - a human node's prompt is literal text
//   - a join names nodes and a route names labels, never channels
func Readers(g *Graph) map[string][]string {
	out := map[string][]string{}
	for i := range g.Nodes {
		n := &g.Nodes[i]
		reads := nodeArgs(n)
		if n.Subgraph != nil {
			reads = n.Subgraph.Inputs
		}
		seen := map[string]bool{}
		for _, channel := range reads {
			if seen[channel] {
				continue
			}
			seen[channel] = true
			out[channel] = append(out[channel], n.ID)
		}
	}
	return out
}

// nodeArgs returns the arguments a node maps onto channels, for the kinds
// that take any. A kind with no args map maps nothing.
func nodeArgs(n *Node) map[string]string {
	switch {
	case n.Function != nil:
		return n.Function.Args
	case n.Tool != nil:
		return n.Tool.Args
	case n.Model != nil:
		return n.Model.Inputs
	}
	return nil
}

// nodeCapability names what a node calls, so a diagnostic can say which
// implementation reads the argument that is missing. A model node has no
// case here on purpose: it calls its kind's one runner, and the model
// name only says which server-side model that runner asks for, so the
// kind is the honest name.
func nodeCapability(n *Node) string {
	switch {
	case n.Function != nil:
		return n.Function.Fn
	case n.Tool != nil:
		return n.Tool.Tool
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
