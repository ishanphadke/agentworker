package engine

import (
	"fmt"
	"sort"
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

// Severity separates a problem the author can fix from one they may not be
// able to yet.
type Severity int

const (
	// Warning is something ValidateContracts could not check rather than
	// something it found wrong, such as an fn no registered runner
	// implements. The built-in library is deliberately smaller than what
	// the definitions reference, so this is a roadmap item and not a
	// mistake.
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

	var out []Diagnostic
	add := func(s Severity, id, format string, args ...any) {
		out = append(out, Diagnostic{Severity: s, Node: id, Message: fmt.Sprintf(format, args...)})
	}

	for i := range g.Nodes {
		n := &g.Nodes[i]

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
