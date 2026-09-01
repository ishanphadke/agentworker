package engine

import (
	"context"
	"strings"
	"testing"
)

// contractRunner is a Runner that declares a contract for the fn a
// function node names, looked up in tables the test supplies. It stands in
// for internal/functions here so the engine's half of this can be tested
// without importing the builtin library, which is the dependency direction
// Contract exists to preserve.
type contractRunner struct {
	args   map[string][]string
	writes map[string]map[string]WriteKind
	// always is the CertainWriter half, left empty by a table modelling
	// a builtin, whose writes depend on the route it takes.
	always map[string]map[string]WriteKind
}

func (r *contractRunner) Run(ctx context.Context, n *Node, s *State) (Result, error) {
	return Result{}, nil
}

func (r *contractRunner) RequiredArgs(n *Node) []string {
	if n.Function == nil {
		return nil
	}
	a, ok := r.args[n.Function.Fn]
	if !ok {
		return nil
	}
	return append(make([]string, 0, len(a)), a...)
}

func (r *contractRunner) Writes(n *Node) map[string]WriteKind {
	return r.declared(n, r.writes)
}

func (r *contractRunner) AlwaysWrites(n *Node) map[string]WriteKind {
	return r.declared(n, r.always)
}

func (r *contractRunner) declared(n *Node, table map[string]map[string]WriteKind) map[string]WriteKind {
	if n.Function == nil {
		return nil
	}
	w, ok := table[n.Function.Fn]
	if !ok {
		return nil
	}
	out := make(map[string]WriteKind, len(w))
	for k, v := range w {
		out[k] = v
	}
	return out
}

// knownFn is registered in both tables, so a node naming it is one the
// runner can be held to.
func knownFn(args []string, writes map[string]WriteKind) *contractRunner {
	return &contractRunner{
		args:   map[string][]string{"known": args},
		writes: map[string]map[string]WriteKind{"known": writes},
	}
}

func contractGraph(channels []Channel, nodes ...Node) *Graph {
	return &Graph{Name: "contracts", Entry: nodes[0].ID, Channels: channels, Nodes: nodes}
}

func functionNode(id, fn string, args map[string]string) Node {
	return Node{ID: id, Kind: KindFunction, Function: &FunctionNode{Fn: fn, Args: args}}
}

func onlyDiagnostic(t *testing.T, diags []Diagnostic) Diagnostic {
	t.Helper()
	if len(diags) != 1 {
		t.Fatalf("got %d diagnostics, want exactly 1: %v", len(diags), diags)
	}
	return diags[0]
}

// A Runner that says nothing about itself is still a Runner. Reporting
// every node of a graph run by one would make the pass noise rather than
// signal.
func TestValidateContractsIsSilentForARunnerThatDeclaresNothing(t *testing.T) {
	g := contractGraph(nil, functionNode("step", "known", nil))
	plain := RunnerFunc(func(ctx context.Context, n *Node, s *State) (Result, error) {
		return Result{}, nil
	})

	if diags := ValidateContracts(g, plain); len(diags) != 0 {
		t.Errorf("got %v, want nothing from a runner that is not a Contract", diags)
	}
}

// An fn nothing implements is the built-in library being behind the
// definitions, which is a roadmap item and not a mistake in the file.
func TestValidateContractsWarnsOnAnFnNoRunnerImplements(t *testing.T) {
	g := contractGraph(nil, functionNode("step", "not_written_yet", nil))

	d := onlyDiagnostic(t, ValidateContracts(g, knownFn(nil, nil)))
	if d.Severity != Warning {
		t.Errorf("severity = %v, want a warning", d.Severity)
	}
	if d.Node != "step" {
		t.Errorf("node = %q, want %q", d.Node, "step")
	}
	if !strings.Contains(d.Message, "not_written_yet") {
		t.Errorf("message = %q, want it to name the fn", d.Message)
	}
}

// A builtin that reads nothing is not a builtin nobody implements, and the
// warning must not fire on it. This is the case that makes the difference
// between the two worth having at all.
func TestValidateContractsDoesNotWarnOnABuiltinThatReadsAndWritesNothing(t *testing.T) {
	g := contractGraph(nil, functionNode("step", "known", nil))

	if diags := ValidateContracts(g, knownFn(nil, nil)); len(diags) != 0 {
		t.Errorf("got %v, want nothing: the runner does implement this fn", diags)
	}
}

// This is agentworker-4op: the node parses, validates, and dies mid-run
// with "missing arg" once the model calls upstream of it have been paid
// for.
func TestValidateContractsErrorsOnAnArgTheNodeNeverMaps(t *testing.T) {
	g := contractGraph(
		[]Channel{{Name: "passed", Type: TypeInteger, Reducer: ReducerAdd}},
		functionNode("gate", "known", map[string]string{"passed": "passed"}),
	)

	d := onlyDiagnostic(t, ValidateContracts(g, knownFn([]string{"passed", "required"}, nil)))
	if d.Severity != Error {
		t.Errorf("severity = %v, want an error", d.Severity)
	}
	if d.Node != "gate" {
		t.Errorf("node = %q, want %q", d.Node, "gate")
	}
	if !strings.Contains(d.Message, "required") {
		t.Errorf("message = %q, want it to name the unmapped arg", d.Message)
	}
	if strings.Contains(d.Message, `"passed"`) {
		t.Errorf("message = %q, want it to say nothing about the arg that is mapped", d.Message)
	}
}

// This is agentworker-e3n. Under replace the counter pins at the delta and
// the retry loop only ends at DefaultMaxSteps, which is a run that costs
// real money to discover.
func TestValidateContractsErrorsOnADeltaIntoAChannelThatCannotAddIt(t *testing.T) {
	for _, reducer := range []Reducer{ReducerReplace, ReducerAppend} {
		t.Run(reducer.String(), func(t *testing.T) {
			g := contractGraph(
				[]Channel{{Name: "attempts", Type: TypeArray, Reducer: reducer}},
				functionNode("bump", "known", nil),
			)

			d := onlyDiagnostic(t, ValidateContracts(g, knownFn(nil, map[string]WriteKind{"attempts": WriteDelta})))
			if d.Severity != Error {
				t.Errorf("severity = %v, want an error", d.Severity)
			}
			if !strings.Contains(d.Message, "attempts") || !strings.Contains(d.Message, "delta") {
				t.Errorf("message = %q, want it to name the channel and say the write is a delta", d.Message)
			}
		})
	}
}

func TestValidateContractsAcceptsADeltaIntoAnAddChannel(t *testing.T) {
	g := contractGraph(
		[]Channel{{Name: "attempts", Type: TypeInteger, Reducer: ReducerAdd}},
		functionNode("bump", "known", nil),
	)

	if diags := ValidateContracts(g, knownFn(nil, map[string]WriteKind{"attempts": WriteDelta})); len(diags) != 0 {
		t.Errorf("got %v, want nothing: add is the reducer a delta is for", diags)
	}
}

// An absolute write is a value that stands on its own. replace takes it as
// the new value and append collects it alongside the others, so under
// either the channel holds exactly what was written and neither is worth
// reporting. add is the one that does not, below.
func TestValidateContractsAcceptsAnAbsoluteWriteUnderReplaceAndAppend(t *testing.T) {
	for _, reducer := range []Reducer{ReducerReplace, ReducerAppend} {
		t.Run(reducer.String(), func(t *testing.T) {
			g := contractGraph(
				[]Channel{{Name: "failures", Type: TypeArray, Reducer: reducer}},
				functionNode("check", "known", nil),
			)

			diags := ValidateContracts(g, knownFn(nil, map[string]WriteKind{"failures": WriteAbsolute}))
			if len(diags) != 0 {
				t.Errorf("got %v, want nothing", diags)
			}
		})
	}
}

// This is agentworker-jet, the mirror of the delta case. pick_cheapest
// declares price as an absolute write, and pointed at an add channel it
// passed this check with nothing to say while price went 12.5, 25, 37.5
// across entries: add folds the write into what is there, so a value that
// means "exactly this" compounds.
func TestValidateContractsErrorsOnAnAbsoluteWriteIntoAnAddChannel(t *testing.T) {
	g := contractGraph(
		[]Channel{{Name: "price", Type: TypeNumber, Reducer: ReducerAdd}},
		functionNode("compare", "known", nil),
	)

	d := onlyDiagnostic(t, ValidateContracts(g, knownFn(nil, map[string]WriteKind{"price": WriteAbsolute})))
	if d.Severity != Error {
		t.Errorf("severity = %v, want an error", d.Severity)
	}
	if d.Node != "compare" {
		t.Errorf("node = %q, want %q", d.Node, "compare")
	}
	if !strings.Contains(d.Message, "price") || !strings.Contains(d.Message, "absolute") || !strings.Contains(d.Message, "accumulates") {
		t.Errorf("message = %q, want it to name the channel, say the write is absolute, and say why add cannot take one", d.Message)
	}
}

// State.Merge rejects this at runtime, which is after the step that
// produced the write has already run.
func TestValidateContractsErrorsOnAWriteToAnUndeclaredChannel(t *testing.T) {
	g := contractGraph(nil, functionNode("step", "known", nil))

	d := onlyDiagnostic(t, ValidateContracts(g, knownFn(nil, map[string]WriteKind{"nowhere": WriteAbsolute})))
	if d.Severity != Error {
		t.Errorf("severity = %v, want an error", d.Severity)
	}
	if !strings.Contains(d.Message, "nowhere") {
		t.Errorf("message = %q, want it to name the channel", d.Message)
	}
}

// One pass, every problem. Stopping at the first is what makes fixing a
// graph with several a sequence of runs rather than one.
func TestValidateContractsReportsEveryProblemAtOnce(t *testing.T) {
	g := contractGraph(
		[]Channel{{Name: "attempts", Type: TypeInteger, Reducer: ReducerReplace}},
		functionNode("bump", "known", nil),
		functionNode("later", "not_written_yet", nil),
	)

	diags := ValidateContracts(g, knownFn([]string{"limit"}, map[string]WriteKind{"attempts": WriteDelta}))
	if len(diags) != 3 {
		t.Fatalf("got %d diagnostics, want 3 (a missing arg, a bad delta, an unimplemented fn): %v", len(diags), diags)
	}

	var warnings, errs int
	for _, d := range diags {
		switch d.Severity {
		case Warning:
			warnings++
		case Error:
			errs++
		}
	}
	if warnings != 1 || errs != 2 {
		t.Errorf("got %d warnings and %d errors, want 1 and 2: %v", warnings, errs, diags)
	}
}

// A Registry satisfies Contract whatever its backends do, the same way it
// satisfies Resumer whatever they do, so what it reports has to come from
// the backend registered for the kind.
func TestRegistryDelegatesContractToTheBackendForTheKind(t *testing.T) {
	reg := NewRegistry().Register(KindFunction, knownFn([]string{"who"}, map[string]WriteKind{"greeting": WriteAbsolute}))
	n := functionNode("step", "known", nil)

	var c Contract = reg
	if got := c.RequiredArgs(&n); len(got) != 1 || got[0] != "who" {
		t.Errorf("RequiredArgs = %v, want the backend's [who]", got)
	}
	if got := c.Writes(&n); len(got) != 1 || got["greeting"] != WriteAbsolute {
		t.Errorf("Writes = %v, want the backend's greeting", got)
	}
}

// Declaring a contract is optional. A kind with no backend, and a backend
// that declares nothing, both have to come back as nothing to say rather
// than as a panic or an invented answer.
func TestRegistryReportsNothingWhereNoBackendDeclaresAContract(t *testing.T) {
	silent := RunnerFunc(func(ctx context.Context, n *Node, s *State) (Result, error) {
		return Result{}, nil
	})
	reg := NewRegistry().Register(KindFunction, silent)

	fn := functionNode("step", "known", nil)
	model := Node{ID: "ask", Kind: KindModel, Model: &ModelNode{Model: "fast", Prompt: "hi"}}

	for _, n := range []Node{fn, model} {
		t.Run(n.Kind.String(), func(t *testing.T) {
			if got := reg.RequiredArgs(&n); got != nil {
				t.Errorf("RequiredArgs = %v, want nil", got)
			}
			if got := reg.Writes(&n); got != nil {
				t.Errorf("Writes = %v, want nil", got)
			}
		})
	}
}

// A Registry answers for many kinds, and its silence about a kind no
// backend describes is the state of the runners rather than the graph:
// warning on it would tag every human node in every definition. Silence
// about a capability its function backend really lacks is the graph
// naming something nobody has written, and still says so.
func TestValidateContractsSkipsKindsNoBackendDescribes(t *testing.T) {
	reg := NewRegistry().Register(KindFunction, knownFn(nil, nil))
	g := contractGraph(nil,
		functionNode("step", "not_written_yet", nil),
		Node{ID: "gate", Kind: KindHuman, Human: &HumanNode{Prompt: "ok?"}},
		Node{ID: "ask", Kind: KindModel, Model: &ModelNode{Model: "fast", Prompt: "hi"}},
	)

	d := onlyDiagnostic(t, ValidateContracts(g, reg))
	if d.Severity != Warning || d.Node != "step" {
		t.Errorf("got %v, want only the warning for %q", d, "step")
	}
	if !strings.Contains(d.Message, "not_written_yet") {
		t.Errorf("message = %q, want it to name the fn", d.Message)
	}
}
