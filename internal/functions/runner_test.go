package functions

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
)

func testGraph(t *testing.T) *engine.Graph {
	t.Helper()
	const def = `
version: v1
name: runner-test
entry: greet
state:
  name: string
  greeting: string
nodes:
  greet:
    kind: function
    fn: shout
    args:
      who: name
`
	g, err := engine.Load([]byte(def), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return g
}

// shoutBuiltin is a minimal stand-in for a library entry, kept local to
// this test file so runner tests do not depend on the shape of any real
// one.
var shoutBuiltin = Builtin{
	Args:   []string{"who"},
	Writes: map[string]engine.WriteKind{"greeting": engine.WriteAbsolute},
	Call:   shout,
}

func shout(args map[string]any) (engine.Writes, string, error) {
	who, err := argString(args, "who")
	if err != nil {
		return nil, "", err
	}
	return engine.Writes{"greeting": "HELLO " + who}, "", nil
}

func TestRunnerReadsArgsFromStateAndReturnsWrites(t *testing.T) {
	g := testGraph(t)
	node, _ := g.Node("greet")

	s := engine.NewState(g.Channels)
	if err := s.Merge(g.Channels, map[string]engine.Writes{"seed": {"name": "world"}}); err != nil {
		t.Fatalf("seeding state: %v", err)
	}

	r := NewRunner(map[string]Builtin{"shout": shoutBuiltin})
	res, err := r.Run(context.Background(), node, s)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := res.Writes["greeting"]; got != "HELLO world" {
		t.Errorf("greeting = %v, want %q", got, "HELLO world")
	}
}

func TestRunnerRejectsAnUnregisteredBuiltin(t *testing.T) {
	g := testGraph(t)
	node, _ := g.Node("greet")

	r := NewRunner(map[string]Builtin{}) // "shout" is not here
	_, err := r.Run(context.Background(), node, engine.NewState(g.Channels))
	if err == nil {
		t.Fatal("want an error for an unregistered builtin")
	}
	if !strings.Contains(err.Error(), "shout") {
		t.Errorf("want the error to name the missing builtin, got: %v", err)
	}
}

func TestRunnerRejectsAnArgMappedToAnUndeclaredChannel(t *testing.T) {
	const def = `
version: v1
name: bad-arg
entry: greet
state:
  greeting: string
nodes:
  greet:
    kind: function
    fn: shout
    args:
      who: nonexistent_channel
`
	g, err := engine.Load([]byte(def), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	node, _ := g.Node("greet")

	r := NewRunner(map[string]Builtin{"shout": shoutBuiltin})
	_, err = r.Run(context.Background(), node, engine.NewState(g.Channels))
	if err == nil {
		t.Fatal("want an error for an arg mapped to an undeclared channel")
	}
	for _, want := range []string{"who", "nonexistent_channel"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("want the error to mention %q, got: %v", want, err)
		}
	}
}

func TestRunnerWrapsABuiltinError(t *testing.T) {
	g := testGraph(t)
	node, _ := g.Node("greet")

	r := NewRunner(map[string]Builtin{"shout": shoutBuiltin})
	// "who" maps to the "name" channel, which NewState zero-values to "",
	// an empty string rather than a missing arg, so drive the failure a
	// different way: swap in a builtin that always errors.
	r.builtins["shout"] = Builtin{Call: func(args map[string]any) (engine.Writes, string, error) {
		return nil, "", errBoom
	}}

	_, err := r.Run(context.Background(), node, engine.NewState(g.Channels))
	if err == nil {
		t.Fatal("want the builtin's error to surface")
	}
	if !strings.Contains(err.Error(), "boom") || !strings.Contains(err.Error(), "shout") {
		t.Errorf("want an error naming the builtin and wrapping its cause, got: %v", err)
	}
}

func TestRunnerRejectsANonFunctionNode(t *testing.T) {
	r := NewRunner(Builtins())
	n := &engine.Node{ID: "n", Kind: engine.KindTool}
	_, err := r.Run(context.Background(), n, engine.NewState(nil))
	if err == nil {
		t.Fatal("want an error for a node with no Function config")
	}
}

var errBoom = errors.New("boom")

// A graph author's question is "what does this node have to map, and what
// will it touch". The Runner answers it from the library entry, which is
// where the implementation is too.
func TestRunnerDeclaresTheContractOfTheBuiltinTheNodeNames(t *testing.T) {
	g := testGraph(t)
	node, _ := g.Node("greet")

	r := NewRunner(map[string]Builtin{"shout": shoutBuiltin})

	args := r.RequiredArgs(node)
	if len(args) != 1 || args[0] != "who" {
		t.Errorf("RequiredArgs = %v, want [who]", args)
	}
	writes := r.Writes(node)
	if len(writes) != 1 || writes["greeting"] != engine.WriteAbsolute {
		t.Errorf("Writes = %v, want greeting as an absolute write", writes)
	}
}

// The two silences a Contract can produce mean different things, and
// engine.ValidateContracts reports them differently: nil is "no
// implementation here", and empty is "an implementation that reads
// nothing". A builtin taking no arguments must not be mistaken for one
// nobody has written.
func TestRunnerDistinguishesAnAbsentBuiltinFromAnArglessOne(t *testing.T) {
	g := testGraph(t)
	node, _ := g.Node("greet")

	absent := NewRunner(map[string]Builtin{})
	if got := absent.RequiredArgs(node); got != nil {
		t.Errorf("RequiredArgs = %#v, want nil for an fn this Runner does not have", got)
	}
	if got := absent.Writes(node); got != nil {
		t.Errorf("Writes = %#v, want nil for an fn this Runner does not have", got)
	}

	argless := NewRunner(map[string]Builtin{"shout": {Call: shout}})
	if got := argless.RequiredArgs(node); got == nil {
		t.Error("RequiredArgs = nil for a builtin that is registered but reads nothing, which reads as no implementation at all")
	}
	if got := argless.Writes(node); got == nil {
		t.Error("Writes = nil for a builtin that is registered but writes nothing, which reads as no implementation at all")
	}
}

// The library is shared: Builtins() hands out a fresh map, but the slices
// and maps inside the entries are not copied by that. A caller inspecting
// a contract must not be able to edit the library through it.
func TestRunnerContractCannotBeEditedThroughWhatItReturns(t *testing.T) {
	g := testGraph(t)
	node, _ := g.Node("greet")

	r := NewRunner(map[string]Builtin{"shout": shoutBuiltin})
	r.RequiredArgs(node)[0] = "someone_else"
	r.Writes(node)["greeting"] = engine.WriteDelta

	if got := r.RequiredArgs(node); got[0] != "who" {
		t.Errorf("RequiredArgs = %v after a caller wrote to an earlier result, want [who]", got)
	}
	if got := r.Writes(node); got["greeting"] != engine.WriteAbsolute {
		t.Errorf("Writes = %v after a caller wrote to an earlier result, want an absolute write", got)
	}
}

// The whole point of Part B is that this graph is caught before it runs.
// increment_attempts writes a delta, math-worksheet's count_attempt mapped
// no args at all, and both were invisible until the run died.
func TestShippedLibraryDeclaresEnoughToCatchAMiscalledBuiltin(t *testing.T) {
	const def = `
version: v1
name: miscalled
entry: bump
state:
  attempts: integer
  limit: integer
nodes:
  bump:
    kind: function
    fn: increment_attempts
`
	g, err := engine.Load([]byte(def), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	diags := engine.ValidateContracts(g, NewRunner(Builtins()))
	var messages []string
	for _, d := range diags {
		if d.Severity != engine.Error {
			t.Errorf("%v, want every diagnostic here to be an error", d)
		}
		messages = append(messages, d.Message)
	}
	joined := strings.Join(messages, "\n")
	for _, want := range []string{"attempts", "limit", "delta"} {
		if !strings.Contains(joined, want) {
			t.Errorf("diagnostics %v, want them to mention %q", diags, want)
		}
	}
}
