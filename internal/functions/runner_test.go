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

// shout is a minimal stand-in builtin, kept local to this test file so
// runner tests do not depend on the shape of any real one.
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

	r := NewRunner(map[string]Func{"shout": shout})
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

	r := NewRunner(map[string]Func{}) // "shout" is not here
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

	r := NewRunner(map[string]Func{"shout": shout})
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

	r := NewRunner(map[string]Func{"shout": shout})
	// "who" maps to the "name" channel, which NewState zero-values to "",
	// an empty string rather than a missing arg, so drive the failure a
	// different way: swap in a builtin that always errors.
	r.funcs["shout"] = func(args map[string]any) (engine.Writes, string, error) {
		return nil, "", errBoom
	}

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
