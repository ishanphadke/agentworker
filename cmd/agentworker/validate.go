package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/ishanphadke/agentworker/internal/engine"
)

func runAgentValidate(args []string, stdout, stderr io.Writer) int {
	fset := flag.NewFlagSet("agent validate", flag.ContinueOnError)
	fset.SetOutput(stderr)
	fset.Usage = func() {
		fmt.Fprintln(stderr, "usage: agentworker agent validate <path-to-yaml>")
	}
	if err := fset.Parse(args); err != nil {
		return 2
	}
	if fset.NArg() != 1 {
		fset.Usage()
		return 2
	}
	return validateFile(fset.Arg(0), stdout, stderr)
}

// validateFile loads the definition at path and reports the result.
func validateFile(path string, stdout, stderr io.Writer) int {
	g, ok := loadDefinition(path, stderr)
	if !ok {
		return 1
	}
	fmt.Fprintf(stdout, "%s is valid: graph %q has %d node(s)\n", path, g.Name, len(g.Nodes))
	return 0
}

// loadDefinition loads the definition at path, reporting the failure and
// returning false when it will not load. It keeps the failure modes
// visibly distinct, so a user can tell a typo in the path from a syntax
// mistake from a mistake in the graph's wiring.
//
// The load itself goes through engine.Load rather than running its stages
// here. Load's doc is explicit that it owns that sequence, and validate's
// whole job is to agree with what the runtime will do: a validate that ran
// its own stages would keep passing definitions the executor rejects the
// day the two drift apart. The stage sentinels are what make one call
// still able to say which part was wrong.
//
// "agent run" reads its definition through here too, which is the other
// half of the same argument. Two loaders would be two answers to whether a
// file is runnable, and the one a user checked would not be the one that
// ran.
func loadDefinition(path string, stderr io.Writer) (*engine.Graph, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			fmt.Fprintf(stderr, "%s: no such file\n", path)
		} else {
			fmt.Fprintf(stderr, "%s: %v\n", path, err)
		}
		return nil, false
	}

	g, err := engine.Load(data, fsResolver{root: filepath.Dir(path)})
	if err != nil {
		var le *engine.LoadError
		stage := engine.LoadStage("")
		if errors.As(err, &le) {
			stage = le.Stage
		}
		switch stage {
		case engine.StageParse:
			fmt.Fprintf(stderr, "%s: not a valid definition\n", path)
		case engine.StageValidate:
			fmt.Fprintf(stderr, "%s: failed validation\n", path)
		default:
			fmt.Fprintf(stderr, "%s: could not be loaded\n", path)
		}
		fmt.Fprintln(stderr, err)
		return nil, false
	}
	return g, true
}

// fsResolver resolves a subgraph source relative to the directory the
// top-level definition lives in, which is how a real agent definition
// with subgraph references works on someone's disk.
type fsResolver struct{ root string }

func (r fsResolver) Resolve(source string) (*engine.Graph, error) {
	data, err := os.ReadFile(filepath.Join(r.root, source))
	if err != nil {
		return nil, err
	}
	return engine.Parse(data)
}
