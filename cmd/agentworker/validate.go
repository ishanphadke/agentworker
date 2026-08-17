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

// validateFile loads the definition at path and reports the result. It
// keeps three failure modes visibly distinct, so a user can tell a typo in
// the path from a syntax mistake from a mistake in the graph itself:
// reading the file, parsing and inlining it into a runnable graph, and
// validating that graph's wiring.
func validateFile(path string, stdout, stderr io.Writer) int {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			fmt.Fprintf(stderr, "%s: no such file\n", path)
		} else {
			fmt.Fprintf(stderr, "%s: %v\n", path, err)
		}
		return 1
	}

	g, err := engine.Parse(data)
	if err != nil {
		fmt.Fprintf(stderr, "%s: not a valid definition\n", path)
		fmt.Fprintln(stderr, err)
		return 1
	}

	g, err = engine.Inline(g, fsResolver{root: filepath.Dir(path)})
	if err != nil {
		fmt.Fprintf(stderr, "%s: could not be loaded\n", path)
		fmt.Fprintln(stderr, err)
		return 1
	}

	if err := engine.Validate(g); err != nil {
		fmt.Fprintf(stderr, "%s: failed validation\n", path)
		fmt.Fprintln(stderr, err)
		return 1
	}

	fmt.Fprintf(stdout, "%s is valid: graph %q has %d node(s)\n", path, g.Name, len(g.Nodes))
	return 0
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
