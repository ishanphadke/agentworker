package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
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
//
// Two passes, and they answer different questions. engine.Load settles
// whether the graph can be built at all, which needs no runners and is why
// Load owns it. engine.ValidateContracts settles whether it will run
// against the runners that would run it, which is a question only
// something holding those runners can ask, so the command asks it here.
//
// The two severities exit differently. A warning is an fn no registered
// runner implements, which is the built-in library being smaller than what
// the definitions reach for rather than a mistake in the file, so it is
// reported and the file still counts as valid. An error is a capability
// that does exist being used wrongly, which will fail the run.
func validateFile(path string, stdout, stderr io.Writer) int {
	g, ok := loadDefinition(path, stderr)
	if !ok {
		return 1
	}

	registry, err := validationRegistry()
	if err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", path, err)
		return 1
	}

	diags := engine.ValidateContracts(g, registry)
	failed := false
	for _, d := range diags {
		if d.Severity == engine.Error {
			failed = true
			break
		}
	}
	if failed {
		fmt.Fprintf(stderr, "%s: failed contract validation\n", path)
	} else if len(diags) > 0 {
		fmt.Fprintf(stderr, "%s: contract warnings, which do not stop a run\n", path)
	}
	for _, d := range diags {
		fmt.Fprintf(stderr, "  %s\n", d)
	}
	if failed {
		return 1
	}

	fmt.Fprintf(stdout, "%s is valid: graph %q has %d node(s)\n", path, g.Name, len(g.Nodes))
	return 0
}

// validationRegistry builds the dispatch table "agent run" builds, so what
// validate checks against is what would run. Building the whole table
// rather than the subset that declares a contract today is the point: the
// day a backend gains one, this picks it up instead of quietly not.
//
// The two collaborators a run supplies are stubbed out because validation
// dispatches nothing. No permission is consulted, so an empty rule set
// changes no answer, and no call happens, so there is no span to record.
// Memory is nil for the same reason an unconfigured run registers no
// memory tools: validate takes no memory configuration, so it checks the
// table such a run would dispatch against.
func validationRegistry() (*engine.Registry, error) {
	return newRegistry(permissions.RuleSet{}, discardRecorder{}, "", nil, nil)
}

// discardRecorder satisfies the Recorder a tool backend requires without a
// database behind it. It is only ever reachable from validationRegistry,
// where nothing dispatches a tool call, so nothing it drops was ever
// produced.
type discardRecorder struct{}

func (discardRecorder) Record(ctx context.Context, span observability.Span) (observability.Span, error) {
	return span, nil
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
