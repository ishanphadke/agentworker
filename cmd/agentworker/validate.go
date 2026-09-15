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
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/subgraphs"
)

func runAgentValidate(args []string, stdout, stderr io.Writer) int {
	var home, modelsPath string

	fset := flag.NewFlagSet("agent validate", flag.ContinueOnError)
	fset.SetOutput(stderr)
	fset.Usage = func() {
		fmt.Fprintln(stderr, "usage: agentworker agent validate [flags] <path-to-yaml>")
		fset.PrintDefaults()
	}
	// The same two flags "agent run" reads its model configuration with,
	// because the alias check below asks whether this definition will run
	// on this machine, and that is the machine's configuration.
	fset.StringVar(&home, "home", "", "directory holding the machine's configuration (default ~/"+homeName+")")
	fset.StringVar(&modelsPath, "models", "", "model configuration file mapping aliases to installed models (default <home>/"+modelsName+", when it exists)")
	if err := fset.Parse(args); err != nil {
		return 2
	}
	if fset.NArg() != 1 {
		fset.Usage()
		return 2
	}

	dir, err := homeDir(home)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	aliases, source, err := readModels(dir, modelsPath)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return validateWith(fset.Arg(0), aliases, source, stdout, stderr)
}

// validateFile validates the definition at path against the runners alone,
// with no machine configuration: no alias table, and so every model name
// reported as one the server will receive as written. validateWith is the
// same check with a machine's table in hand, and is what the command runs.
func validateFile(path string, stdout, stderr io.Writer) int {
	return validateWith(path, nil, "", stdout, stderr)
}

// validateWith loads the definition at path and reports the result.
//
// Three passes, and they answer different questions. engine.Load settles
// whether the graph can be built at all, which needs no runners and is why
// Load owns it. engine.ValidateContracts settles whether it will run
// against the runners that would run it, which is a question only
// something holding those runners can ask, so the command asks it here.
// aliasDiagnostics settles what each model name will reach the server as,
// given the alias table read from source, which only something holding
// that table can ask.
//
// The two severities exit differently. A warning is something that could
// not be checked rather than something found wrong: an fn no registered
// runner implements, which is the built-in library being smaller than what
// the definitions reach for, or a model name no alias maps, which the
// model layer cannot tell from a model named on purpose. Both are reported
// and the file still counts as valid. An error is a capability that does
// exist being used wrongly, which will fail the run.
func validateWith(path string, aliases models.Aliases, source string, stdout, stderr io.Writer) int {
	g, ok := loadDefinition(path, stderr)
	if !ok {
		return 1
	}

	registry, err := validationRegistry()
	if err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", path, err)
		return 1
	}

	if failed := checkContracts(g, registry, aliases, source, path, stderr); failed {
		return 1
	}

	fmt.Fprintf(stdout, "%s is valid: graph %q has %d node(s)\n", path, g.Name, len(g.Nodes))
	return 0
}

// aliasDiagnostics reports each model name the alias table leaves unmapped,
// on model and agent nodes alike, since an agent node's model will resolve
// through the same table once it has a runner.
//
// A warning rather than an error, by the definition engine.Warning gives:
// the model layer sends an unmapped name to the server as written, because
// it cannot tell an alias nobody defined from a model named directly (see
// models.Aliases), so this is something that could not be checked rather
// than something found wrong. Saying what the server will receive, and
// where an alias for it would go, is what lets the author tell the two
// apart before a run finds out from the server.
func aliasDiagnostics(g *engine.Graph, aliases models.Aliases, source string) []engine.Diagnostic {
	var out []engine.Diagnostic
	for i := range g.Nodes {
		n := &g.Nodes[i]
		var name string
		switch {
		case n.Model != nil:
			name = n.Model.Model
		case n.Agent != nil:
			name = n.Agent.Model
		default:
			continue
		}
		if _, aliased := aliases.Resolve(name); aliased {
			continue
		}
		msg := fmt.Sprintf("names model %q, which no alias maps, so the server receives it as written", name)
		if source != "" {
			msg = fmt.Sprintf("names model %q, which is not an alias in %s, so the server receives it as written", name, source)
		}
		out = append(out, engine.Diagnostic{Severity: engine.Warning, Node: n.ID, Message: msg})
	}
	return out
}

// validationRegistry builds the dispatch table "agent run" builds, so what
// validate checks against is what would run. Building the whole table
// rather than the subset that declares a contract today is the point: the
// day a backend gains one, this picks it up instead of quietly not.
//
// The collaborators a run supplies are stubbed out because validation
// dispatches nothing. No permission is consulted, so an empty rule set
// changes no answer, and no call happens, so there is no span to record
// and no model runner to configure: the alias table is checked by
// aliasDiagnostics directly rather than through a runner that never
// sends. The memory tools are in the table over no store for the same
// reason. Whether a run registers them is the one thing its configuration
// decides about the table, and validate takes no memory configuration,
// which is a fact about the machine and not about the definition, so it
// checks against the larger of the two tables a run can build. A memory
// tool called wrongly is then refused here as a run with memory
// configured refuses it, instead of passed with a warning that the tool
// is unimplemented.
func validationRegistry() (*engine.Registry, error) {
	return dispatchTable(permissions.RuleSet{}, discardRecorder{}, models.NewRunner(""), nil, nil, "", "", true, nil)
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

	g, err := engine.Load(data, subgraphs.Resolver{Next: fsResolver{root: filepath.Dir(path)}})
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
// with subgraph references works on someone's disk. It sits under
// subgraphs.Resolver, which claims the "builtin:" sources first, so a
// shipped step needs no file and every other source still means a path.
type fsResolver struct{ root string }

func (r fsResolver) Resolve(source string) (*engine.Graph, error) {
	data, err := os.ReadFile(filepath.Join(r.root, source))
	if err != nil {
		return nil, err
	}
	return engine.Parse(data)
}

// checkContracts runs the runner-aware pass and reports what it found,
// returning whether anything was an error. It is one function rather than
// a loop in each command so that validate and run cannot drift: the defect
// agentworker-78 was filed against was that a graph validate accepted died
// mid-run, and the fix for that is worth nothing if run is allowed to skip
// the same check. Warnings print and do not stop anything; an error prints
// and the caller refuses to go on.
func checkContracts(g *engine.Graph, r engine.Runner, aliases models.Aliases, source, path string, stderr io.Writer) bool {
	diags := engine.ValidateContracts(g, r)
	diags = append(diags, aliasDiagnostics(g, aliases, source)...)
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
	return failed
}
