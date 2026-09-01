package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/signal"
	"path/filepath"

	"github.com/goccy/go-yaml"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// grantsDir is the directory under the home that holds one grants file per
// thread, beside the checkpoint and span databases.
const grantsDir = "grants"

// resumeOptions is everything "agent resume" takes from the command line.
type resumeOptions struct {
	path   string
	thread string
	route  string
	home   string

	// at is the checkpoint the answer is given against. It defaults to the
	// thread's latest, and atGiven records whether the caller named one, so
	// a stale callback answering an older checkpoint can be refused rather
	// than silently retargeted at whatever the thread is parked on now.
	at      int
	atGiven bool

	set   stringList
	grant bool
}

func runAgentResume(args []string, stdout, stderr io.Writer) int {
	var o resumeOptions

	fset := flag.NewFlagSet("agent resume", flag.ContinueOnError)
	fset.SetOutput(stderr)
	fset.Usage = func() {
		fmt.Fprintln(stderr, "usage: agentworker agent resume [flags] <definition> <thread> <route>")
		fset.PrintDefaults()
	}
	fset.StringVar(&o.home, "home", "", "directory holding the checkpoint and span databases (default ~/"+homeName+")")
	fset.IntVar(&o.at, "at", -1, "checkpoint the answer is given against (default: the thread's latest)")
	fset.Var(&o.set, "set", "value a human node takes, as name=value, repeatable")
	fset.BoolVar(&o.grant, "grant", false, "also allow this exact surface on this thread from now on")

	if err := fset.Parse(args); err != nil {
		return 2
	}
	if fset.NArg() != 3 {
		fset.Usage()
		return 2
	}
	o.atGiven = o.at >= 0
	o.path, o.thread, o.route = fset.Arg(0), fset.Arg(1), fset.Arg(2)

	return resumeDefinition(o, stdout, stderr)
}

// resumeDefinition answers a parked thread: it approves the pending ask
// with the route the person chose, layers the thread's durable grants,
// and then continues the run through the same loop "agent run" reaches
// after Start (see driveToCompletion), so the two cannot drift.
//
// Everything it can refuse, it refuses before Approve writes anything. A
// bad definition, a home it cannot open, a thread that is not waiting, a
// stale --at: each of those is caught before the answer is recorded.
func resumeDefinition(o resumeOptions, stdout, stderr io.Writer) int {
	g, ok := loadDefinition(o.path, stderr)
	if !ok {
		return 1
	}

	writes, err := initialWrites(g, o.set)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	home, err := openHome(o.home)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	checkpoints, err := engine.OpenSQLite(filepath.Join(home, "checkpoints.db"))
	if err != nil {
		fmt.Fprintf(stderr, "opening the checkpoint store: %v\n", err)
		return 1
	}
	defer checkpoints.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	// The parked checkpoint is read before anything is layered or written:
	// it names the checkpoint an answer defaults against, and it carries
	// the surface a grant is for.
	latest, err := checkpoints.Latest(ctx, o.thread)
	if err != nil {
		if errors.Is(err, engine.ErrNoCheckpoint) {
			fmt.Fprintf(stderr, "no thread %q in %s to resume\n", o.thread, home)
			return 1
		}
		fmt.Fprintf(stderr, "reading thread %q: %v\n", o.thread, err)
		return 1
	}
	if latest.Status != engine.StatusAwaitingApproval {
		fmt.Fprintf(stderr, "thread %q is %s, not waiting for a person\n", o.thread, latest.Status)
		return 1
	}

	at := latest.Seq
	if o.atGiven {
		at = o.at
	}

	// The grant is written before the rule set is built, so the resumed
	// run that follows sees it: a surface the person grants is allowed for
	// the rest of this thread's asks, not only remembered for next time.
	// It is refused on a human node, which has no surface to grant, and
	// skipped when the answer is stale, since Approve will reject that
	// answer and no grant should be written for one it turns away.
	if o.grant {
		ask, ok := decodeAsk(latest.ParkPayload)
		if latest.ParkSurface == "" || !ok || ask.Tool == "" {
			fmt.Fprintf(stderr, "agent resume: --grant needs a permission ask with a surface, and node %q has none to grant\n", latest.Node)
			return 2
		}
		if at == latest.Seq {
			rule := permissions.Rule{Tool: ask.Tool, Pattern: latest.ParkSurface}.String()
			if err := appendGrant(home, o.thread, rule); err != nil {
				fmt.Fprintln(stderr, err)
				return 1
			}
			fmt.Fprintf(stdout, "granted %s on thread %s\n", rule, o.thread)
		}
	}

	// Every resume layers this thread's accumulated grants, whether or not
	// this call adds one, so a surface granted on an earlier resume keeps
	// running unattended on a later one.
	ro := runOptions{home: home, grantThread: o.thread}
	rules, err := ruleSet(home, ro)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	aliases, _, err := readModels(home, "")
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	spans, err := observability.OpenSQLiteRecorder(filepath.Join(home, "spans.db"))
	if err != nil {
		fmt.Fprintf(stderr, "opening the span store: %v\n", err)
		return 1
	}
	defer spans.Close()

	// The document root is the definition's own directory, derived the way
	// runDefinition derives it, because resume is handed the same
	// definition path the run was. So a thread parked on a document_extract
	// ask resumes against the root the run had rather than against nothing.
	docRoot, err := filepath.Abs(filepath.Dir(o.path))
	if err != nil {
		fmt.Fprintf(stderr, "resolving the definition's directory: %v\n", err)
		return 1
	}

	// No memory store and no embedder: resume takes no memory flags of its
	// own, so a thread parked on a memory tool still cannot be answered
	// here. agentworker-jes carries the design for resume inheriting the
	// run's flags, and this deliberately does not anticipate it.
	registry, err := registryOver(rules, spans, &models.Runner{Aliases: aliases}, nil, nil, docRoot)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	e := &engine.Executor{Graph: g, Runner: registry, Checkpointer: checkpoints}

	if _, err := e.Approve(ctx, o.thread, at, o.route, writes); err != nil {
		fmt.Fprintf(stderr, "answering thread %s: %v\n", o.thread, err)
		return 1
	}

	fmt.Fprintf(stdout, "resuming %q as thread %s\n", g.Name, o.thread)
	fmt.Fprintf(stdout, "state in %s\n", home)

	return driveToCompletion(ctx, e, nil, o.thread, stdout, stderr)
}

// decodeAsk recovers the tool and surface a permission ask parked with, so
// a grant can name the call the person was actually shown rather than one
// re-derived from a definition that may have changed under the wait. It is
// the CLI decoding a payload the engine only ever carries: internal/engine
// cannot read internal/tools, but the renderer that offers --grant can.
func decodeAsk(payload json.RawMessage) (tools.Ask, bool) {
	if len(payload) == 0 {
		return tools.Ask{}, false
	}
	var ask tools.Ask
	if err := json.Unmarshal(payload, &ask); err != nil {
		return tools.Ask{}, false
	}
	return ask, true
}

// grantsFile is one thread's durable grants: allow rules in the same wire
// format permissions.yaml uses, so a person can read or edit the file and
// ruleSet can layer it in with the parser it already has.
type grantsFile struct {
	Allow []string `yaml:"allow"`
}

// grantPath is where a thread's grants live: beside the checkpoints, keyed
// by thread, since a grant is scoped to the one thread's run.
func grantPath(home, thread string) string {
	return filepath.Join(home, grantsDir, thread+".yaml")
}

// readGrants returns the allow rules granted on a thread, or nothing when
// none have been. A thread nobody has granted anything on has no file, and
// that is the ordinary state rather than an error.
func readGrants(home, thread string) ([]string, error) {
	path := grantPath(home, thread)
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("thread %q grants %s: %w", thread, path, err)
	}
	var f grantsFile
	if err := yaml.UnmarshalWithOptions(data, &f, yaml.Strict()); err != nil {
		return nil, fmt.Errorf("thread %q grants %s: %w", thread, path, err)
	}
	return f.Allow, nil
}

// appendGrant adds rule to a thread's grants, creating the file the first
// time. It is idempotent: granting the same surface twice leaves one rule,
// so a person who approves the same call twice does not grow the file.
func appendGrant(home, thread, rule string) error {
	have, err := readGrants(home, thread)
	if err != nil {
		return err
	}
	for _, r := range have {
		if r == rule {
			return nil
		}
	}
	have = append(have, rule)

	data, err := yaml.Marshal(grantsFile{Allow: have})
	if err != nil {
		return fmt.Errorf("thread %q grants: %w", thread, err)
	}
	path := grantPath(home, thread)
	// 0o700 on the directory and 0o600 on the file for the reason the home
	// itself is private: a grant records what a person allowed on their
	// own run, and is nobody else's business.
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("creating %s: %w", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		return fmt.Errorf("writing thread %q grants: %w", thread, err)
	}
	return nil
}
