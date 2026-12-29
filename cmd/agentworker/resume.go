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
	"time"

	"github.com/goccy/go-yaml"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/mcp"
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

	// routeOmitted records that the command line left the route out,
	// which is an answer only to a human node that declares no routes:
	// the acknowledgement that a person has taken over. It is checked
	// against the parked node once the thread is read, since only then is
	// it known whether that node offered a choice.
	routeOmitted bool

	// at is the checkpoint the answer is given against. It defaults to the
	// thread's latest, and atGiven records whether the caller named one, so
	// a stale callback answering an older checkpoint can be refused rather
	// than silently retargeted at whatever the thread is parked on now.
	at      int
	atGiven bool

	set   stringList
	grant bool

	// cli holds the runtime flags this invocation passed, and given names
	// the ones it actually passed. Both are needed: an empty --model-url
	// and an omitted --model-url leave the same empty string behind, and
	// only one of them means "inherit what the run used".
	cli   threadOptions
	given map[string]bool

	// added is the --deny, --ask and --allow rules this invocation passed.
	// They are added to the rules the thread inherited, never in place of
	// them: see flagRules.
	added flagRules

	// live is where this resumed run publishes itself while it runs,
	// for a client watching over the API. The resumed half of a run is
	// as watchable as the half that parked, and the zero value is what
	// the command line builds: see broker.go.
	live live

	// after is set by the daemon's queue for a job whose process died: the
	// thread is continued from its newest checkpoint with nothing to
	// answer. Nil is every resume a person makes.
	after *deadRun
}

// deadRun is what the queue knows of a run it continues that the thread
// itself may not. A process can die between a run's first checkpoint and
// the record of what it was invoked with (see startThread), and falling
// back to defaults then would continue the run without its deny rules.
type deadRun struct {
	// invoked is the run's own options, or nil when the job was a resume,
	// whose thread recorded its options long before.
	invoked *runOptions
}

func runAgentResume(args []string, stdout, stderr io.Writer) int {
	var o resumeOptions

	fset := flag.NewFlagSet("agent resume", flag.ContinueOnError)
	fset.SetOutput(stderr)
	fset.Usage = func() {
		fmt.Fprintln(stderr, "usage: agentworker agent resume [flags] <definition> <thread> [<route>]")
		fset.PrintDefaults()
	}
	fset.StringVar(&o.home, "home", "", "directory holding the checkpoint and span databases (default ~/"+homeName+")")
	fset.IntVar(&o.at, "at", -1, "checkpoint the answer is given against (default: the thread's latest)")
	fset.Var(&o.set, "set", "value a human node takes, as name=value, repeatable")
	fset.BoolVar(&o.grant, "grant", false, "also allow this exact surface on this thread from now on")
	// The runtime flags "agent run" takes, because the resumed half of a
	// run has to reach the same model server, register the same tools and
	// be judged by the same rules as the half that parked. Each defaults
	// to what the thread's run used rather than to this build's default,
	// so leaving them all out is the ordinary case and is what makes a
	// parked agent resumable at all.
	fset.StringVar(&o.cli.ModelURL, "model-url", "", "base URL of an OpenAI-compatible model server (default: the thread's)")
	fset.StringVar(&o.cli.Rules, "permissions", "", "permission rules file (default: the thread's)")
	fset.StringVar(&o.cli.Models, "models", "", "model configuration file mapping aliases to installed models (default: the thread's)")
	fset.StringVar(&o.cli.MemoryDir, "memory-dir", "", "directory of the cross-run memory store, activating the memory tools (default: the thread's)")
	fset.StringVar(&o.cli.MemoryGroup, "memory-group", "", "memory group this run reads and writes as (default: the thread's)")
	// Rule flags as "agent run" takes them, added to the ones the thread
	// inherited rather than replacing them, so a resume can never drop a
	// deny the run was given.
	fset.Var((*stringList)(&o.added.Deny), "deny", "permission rule denying matching tool calls, repeatable, added to the thread's")
	fset.Var((*stringList)(&o.added.Ask), "ask", "permission rule asking about matching tool calls, repeatable, added to the thread's")
	fset.Var((*stringList)(&o.added.Allow), "allow", "permission rule allowing matching tool calls, repeatable, added to the thread's")

	if err := fset.Parse(args); err != nil {
		return 2
	}
	if fset.NArg() != 2 && fset.NArg() != 3 {
		fset.Usage()
		return 2
	}
	// Visit walks only the flags that were passed, which is what separates
	// an override from an omission. The names carry the dashes the report
	// prints and runtimeFlags keys on.
	o.given = map[string]bool{}
	fset.Visit(func(f *flag.Flag) { o.given["--"+f.Name] = true })
	o.atGiven = o.at >= 0
	o.path, o.thread, o.route = fset.Arg(0), fset.Arg(1), fset.Arg(2)
	o.routeOmitted = fset.NArg() == 2

	return resumeDefinition(context.Background(), o, stdout, stderr)
}

// resumeDefinition answers a parked thread: it rebuilds the runtime the
// run was invoked with, approves the pending ask with the route the person
// chose, layers the thread's durable grants, and then continues the run
// through the same loop "agent run" reaches after Start (see
// driveToCompletion), so the two cannot drift.
//
// The runtime is the run's rather than this build's defaults, which is
// what makes a parked memory or model agent resumable at all: a flag left
// out inherits what the thread's run used and a flag passed overrides it,
// and the block printed before anything runs says which happened per flag.
//
// Everything it can refuse, it refuses before Approve writes anything. A
// bad definition, a home it cannot open, a thread that is not waiting, a
// stale --at, a definition edited into one the runners cannot honour: each
// of those is caught before the answer is recorded.
//
// ctx is the resume's parent, as it is runDefinition's: "agent resume" has
// none to give, and the daemon passes its own so that a stop reaches it.
//
// With o.after set there is no answer to record. Everything else is the
// same, since what a run needs to go on after a crash is what it needs to
// go on after a wait: the runtime it was started under.
func resumeDefinition(ctx context.Context, o resumeOptions, stdout, stderr io.Writer) int {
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

	checkpoints, err := engine.OpenSQLite(filepath.Join(home, checkpointsName))
	if err != nil {
		fmt.Fprintf(stderr, "opening the checkpoint store: %v\n", err)
		return 1
	}
	defer checkpoints.Close()

	options, err := openOptions(home)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer options.Close()

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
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
	if o.after != nil {
		// Approve compares the definition with the one the thread parked
		// under, and nothing else would here: the nodes come from the
		// file as it is now and the state from the file as it was.
		if latest.Status == engine.StatusRunning && latest.Fingerprint != "" && latest.Fingerprint != g.Fingerprint() {
			fmt.Fprintf(stderr, "thread %q was interrupted, and %s has changed since, so it cannot be continued: start the run again\n", o.thread, o.path)
			return 1
		}
		if latest.Error != "" {
			fmt.Fprintln(stderr, latest.Error)
		}
	} else if latest.Status != engine.StatusAwaitingApproval {
		fmt.Fprintf(stderr, "thread %q is %s, not waiting for a person\n", o.thread, latest.Status)
		return 1
	}

	at := latest.Seq
	if o.atGiven {
		at = o.at
	}

	// A route left out is judged against the node the thread is parked on
	// now, and only when the answer is for that checkpoint: a stale one is
	// left for Approve to refuse as stale, since the node it was about is
	// not the one read here.
	if o.routeOmitted && at == latest.Seq && !acknowledgeable(g, latest.Node) {
		fmt.Fprintf(stderr, "agent resume: node %q offers a choice, so the answer has to name a route\n", latest.Node)
		return 2
	}

	// The runtime this resume runs under: what the command line named,
	// falling back to what the thread's run recorded. It is settled and
	// reported before the grant is written, so a resume refused over its
	// flags leaves the thread exactly as it found it, and so the block
	// that explains the refusal is already on the terminal.
	stored, recorded, err := options.Load(ctx, o.thread)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if o.after != nil && o.after.invoked != nil && !recorded {
		if err := options.Save(ctx, o.thread, optionsOf(*o.after.invoked), flagRulesOf(*o.after.invoked)); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		stored, recorded = optionsOf(*o.after.invoked), true
	}
	resolved, inherited := resolveOptions(o.given, o.cli, stored, recorded)

	// The rule flags are inherited too, and what this resume passes is
	// added on top: the union is what the resumed half is judged by, with
	// deny beating ask beating allow across all of it, so an inherited
	// deny is never weakened by a resumed allow.
	threadRules, threadRow, err := options.LoadRules(ctx, o.thread)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	flagged := threadRules.union(o.added)
	reportOptions(stdout, o.thread, append(inherited, reportRules(threadRules, o.added)...))
	if threadRules.RunUnrecorded {
		warnUnrecordedRules(stderr, o.thread)
	}

	// The same pairing "agent run" enforces at parse time, checked here
	// instead because either half may have been inherited: a resume naming
	// only --memory-dir is complete when the thread recorded a group, and
	// the block above says which half came from where.
	if (resolved.MemoryDir == "") != (resolved.MemoryGroup == "") {
		fmt.Fprintln(stderr, "agent resume: --memory-dir and --memory-group configure memory together: give both or neither")
		return 2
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
			// The pattern is the surface with the grammar's metacharacters
			// escaped, so a surface holding a star is granted as that
			// value and not as a wildcard over every value.
			rule := permissions.Rule{Tool: ask.Tool, Pattern: mcp.ExactPattern(latest.ParkSurface)}.String()
			if err := appendGrant(home, o.thread, rule); err != nil {
				fmt.Fprintln(stderr, err)
				return 1
			}
			fmt.Fprintf(stdout, "granted %s on thread %s\n", rule, o.thread)
		}
	}

	// The run's own options, plus the one thing only a resume has: every
	// resume layers this thread's accumulated grants, whether or not this
	// call adds one, so a surface granted on an earlier resume keeps
	// running unattended on a later one.
	ro := runOptions{
		home:        home,
		grantThread: o.thread,
		modelURL:    resolved.ModelURL,
		rules:       resolved.Rules,
		models:      resolved.Models,
		memoryDir:   resolved.MemoryDir,
		memoryGroup: resolved.MemoryGroup,
		deny:        flagged.Deny,
		ask:         flagged.Ask,
		allow:       flagged.Allow,
	}
	rules, err := ruleSet(home, ro)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	aliases, aliasSource, err := readModels(home, ro.models)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	local, err := readProfile(aliasSource)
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

	// Memory opens here for the same reason "agent run" opens it late: the
	// embedded store takes an exclusive lock on its directory and a real
	// startup cost, so a thread whose run configured none pays neither.
	mem, err := openMemory(ctx, ro)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if mem != nil {
		defer mem.Close()
	}

	embed, err := recordEmbedder(ctx, ro.modelURL, aliases, mem)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	// What this resume sends is resolved afresh rather than inherited: the
	// models file may be the thread's, but what it says can have changed
	// while the thread waited. It is printed under the options block, and
	// a name that now resolves differently from the invocation before is
	// called out on stderr, so the switch is not something a person only
	// finds in the history afterwards.
	resolvedModels := resolveModels(g, aliases, ro.modelURL, embed)
	history, err := options.Resolutions(ctx, o.thread)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	reportResolved(stdout, resolvedModels)
	reportResolutionChanges(stderr, o.thread, history, resolvedModels)

	// The document root is the definition's own directory, derived the way
	// runDefinition derives it, because resume is handed the same
	// definition path the run was. So a thread parked on a document_extract
	// ask resumes against the root the run had rather than against nothing.
	docRoot, err := filepath.Abs(filepath.Dir(o.path))
	if err != nil {
		fmt.Fprintf(stderr, "resolving the definition's directory: %v\n", err)
		return 1
	}

	// The same table "agent run" builds, over the same backends, because
	// the resumed half of a run must dispatch what the parked half would
	// have: the endpoint the run used, the memory tools it registered, and
	// the alias table it resolved through.
	mounts, err := mountMCP(ctx, home, stderr)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer mounts.Close()

	registry, err := registryOver(rules, spans, &models.Runner{BaseURL: ro.modelURL, Aliases: aliases, Local: local, Stream: o.live.delta}, mem, embed, docRoot, filepath.Join(home, transcriptsDir), mounts.Tools())
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	// The same runner-aware pass "agent run" and "agent validate" run,
	// here because this is the one path that applies an approval to a
	// definition nobody has checked since the thread parked. Approve's own
	// guard compares fingerprints, and a fingerprint deliberately ignores
	// the channels: a reducer is real but it is not what an approval was
	// about. So a channel edited from replace to add while the person
	// decided passes that guard, and without this the parked tool's
	// absolute write compounds into the new reducer, which is the exact
	// corruption validate refuses at author time. Before Approve, so a
	// definition the runners cannot honour is refused rather than half
	// applied.
	if failed := checkContracts(g, registry, aliases, aliasSource, o.path, stderr); failed {
		return 1
	}

	e := &engine.Executor{Graph: g, Runner: registry, Checkpointer: checkpoints, Enter: o.live.enter}

	if o.after == nil {
		if _, err := e.Approve(ctx, o.thread, at, o.route, writes); err != nil {
			fmt.Fprintf(stderr, "answering thread %s: %v\n", o.thread, err)
			return 1
		}
	}

	// Recorded once the answer is accepted, so a refused resume adds no
	// entry for models that never ran. A failure to record is reported and
	// the resume goes on, the trade startThread makes for the run's record.
	res := modelResolution{By: resolvedByResume, At: time.Now().UTC(), Models: resolvedModels}
	if recorded, err := options.RecordResolution(ctx, o.thread, res); err != nil {
		fmt.Fprintf(stderr, "%v\nthread %s will not record which models this resume sent\n", err, o.thread)
	} else if !recorded {
		fmt.Fprintf(stderr, "thread %s recorded no runtime options, so which models this resume sent is not recorded beside it\n", o.thread)
	}

	// What this resume added is recorded once the answer is accepted, for
	// the reason the resolution is: a refused resume changed nothing, so
	// it should leave nothing for a later one to inherit.
	if !o.added.empty() {
		if !threadRow {
			fmt.Fprintf(stderr, "thread %s recorded no runtime options, so the rules this resume added apply to this resume only\n", o.thread)
		} else if _, err := options.AddRules(ctx, o.thread, o.added); err != nil {
			fmt.Fprintf(stderr, "%v\na later resume of thread %s will not inherit the rules this one added\n", err, o.thread)
		}
	}

	fmt.Fprintf(stdout, "resuming %q as thread %s\n", g.Name, o.thread)
	fmt.Fprintf(stdout, "state in %s\n", home)

	return driveToCompletion(ctx, e, mem, o.thread, o.home, o.path, stdout, stderr)
}

// acknowledgeable reports whether the node a thread parked on is a human
// node that declares no routes, the one park answered without naming a
// route. Such a node is a graph's designed end, where a person takes over,
// and acknowledging it is the whole of the answer.
func acknowledgeable(g *engine.Graph, node string) bool {
	n, ok := g.Node(node)
	return ok && n.Kind == engine.KindHuman && len(n.Routes) == 0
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
//
// The rule is parsed before anything is read or written, because the file
// is loaded back through ParseRuleSet on every later resume of the thread:
// one rule it rejects would fail each of those at rule loading, with no
// way back short of editing the file by hand. A rule that would not load
// is refused here, whatever path built it.
func appendGrant(home, thread, rule string) error {
	if _, err := permissions.ParseRule(rule); err != nil {
		return fmt.Errorf("thread %q grants: refusing to write %s, which the grants file could not load back: %w", thread, rule, err)
	}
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
