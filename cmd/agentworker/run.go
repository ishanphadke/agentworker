package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/goccy/go-yaml"

	"github.com/ishanphadke/agentworker/internal/agents"
	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/functions"
	"github.com/ishanphadke/agentworker/internal/memory"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// exitParked is what "agent run" exits with when the run stopped to wait
// for a person. A parked run is neither a success nor a failure: the graph
// did what it was asked and is waiting, and a script that treats it as
// either gets the wrong answer. 0 and 1 are already spoken for and 2 is
// this CLI's usage error, so the third outcome needs a third code.
const exitParked = 3

// homeName is the directory under the user's home that holds the
// databases, matching the one README.md says "agentworker init" creates.
const homeName = ".agentworker"

// rulesName is the permission rules file read out of the home directory
// when --permissions names none.
const rulesName = "permissions.yaml"

// modelsName is the model configuration file read out of the home
// directory when --models names none.
const modelsName = "models.yaml"

// spansName is the span database under the home directory. It is named
// here for "schedule run", which opens the store its housekeeping expires
// spans from; the commands that record spans still spell the file out
// where they open it.
const spansName = "spans.db"

// transcriptsDir is the directory under the home that holds one
// transcript per thread, <thread>.jsonl, appended by the agent loop as it
// goes (see agents.Runner.Transcripts).
const transcriptsDir = "transcripts"

// runOptions is everything "agent run" takes from the command line.
type runOptions struct {
	path     string
	home     string
	thread   string
	modelURL string
	rules    string
	models   string

	memoryDir   string
	memoryGroup string

	// grantThread names the thread whose durable grants ruleSet layers in,
	// set only on "agent resume", where a thread has grants to layer. A
	// fresh run has none, so "agent run" leaves it empty.
	grantThread string

	// live is where this run publishes itself while it runs, for a
	// client watching over the API. The zero value is nobody watching,
	// which is what the command line builds: see broker.go.
	live live

	set   stringList
	deny  stringList
	ask   stringList
	allow stringList
}

// stringList collects a repeatable flag in the order it was given.
type stringList []string

func (l *stringList) String() string { return strings.Join(*l, ", ") }

func (l *stringList) Set(v string) error {
	*l = append(*l, v)
	return nil
}

func runAgentRun(args []string, stdout, stderr io.Writer) int {
	var o runOptions

	fset := flag.NewFlagSet("agent run", flag.ContinueOnError)
	fset.SetOutput(stderr)
	fset.Usage = func() {
		fmt.Fprintln(stderr, "usage: agentworker agent run [flags] <path-to-yaml>")
		fset.PrintDefaults()
	}
	fset.StringVar(&o.home, "home", "", "directory holding the checkpoint and span databases (default ~/"+homeName+")")
	fset.StringVar(&o.thread, "thread", "", "id for this run (default: one derived from the graph's name)")
	fset.StringVar(&o.modelURL, "model-url", "", "base URL of an OpenAI-compatible model server (default "+models.DefaultBaseURL+")")
	fset.StringVar(&o.rules, "permissions", "", "permission rules file (default <home>/"+rulesName+", when it exists)")
	fset.StringVar(&o.models, "models", "", "model configuration file mapping aliases to installed models (default <home>/"+modelsName+", when it exists)")
	// Memory configuration is machine-local, never in the portable YAML:
	// which machine holds the store and which group a run belongs to is
	// deployment rather than workflow, so both arrive as flags the way
	// --model-url does. Both set means memory is active. With neither,
	// the memory tools are simply not registered, and a graph naming one
	// fails with the registry's ordinary unregistered-tool error.
	// Registering them over a stub empty store instead, so a shared graph
	// could be exercised without configuring one, was considered and
	// deferred until the ingest era needs it.
	fset.StringVar(&o.memoryDir, "memory-dir", "", "directory of the cross-run memory store, activating the memory tools (needs --memory-group)")
	fset.StringVar(&o.memoryGroup, "memory-group", "", "memory group this run reads and writes as (needs --memory-dir)")
	fset.Var(&o.set, "set", "starting channel value as name=value, repeatable")
	fset.Var(&o.deny, "deny", "permission rule denying matching tool calls, repeatable")
	fset.Var(&o.ask, "ask", "permission rule asking about matching tool calls, repeatable")
	fset.Var(&o.allow, "allow", "permission rule allowing matching tool calls, repeatable")

	if err := fset.Parse(args); err != nil {
		return 2
	}
	if fset.NArg() != 1 {
		fset.Usage()
		return 2
	}
	if (o.memoryDir == "") != (o.memoryGroup == "") {
		fmt.Fprintln(stderr, "agent run: --memory-dir and --memory-group configure memory together: give both or neither")
		return 2
	}
	o.path = fset.Arg(0)

	return runDefinition(context.Background(), o, stdout, stderr)
}

// runDefinition is the composition root: it loads the definition, builds
// the registry over the real backends, opens the stores, starts a thread
// with the values the command line supplied, and reports where the run got
// to.
//
// Everything it can refuse, it refuses before the first node runs. A bad
// --set, a permission file that does not parse, a thread id already in use:
// each of those costs nothing to catch here and costs a half-finished run
// to catch later.
//
// ctx is the run's parent: "agent run" has none to give and passes the
// background, and the scheduler passes its own so that stopping it stops
// the run in flight. The interrupt handler below sits under it.
func runDefinition(ctx context.Context, o runOptions, stdout, stderr io.Writer) int {
	g, ok := loadDefinition(o.path, stderr)
	if !ok {
		return 1
	}

	initial, err := initialWrites(g, o.set)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	home, err := openHome(o.home)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	rules, err := ruleSet(home, o)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	aliases, aliasSource, err := readModels(home, o.models)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	local, err := readProfile(aliasSource)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	stores, ok := openRunStores(home, stderr)
	if !ok {
		return 1
	}
	defer stores.Close()
	checkpoints, spans := stores.checkpoints, stores.spans

	// An interrupt cancels the run rather than killing it: the executor
	// turns a dead context into a cancelled checkpoint, so the work up to
	// that point stays on disk to be rewound or forked from. It exists
	// before the memory store opens so a Ctrl+C during a wait on the
	// store's directory lock aborts the open too.
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
	defer stop()

	expireStaleApprovals(ctx, checkpoints, g, stderr)

	mem, err := openMemory(ctx, o)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if mem != nil {
		defer mem.Close()
	}

	embed, err := recordEmbedder(ctx, o.modelURL, aliases, mem)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	// The directory holding the definition is what document_extract may
	// read, for the reason registryOver gives. It is the same directory
	// loadDefinition resolves subgraph sources against, so a definition's
	// files are one set of files rather than two.
	docRoot, err := filepath.Abs(filepath.Dir(o.path))
	if err != nil {
		fmt.Fprintf(stderr, "resolving the directory document_extract may read: %v\n", err)
		return 1
	}

	// The servers this machine's mcp.yaml names start here, before the
	// table is built, so every tool they offer is in the registry the
	// contract pass checks. They end with the run.
	mounts, err := mountMCP(ctx, home, stderr)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer mounts.Close()

	registry, err := registryOver(rules, spans, &models.Runner{BaseURL: o.modelURL, Aliases: aliases, Local: local, Stream: o.live.delta}, mem, embed, docRoot, filepath.Join(home, transcriptsDir), mounts.Tools())
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	// The same runner-aware pass agent validate runs, against the registry
	// this run will actually dispatch through. Until this was here the
	// guard was opt-in, and the one command that runs a graph skipped it,
	// so a miscalled builtin that validate refused still died mid-run.
	if failed := checkContracts(g, registry, aliases, aliasSource, o.path, stderr); failed {
		return 1
	}

	threadID := o.thread
	if threadID == "" {
		if threadID, err = newThreadID(g.Name); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
	}

	e := &engine.Executor{Graph: g, Runner: registry, Checkpointer: checkpoints, Enter: o.live.enter}

	resolved := resolveModels(g, aliases, o.modelURL, embed)
	if !startThread(ctx, e, stores, threadID, initial, o, resolved, home, ": pass a different --thread", o.path, stderr) {
		return 1
	}

	fmt.Fprintf(stdout, "running %q as thread %s\n", g.Name, threadID)
	fmt.Fprintf(stdout, "state in %s\n", home)

	return driveToCompletion(ctx, e, mem, threadID, o.home, o.path, stdout, stderr)
}

// runStores are the three stores under the home that every run opens:
// the checkpoints it is written into, the record of what it was invoked
// with, and the spans its calls leave. They are opened together because
// a run that cannot open one of them cannot start, and closed together
// for the same reason. The options store is opened before the run rather
// than at the moment of its one write, so a store this machine cannot
// open refuses the run here instead of leaving a started thread nothing
// can inherit from.
type runStores struct {
	checkpoints *engine.SQLiteCheckpointer
	options     *optionStore
	spans       *observability.SQLiteRecorder
}

// openRunStores opens all three, reporting what failed and closing what
// it had already opened. false means the caller should exit.
func openRunStores(home string, stderr io.Writer) (*runStores, bool) {
	checkpoints, err := engine.OpenSQLite(filepath.Join(home, checkpointsName))
	if err != nil {
		fmt.Fprintf(stderr, "opening the checkpoint store: %v\n", err)
		return nil, false
	}
	options, err := openOptions(home)
	if err != nil {
		checkpoints.Close()
		fmt.Fprintln(stderr, err)
		return nil, false
	}
	spans, err := observability.OpenSQLiteRecorder(filepath.Join(home, spansName))
	if err != nil {
		options.Close()
		checkpoints.Close()
		fmt.Fprintf(stderr, "opening the span store: %v\n", err)
		return nil, false
	}
	return &runStores{checkpoints: checkpoints, options: options, spans: spans}, true
}

func (s *runStores) Close() {
	s.spans.Close()
	s.options.Close()
	s.checkpoints.Close()
}

// startThread starts the run and records what it was invoked with beside
// the thread, which every command that begins a run does in that order.
//
// The record is what lets a later "agent resume" build this runtime
// rather than a default one. It is written after Start, so a run refused
// for a thread id already in use cannot overwrite that thread's record
// on the way to failing. A failure writing it is reported and the run
// goes on, the same trade expireStaleApprovals makes: the run is sound
// and the graph is already moving, so bookkeeping that could not be
// written is worth saying out loud and not worth refusing the work over.
// What it costs is inheritance, which is why the report says so rather
// than only naming the error.
//
// resolved is the models the run sends, recorded beside the options as the
// run's entry in the thread's resolution history (see modelResolution). A
// failure there is reported the same way and costs only the record.
//
// hint is what to add when the thread id is already in use, which only a
// caller whose id came from a flag has advice about, and what names the
// run in the report of any other failure to start.
func startThread(ctx context.Context, e *engine.Executor, stores *runStores, threadID string, initial engine.Writes, o runOptions, resolved []resolvedModel, home, hint, what string, stderr io.Writer) bool {
	if _, err := e.Start(ctx, threadID, initial); err != nil {
		if errors.Is(err, engine.ErrThreadExists) {
			fmt.Fprintf(stderr, "thread %q already ran in %s, and starting it again would bury it%s\n", threadID, home, hint)
			return false
		}
		fmt.Fprintf(stderr, "%s: could not start the run: %v\n", what, err)
		return false
	}
	if err := stores.options.Save(ctx, threadID, optionsOf(o), flagRulesOf(o)); err != nil {
		fmt.Fprintf(stderr, "%v\nresuming thread %s will fall back to this build's defaults rather than inheriting these flags\n", err, threadID)
		return true
	}
	res := modelResolution{By: resolvedByRun, At: time.Now().UTC(), Models: resolved}
	if _, err := stores.options.RecordResolution(ctx, threadID, res); err != nil {
		fmt.Fprintf(stderr, "%v\nthread %s will not record which models its run sent\n", err, threadID)
	}
	return true
}

// driveToCompletion runs a thread the executor has already been seeded
// for, all the way to a terminal state or a park, and turns that outcome
// into an exit code and a report. It is the run loop "agent run" reaches
// after Start and "agent resume" reaches after Approve, shared so the two
// cannot drift in how they report a success, a failure, or a re-park.
//
// The run has ended every way it can and the memory store is still open,
// so each exit settles the thread's run branches before returning: merged
// into the group on success, discarded on failure, and left alone while
// parked, since a parked run is still alive and a later resume continues
// it. Completion reports after the run's own report, so a completion
// problem appends to the story and never replaces it. See mergeRunMemory
// and discardRunMemory for the ordering, conflict, and crash-replay
// decisions. A nil mem settles nothing, which is what an unconfigured run
// wants.
//
// Each exit from a finished run also applies the graph's retention policy
// to the thread's checkpoints (see retainThread), after the run's own
// report for the same reason and before memory settles, so the two
// commands retain alike as well.
//
// home and definition are the --home and the path the command was given,
// which a park's report names in the "agent resume" line that answers it.
func driveToCompletion(ctx context.Context, e *engine.Executor, mem *memory.Store, threadID, home, definition string, stdout, stderr io.Writer) int {
	return drive(ctx, e, mem, threadID, home, definition, parkAnswerable, stdout, stderr)
}

// driveUnattended is driveToCompletion for a run nobody can answer: a
// park is the run failing rather than the run waiting.
//
// Only the dreaming pass takes it, and the reason is the pass's, not a
// preference. It runs at three in the morning over a graph that exists
// only in Go, so an ask it raises has no person awake to answer it and
// no definition for "agent resume" to name. Left parked it would wait
// for a resume that cannot be typed, be reported to the scheduler as
// the job done, and hold the run branch it forked until something swept
// it. Everything the rules can be asked about before the model is paid
// for is refused there instead (see runDreaming); what is left is a
// surface no check could predict, and the honest answer to it is that
// the pass failed.
func driveUnattended(ctx context.Context, e *engine.Executor, mem *memory.Store, threadID string, stdout, stderr io.Writer) int {
	return drive(ctx, e, mem, threadID, "", "", parkUnanswerable, stdout, stderr)
}

// parkPolicy is what a run's caller does when the run stops to ask.
type parkPolicy int

const (
	// parkAnswerable is every command a person runs: the thread waits,
	// the report says how to answer it, and exitParked says so.
	parkAnswerable parkPolicy = iota

	// parkUnanswerable is a run started by nothing a person is watching:
	// there is nobody to wait for, so the park is the failure it is.
	parkUnanswerable
)

func drive(ctx context.Context, e *engine.Executor, mem *memory.Store, threadID, home, definition string, park parkPolicy, stdout, stderr io.Writer) int {
	g := e.Graph

	final, err := e.Run(ctx, threadID)
	if err != nil {
		// Run hands back the failed checkpoint alongside the cause, so
		// where it stopped is reportable even though the run is over.
		if final != nil && final.Node != "" {
			fmt.Fprintf(stderr, "thread %s failed at node %q\n", threadID, final.Node)
		} else {
			fmt.Fprintf(stderr, "thread %s failed\n", threadID)
		}
		fmt.Fprintln(stderr, err)
		retainThread(ctx, e, threadID, final, stderr)
		discardRunMemory(ctx, mem, threadID, stderr)
		return 1
	}

	switch final.Status {
	case engine.StatusSucceeded:
		fmt.Fprintf(stdout, "thread %s succeeded at checkpoint %d\n", threadID, final.Seq)
		writeState(stdout, g, final.State)
		retainThread(ctx, e, threadID, final, stderr)
		return mergeRunMemory(ctx, mem, threadID, stderr)

	case engine.StatusAwaitingApproval:
		if park == parkUnanswerable {
			// The thread stays parked, which is what it is, and the
			// next start's approval sweep abandons it. What must not
			// wait is the branch: nothing will ever resume this run, so
			// its writes are discarded now rather than left for a sweep
			// to find years later.
			reportUnanswerable(stderr, g, final)
			discardRunMemory(ctx, mem, threadID, stderr)
			return 1
		}
		reportParked(stdout, g, e.Runner, final, home, definition)
		return exitParked

	default:
		fmt.Fprintf(stderr, "thread %s ended %s at checkpoint %d\n", threadID, final.Status, final.Seq)
		writeState(stderr, g, final.State)
		retainThread(ctx, e, threadID, final, stderr)
		discardRunMemory(ctx, mem, threadID, stderr)
		return 1
	}
}

// retainThread applies the graph's retention policy to the thread a run
// just finished on, from every exit driveToCompletion takes out of a
// finished run, so "agent run" and "agent resume" retain alike. Until it
// was called the policy every graph declares was applied by nothing, and
// every intermediate checkpoint of every run stayed on disk.
//
// final is the checkpoint the run ended on, and its status is what Retain
// is told. Retain refuses to prune when the thread's head disagrees with
// the status it is given, since that means the thread has moved past the
// run the caller saw end, and final is that head as the run itself read
// it back rather than a status summarised from an exit code. A run that
// ended before it wrote one, which is a store failing on the way to
// recording a failure, has nothing to retain.
//
// Problems are reported and swallowed, the way discardRunMemory's are:
// the run's outcome is already decided and on the terminal, pruning is
// housekeeping, and a prune that could not happen leaves every checkpoint
// where it was, which is the side to fail on. WithoutCancel for the reason
// mergeRunMemory gives, and more so, since a Ctrl+C is how a run becomes
// cancelled and must not also abort what its graph's policy says to do
// with the record of it. Quiet otherwise: what the policy keeps is what
// the author declared.
func retainThread(ctx context.Context, e *engine.Executor, threadID string, final *engine.Checkpoint, stderr io.Writer) {
	if final == nil {
		return
	}
	if _, err := engine.Retain(context.WithoutCancel(ctx), e.Checkpointer, e.Graph, threadID, final.Status); err != nil {
		fmt.Fprintf(stderr, "also: applying thread %s's retention policy failed, so every checkpoint is kept: %v\n", threadID, err)
	}
}

// expireStaleApprovals runs the engine's approval sweep before the run
// starts, so a thread parked longer than its expiry is abandoned instead
// of waiting forever. Nothing else runs the sweep: there is no daemon
// yet, so a CLI-only installation's own startup is the only moment a
// parked run from an earlier invocation is looked at again. This is the
// interim agentworker-bo2 settled on until the engine's housekeeping has
// a scheduler (agentworker-xrs, agentworker-4c9).
//
// The sweep judges only this graph's threads. A checkpoint records which
// graph wrote it, and ExpireApprovals leaves another graph's thread alone
// rather than read its limit off this graph's nodes or guess the default,
// so a thread parked under a definition that is never run again waits
// until something that holds every graph runs the sweep.
//
// A failing sweep is reported and the run goes ahead: a broken store
// surfaces again at Start if it is real, and housekeeping is not a
// reason to refuse the work the user asked for. Quiet unless it changed
// something.
func expireStaleApprovals(ctx context.Context, cp engine.Checkpointer, g *engine.Graph, stderr io.Writer) {
	expired, err := engine.ExpireApprovals(ctx, cp, g, time.Now())
	if err != nil {
		fmt.Fprintf(stderr, "sweeping parked threads for expired approvals: %v\n", err)
		return
	}
	if len(expired) == 0 {
		return
	}
	fmt.Fprintf(stderr, "abandoned parked threads past their approval expiry: %s\n", strings.Join(expired, ", "))
}

// newRegistry builds the dispatch table over the real backends, with a
// model runner pointed at modelURL, no alias table, nothing embedding at
// write time, and document_extract unrooted. "agent run" has read the
// machine's aliases and the store's embedding index by the time it builds
// its table, and knows which definition it is about to run, so it
// configures all three itself and hands them to registryOver, which this
// is a shorthand for.
func newRegistry(rules permissions.RuleSet, rec observability.Recorder, modelURL string, mem *memory.Store) (*engine.Registry, error) {
	return registryOver(rules, rec, models.NewRunner(modelURL), mem, nil, "", "", nil)
}

// registryOver builds the dispatch table over the real backends, around
// the model runner it is given. The agent backend is built over both of
// the others' pieces, since its loop calls the same model runner and
// dispatches through the same tool chokepoint a tool node does. mem is nil
// when memory is unconfigured, and nil registers no memory tools. embed is
// nil when nothing embeds at write time, which is what recordEmbedder
// returns for a store with no vector tier. docRoot is the one directory
// document_extract may read, and empty means it reads nothing. transcripts
// is the directory the agent loop appends each thread's transcript into,
// and empty keeps none. mounted is the tools this machine's MCP servers
// offer (see mountMCP), and nil mounts none.
func registryOver(rules permissions.RuleSet, rec observability.Recorder, model *models.Runner, mem *memory.Store, embed memory.Embedder, docRoot, transcripts string, mounted []tools.Tool) (*engine.Registry, error) {
	return dispatchTable(rules, rec, model, mem, embed, docRoot, transcripts, mem != nil, mounted)
}

// dispatchTable is registryOver with the one thing a run's configuration
// decides about the table spelled out: whether the memory tools are in
// it. A run puts them in when it has a store to dispatch them to and
// leaves them out otherwise, so a graph naming one fails as an
// unregistered tool rather than against a store nobody configured.
// validationRegistry puts them in over no store at all. It dispatches
// nothing, and the table it checks a definition against has to be the
// table a run with memory configured would dispatch it against, or a
// memory tool called wrongly passes validate with a warning that the tool
// is unimplemented and is refused by that run (agentworker-c6y).
func dispatchTable(rules permissions.RuleSet, rec observability.Recorder, model *models.Runner, mem *memory.Store, embed memory.Embedder, docRoot, transcripts string, memoryTools bool, mounted []tools.Tool) (*engine.Registry, error) {
	if mem != nil {
		// The app-wide system prompt reaches the model in the system
		// role through the runner, never through a channel: a channel's
		// contents reach a model node as data and a system prompt is
		// instructions, so routing one through the data path would
		// either demote it to data or void the labelling for everything
		// else. internal/memory/prompt.go owns the other half of that
		// boundary. Memory unconfigured means no source, so the runner
		// builds exactly the request it built before memory existed.
		model.SystemPrompt = mem
		model.Recorder = rec
	}

	// How long a model may take is the machine's to say, like the
	// endpoint, so it comes from the environment and never from a
	// definition or a thread's saved options. Set here because every
	// command that runs a graph builds its table through this function.
	timeouts, err := models.TimeoutsFromEnv()
	if err != nil {
		return nil, err
	}
	model.Timeouts = timeouts

	toolRunner, err := toolRunnerOver(rules, rec, mem, embed, docRoot, memoryTools, mounted)
	if err != nil {
		return nil, err
	}

	agentRunner, err := agents.NewRunner(model, toolRunner)
	if err != nil {
		return nil, err
	}
	agentRunner.Transcripts = transcripts

	return engine.NewRegistry().
		Register(engine.KindFunction, functions.NewRunner(functions.Builtins())).
		Register(engine.KindTool, toolRunner).
		Register(engine.KindModel, model).
		Register(engine.KindAgent, agentRunner), nil
}

// toolRunnerOver builds the one chokepoint every tool call goes through:
// the table of tools this machine offers, the rules each call is judged
// against, and the recorder that spans the verdict.
//
// It is separate from dispatchTable because a graph is not the only
// thing that dispatches a tool. "agentworker chat" has no graph at all
// and still has to reach tools on exactly these terms, and a second
// list of what a stock build offers would be a list that drifts.
func toolRunnerOver(rules permissions.RuleSet, rec observability.Recorder, mem *memory.Store, embed memory.Embedder, docRoot string, memoryTools bool, mounted []tools.Tool) (*tools.ToolRunner, error) {
	toolReg := tools.NewRegistry()
	// The two illustrative tools internal/tools ships, plus the document
	// extractor builtin:ingest calls, which has to be here or that
	// subgraph cannot run on a stock build (agentworker-pm1). A real
	// installation mounts more, which is what agentworker-2v5's daemon
	// and the MCP work are for; neither changes the shape of this wiring.
	//
	// The extractor reads files, so it is confined to one directory, and
	// the caller says which. runDefinition passes the directory holding
	// the definition being run, so the grant belongs to the artifact
	// rather than to wherever the shell happened to be: the same
	// definition reads the same files however it is invoked, and an
	// operator asking what it may read answers that by looking at where
	// it lives.
	for _, t := range []tools.Tool{tools.Uppercase, tools.Add, tools.DocumentExtractTool(docRoot)} {
		if err := toolReg.Register(t); err != nil {
			return nil, fmt.Errorf("registering tools: %w", err)
		}
	}
	if memoryTools {
		// The memory tools join the same registry as the builtins, so
		// they are permission-gated and spanned like every other tool.
		for _, t := range []tools.Tool{
			memory.LoadMemoryTool(mem),
			memory.ReadMemoryTool(keywordSearcher{store: mem}),
			memory.UpdateMemoryTool(mem, embed),
		} {
			if err := toolReg.Register(t); err != nil {
				return nil, fmt.Errorf("registering memory tools: %w", err)
			}
		}
	}
	// Tools mounted over MCP join the same registry on the same terms:
	// one chokepoint, the same rules, a span per call. A mounted tool may
	// not take a name already in the table, since Register would replace
	// the builtin and a graph naming it would reach a different
	// implementation on this machine than on every other.
	for _, t := range mounted {
		if _, taken := toolReg.Get(t.Name); taken {
			return nil, fmt.Errorf("mounting MCP tools: %q is already a builtin, and a mounted tool cannot replace one", t.Name)
		}
		if err := toolReg.Register(t); err != nil {
			return nil, fmt.Errorf("mounting MCP tools: %w", err)
		}
	}

	return tools.NewToolRunner(toolReg, rules, rec)
}

// openMemory opens the store the memory flags point at and ensures the
// run's group exists, or returns nil with memory unconfigured. The open
// is strictly lazy: embedded Dolt takes an exclusive lock on the
// directory and a real startup cost, so a run that never asked for
// memory must not pay either. The runs a daemon has going at once share
// one open store (see memory.OpenShared). CreateGroup is idempotent, which makes the
// group flag self-serve: naming a group is what creates it.
func openMemory(ctx context.Context, o runOptions) (*memory.Store, error) {
	return openMemoryStore(ctx, o, true)
}

// openMemoryStore is openMemory with the group creation made a choice.
//
// Creating is what a run wants. The user named the group they mean to
// write into, CreateGroup is idempotent, and a first run into a new
// group is the ordinary way one begins. It is not what a pass over what
// a group already holds wants: there, self-serve creation turns a
// misspelled group into an empty one that is consolidated successfully
// every night and never says so. See runDreaming, which passes false.
func openMemoryStore(ctx context.Context, o runOptions, create bool) (*memory.Store, error) {
	if o.memoryDir == "" {
		return nil, nil
	}
	s, err := memory.OpenShared(ctx, o.memoryDir)
	if err != nil {
		return nil, fmt.Errorf("opening the memory store: %w", err)
	}
	if !create {
		return s, nil
	}
	if err := s.CreateGroup(ctx, o.memoryGroup); err != nil {
		s.Close()
		return nil, fmt.Errorf("creating memory group %q: %w", o.memoryGroup, err)
	}
	return s, nil
}

// recordEmbedder returns the embedder update_memory embeds records with,
// or nil when nothing should embed. Which model to send is read from the
// store's own recorded embedding index rather than taken from a flag,
// because that identity is what every stored vector has to be comparable
// to, so the store is the authority on which model may write into it. A
// store with no index configured composes keyword-only, exactly as
// before, and nothing in the CLI establishes an index yet, so that is
// every store today.
//
// The index's model name is resolved through the machine's alias table,
// the same table the model runner resolves node models through. The
// memory README names the embedding model as an "embed" alias, and
// internal/models leaves that mapping to its caller because the
// embeddings client holds no table. Resolving here is what keeps this
// from being the one caller that ignores the user's aliases. A name the
// table does not hold passes through unchanged, so a store whose index
// records a concrete model is wired exactly as it was before.
func recordEmbedder(ctx context.Context, modelURL string, aliases models.Aliases, mem *memory.Store) (memory.Embedder, error) {
	if mem == nil {
		return nil, nil
	}
	idx, ok, err := mem.GetEmbeddingIndex(ctx)
	if err != nil {
		return nil, fmt.Errorf("reading the memory embedding index: %w", err)
	}
	if !ok {
		return nil, nil
	}
	model, _ := aliases.Resolve(idx.Model)
	return modelEmbedder{client: models.NewEmbedder(modelURL), index: idx, model: model}, nil
}

// modelEmbedder adapts the model layer's embeddings client to the
// Embedder interface update_memory declares on its consuming side, the
// adapter that interface's doc anticipates: the client is told which
// model to send and answers with a batch result, and one embedded text
// yields exactly one vector.
//
// index is the identity the vector has to be comparable to, and model is
// the concrete model that identity resolves to on this machine, which is
// what actually goes on the wire.
type modelEmbedder struct {
	client *models.Embedder
	index  memory.EmbeddingIndex
	model  string
}

// Embed returns the vector for text, or refuses when the server says it
// embedded with a model other than the one the index is built on.
//
// The check exists because the request's model field is a request. Local
// servers that hold one model resident answer with that model whatever
// was asked for, so without this a second embedding model at the same
// dimension silently fills one index with vectors that are not comparable
// to each other. PutRecordEmbedding guards the dimension, which catches
// nothing here: the failure this prevents is two models that agree on
// dimension and disagree on everything else, and it leaves recall
// returning confident nonsense rather than the silence the design is
// built to avoid.
func (m modelEmbedder) Embed(ctx context.Context, text string) ([]float32, error) {
	res, err := m.client.Embed(ctx, m.model, text)
	if err != nil {
		return nil, err
	}
	if !sameModel(m.model, res.Model) {
		return nil, fmt.Errorf("the embedding index %s/%d resolves to model %q, but the server embedded with %q: "+
			"point --model-url at a server running %[3]q, or re-index the store onto the model it does run",
			m.index.Model, m.index.Dimension, m.model, res.Model)
	}
	return res.Vectors[0], nil
}

// sameModel reports whether the model a server says it embedded with is
// the model that was asked for. The comparison is deliberately narrower
// than string equality in exactly two places, because a check that fails
// on an ordinary server is worse than no check at all.
//
// Case is ignored: no two distinct models differ only by case, so folding
// it can never hide a real mismatch.
//
// A bare name matches that name tagged "latest", in either direction,
// because "latest" is the tag a bare name already means on the
// Ollama-style registries these servers borrow their naming from. Any
// other tag names a specific version, so a disagreement there is a real
// disagreement and fails.
//
// Nothing broader is tolerated. A server that answers a short name with a
// file path or a repository id cannot be told apart from one that loaded
// something else entirely, and guessing in the user's favour there is
// exactly what puts incomparable vectors in one index.
func sameModel(want, got string) bool {
	return normalizeModel(want) == normalizeModel(got)
}

// normalizeModel puts a model name in the form sameModel compares: case
// folded, and with a trailing ":latest" dropped so a bare name and an
// explicitly default-tagged one agree. Other tags are kept.
func normalizeModel(name string) string {
	return strings.TrimSuffix(strings.ToLower(strings.TrimSpace(name)), ":latest")
}

// keywordSearcher adapts the store's keyword search to the Searcher
// interface read_memory declares on its consuming side. Keyword-only for
// v1: vector and hybrid search need a query vector, and recall over a
// store whose records now embed at write time is agentworker-wn6's, not
// this wiring's. A hybrid call with no query vector only degrades to
// this same keyword leg.
type keywordSearcher struct {
	store *memory.Store
}

func (k keywordSearcher) Search(ctx context.Context, group, query string, limit int) ([]memory.Record, error) {
	hits, err := k.store.SearchKeyword(ctx, group, query, limit)
	if err != nil {
		return nil, err
	}
	recs := make([]memory.Record, len(hits))
	for i, h := range hits {
		recs[i] = h.Record
	}
	return recs, nil
}

// homeDir returns the directory the databases and the machine's
// configuration live in: dir when given, else ~/.agentworker. It creates
// nothing, so a command that only reads configuration, as "agent validate"
// does, leaves a machine it found unconfigured that way.
//
// The default is ~/.agentworker, which README.md already names as the
// installation directory. Two alternatives were on the table and both are
// worse. Beside the definition scatters a database into whatever directory
// a user keeps their YAML in, which is usually a repository, and the first
// thing they would notice is a .db file in git status. Keyed to the
// definition's path makes one agent's history depend on where the file
// happens to sit, so moving the file loses every thread it ever ran.
func homeDir(dir string) (string, error) {
	if dir != "" {
		return dir, nil
	}
	h, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("finding your home directory to put %s in: %w", homeName, err)
	}
	return filepath.Join(h, homeName), nil
}

// openHome returns homeDir, creating it if it is not there and refusing
// one other users of the machine can write to.
//
// 0o700 because checkpoints hold whatever passed through the run's
// channels, which is the user's data and nobody else's business.
//
// The mode is checked and not only set, because MkdirAll leaves a
// directory that is already there exactly as it found it, so a home that
// is 0777 stays 0777 and nothing says so. Writable by others is the one
// that has to be refused: every file under the home is trusted for being
// there, and in a directory they can write to, others choose what is
// there. They can replace api-token with a token they know, a thread's
// grants file with rules the next resume layers in, or schedule.yaml
// with a job of their own, whatever mode this process wrote those files
// with. Readable by others is left alone, since the files that hold
// anything private carry their own modes and a 0755 home is a thing
// people have.
func openHome(dir string) (string, error) {
	dir, err := homeDir(dir)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("creating %s: %w", dir, err)
	}
	info, err := os.Stat(dir)
	if err != nil {
		return "", fmt.Errorf("reading %s: %w", dir, err)
	}
	if mode := info.Mode().Perm(); mode&0o022 != 0 {
		return "", fmt.Errorf("%s is mode %04o, writable by other users of this machine, and what they can write into it is what this process reads back as yours: the API token, a thread's grants, the schedule. Run \"chmod 700 %s\"", dir, mode, dir)
	}
	return dir, nil
}

// rulesFile mirrors the deny/ask/allow grouping agents/README.md documents,
// which is the grouping permissions.ParseRuleSet takes.
type rulesFile struct {
	Deny  []string `yaml:"deny"`
	Ask   []string `yaml:"ask"`
	Allow []string `yaml:"allow"`
}

// ruleSet builds the rules in force for this run from a file plus the
// --deny, --ask and --allow flags.
//
// Both, rather than one or the other. A file is where a rule that should
// outlive one invocation belongs, and typing the same --allow on every run
// is how a user ends up wrapping the command in a script nobody audits.
// Flags are for the run in front of you, which is most of what a one-shot
// command does. Within a group the file's rules come first, so a file rule
// is the one reported as the cause on a tie; which group a rule is in is
// what decides the verdict, and deny beats ask beats allow whatever order
// they arrived in.
//
// No rules at all is the deliberate default and it fails closed: a call
// matching nothing is an ask, and an ask parks the run. A first run of an
// unfamiliar graph stops and says what it wanted to do rather than doing
// it.
//
// With memory configured, memory.DefaultRules for the run's group is
// layered in last, so an unattended run never parks on the default ask
// for its own group's memory access. Last within each category keeps a
// rule the user wrote as the reported cause on a tie, and precedence
// between categories is the permission engine's own (deny beats ask
// beats allow, whatever the order of arrival), so a user's deny wins
// over the bundled allows the same way it wins over any other allow.
func ruleSet(home string, o runOptions) (permissions.RuleSet, error) {
	f, err := readRules(home, o.rules)
	if err != nil {
		return permissions.RuleSet{}, err
	}
	rs, err := permissions.ParseRuleSet(
		append(f.Deny, o.deny...),
		append(f.Ask, o.ask...),
		append(f.Allow, o.allow...),
	)
	if err != nil {
		return permissions.RuleSet{}, fmt.Errorf("permission rules: %w", err)
	}
	if o.memoryDir != "" {
		def, err := memory.DefaultRules(o.memoryGroup)
		if err != nil {
			return permissions.RuleSet{}, fmt.Errorf("memory group %q: %w", o.memoryGroup, err)
		}
		rs.Deny = append(rs.Deny, def.Deny...)
		rs.Ask = append(rs.Ask, def.Ask...)
		rs.Allow = append(rs.Allow, def.Allow...)
	}
	// A thread's durable grants layer in last, appended to the Allow slice
	// exactly as the memory defaults are, so the engine's deny beats ask
	// beats allow does the rest: a grant lets a surface a person once said
	// yes to run again on this thread, and a user's deny still wins over
	// it the same way it wins over any other allow.
	if o.grantThread != "" {
		grants, err := readGrants(home, o.grantThread)
		if err != nil {
			return permissions.RuleSet{}, err
		}
		granted, err := permissions.ParseRuleSet(nil, nil, grants)
		if err != nil {
			return permissions.RuleSet{}, fmt.Errorf("thread %q grants: %w", o.grantThread, err)
		}
		rs.Allow = append(rs.Allow, granted.Allow...)
	}
	return rs, nil
}

// readRules loads the rules file. A path the user named has to exist,
// because they asked for it and silently running with no rules would be
// the one mistake worth catching. The default path not existing is the
// ordinary state of a machine nobody has configured yet.
func readRules(home, path string) (rulesFile, error) {
	named := path != ""
	if !named {
		path = filepath.Join(home, rulesName)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		if !named && errors.Is(err, fs.ErrNotExist) {
			return rulesFile{}, nil
		}
		return rulesFile{}, fmt.Errorf("permission rules %s: %w", path, err)
	}

	var f rulesFile
	if err := yaml.UnmarshalWithOptions(data, &f, yaml.Strict()); err != nil {
		return rulesFile{}, fmt.Errorf("permission rules %s: %w", path, err)
	}
	return f, nil
}

// modelsFile is the machine-local model configuration. Its aliases section
// maps the names definitions use (smart, fast, embed) to the models
// installed here, which is what keeps a definition portable: the YAML
// names the alias and each machine says what it means, the same split
// permissions.yaml and the memory flags already make. See models.Aliases
// for what the table may and may not say.
type modelsFile struct {
	Aliases map[string]string `yaml:"aliases"`
	Profile string            `yaml:"profile"`
}

// localProfile is the one profile models.yaml may name. See models.Local.
const localProfile = "local"

// readProfile returns the treatment the configuration at path asks for, or
// nil when it asks for none. path is the one readModels reported, so a
// default file that does not exist is nil too.
func readProfile(path string) (*models.Local, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("model configuration %s: %w", path, err)
	}
	var f modelsFile
	if err := yaml.UnmarshalWithOptions(data, &f, yaml.Strict()); err != nil {
		return nil, fmt.Errorf("model configuration %s: %w", path, err)
	}
	if f.Profile != localProfile {
		return nil, nil
	}
	return &models.Local{}, nil
}

// readModels loads the alias table, returning it with the path it came
// from so a report can point there. The existence rule is readRules': a
// path the user named has to exist, and the default path not existing is
// the ordinary state of a machine nobody has configured yet, which is an
// empty table rather than an error. The table itself is checked by
// models.ParseAliases before anything runs, so a mistake in it is refused
// here, before a model call could be made under it.
func readModels(home, path string) (models.Aliases, string, error) {
	named := path != ""
	if !named {
		path = filepath.Join(home, modelsName)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		if !named && errors.Is(err, fs.ErrNotExist) {
			return nil, path, nil
		}
		return nil, path, fmt.Errorf("model configuration %s: %w", path, err)
	}

	var f modelsFile
	if err := yaml.UnmarshalWithOptions(data, &f, yaml.Strict()); err != nil {
		return nil, path, fmt.Errorf("model configuration %s: %w", path, err)
	}
	if f.Profile != "" && f.Profile != localProfile {
		return nil, path, fmt.Errorf("model configuration %s: profile %q is not one this build has: use %q for a model on this machine, or leave the line out", path, f.Profile, localProfile)
	}
	aliases, err := models.ParseAliases(f.Aliases)
	if err != nil {
		return nil, path, fmt.Errorf("model configuration %s: %w", path, err)
	}
	return aliases, path, nil
}

// initialWrites turns the --set flags into the values Executor.Start seeds
// the thread with, reading each one as the type its channel declares. The
// declared type is the only thing that can tell "3" the integer from "3"
// the string, and guessing would make a graph's behaviour depend on what
// its input happened to look like.
//
// A name the graph does not declare is passed through as the text it was
// given rather than guessed at, so Start's merge refuses it with the same
// message a node writing an undeclared channel gets. That message is
// worded in one place, and this is not it.
func initialWrites(g *engine.Graph, sets []string) (engine.Writes, error) {
	if len(sets) == 0 {
		return nil, nil
	}

	out := make(engine.Writes, len(sets))
	for _, s := range sets {
		name, raw, found := strings.Cut(s, "=")
		if !found || name == "" {
			return nil, fmt.Errorf("--set %s: want name=value", s)
		}
		if _, already := out[name]; already {
			return nil, fmt.Errorf("--set %s: channel %q is already set, and a step carries one write per channel: give the whole value once", s, name)
		}

		c, declared := g.Channel(name)
		if !declared {
			out[name] = raw
			continue
		}
		v, err := channelValue(*c, raw)
		if err != nil {
			return nil, fmt.Errorf("--set %s: %w", s, err)
		}
		out[name] = v
	}
	return out, nil
}

// channelValue reads one --set value as the type its channel declares.
// Array and object take JSON, which is the only notation that can express
// them and the one the state itself is stored in.
//
// They are read by the store's own decode rather than by json.Unmarshal,
// which reads every number as a float64 and so rounds an integer past 2^53
// to its neighbour here, at the entry point, before anything stores it. A
// state number's identity is the decimal it was written as, and the rule
// that says so belongs to the checkpoint decode (engine.DecodeChannelValue),
// not to a second spelling of it here.
func channelValue(c engine.Channel, raw string) (any, error) {
	switch c.Type {
	case engine.TypeString:
		return raw, nil

	case engine.TypeInteger:
		n, err := strconv.Atoi(raw)
		if err != nil {
			return nil, fmt.Errorf("channel %q holds an integer, and %q is not one", c.Name, raw)
		}
		return n, nil

	case engine.TypeNumber:
		n, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return nil, fmt.Errorf("channel %q holds a number, and %q is not one", c.Name, raw)
		}
		return n, nil

	case engine.TypeBoolean:
		b, err := strconv.ParseBool(raw)
		if err != nil {
			return nil, fmt.Errorf("channel %q holds a boolean, and %q is not one", c.Name, raw)
		}
		return b, nil

	case engine.TypeArray:
		v, err := engine.DecodeChannelValue([]byte(raw))
		if arr, ok := v.([]any); ok {
			return arr, nil
		}
		return nil, notJSONFor(c, "an array", raw, err)

	case engine.TypeObject:
		v, err := engine.DecodeChannelValue([]byte(raw))
		if obj, ok := v.(map[string]any); ok {
			return obj, nil
		}
		return nil, notJSONFor(c, "an object", raw, err)
	}
	return nil, fmt.Errorf("channel %q has type %s, which this build cannot read off a command line", c.Name, c.Type)
}

// notJSONFor says a --set value is not the array or object its channel
// holds: with the decoder's reason when it had one, and without when the
// value was JSON for some other shape, which the decoder has no complaint
// about.
func notJSONFor(c engine.Channel, shape, raw string, err error) error {
	if err != nil {
		return fmt.Errorf("channel %q holds %s, and %q is not JSON for one: %w", c.Name, shape, raw, err)
	}
	return fmt.Errorf("channel %q holds %s, and %q is not JSON for one", c.Name, shape, raw)
}

// newThreadID makes an id a person can read off the terminal and type back
// in: the graph's name, so threads sort by the agent that made them, and
// four random bytes, so two runs of the same graph in the same second do
// not collide.
func newThreadID(name string) (string, error) {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generating a thread id: %w", err)
	}
	return fmt.Sprintf("%s-%x", slug(name), b), nil
}

// slug reduces a graph name to what reads well in a thread id and in a
// shell. A name is free text in the definition, so it may hold anything.
func slug(name string) string {
	var b strings.Builder
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '-', r == '_':
			b.WriteRune(r)
		case r >= 'A' && r <= 'Z':
			b.WriteRune(r + ('a' - 'A'))
		default:
			b.WriteByte('-')
		}
	}
	if b.Len() == 0 {
		return "run"
	}
	return b.String()
}

// writeState reports every channel the graph declares, in the order the
// definition declares them, so the report reads like the state block the
// user wrote. Values are JSON so an empty string is visibly a string and
// an empty array is visibly an array.
func writeState(w io.Writer, g *engine.Graph, s *engine.State) {
	if s == nil || len(g.Channels) == 0 {
		return
	}

	width := 0
	for _, c := range g.Channels {
		if len(c.Name) > width {
			width = len(c.Name)
		}
	}
	for _, c := range g.Channels {
		v, _ := s.Get(c.Name)
		encoded, err := json.Marshal(v)
		if err != nil {
			fmt.Fprintf(w, "  %-*s = %v\n", width, c.Name, v)
			continue
		}
		fmt.Fprintf(w, "  %-*s = %s\n", width, c.Name, encoded)
	}
}

// reportParked says what the run is waiting for and, with it, everything an
// answer needs: Approve is keyed on (thread, the Seq the question was
// rendered from) and takes a route, so a report missing any of the three
// leaves a run nobody can unblock.
//
// Where the choices come from depends on why the run parked. A human node
// is a pause its author placed, and its routes are the answers they wrote
// down. Any other kind parked from inside its Runner, and the routes on the
// node are what it will emit once it finishes rather than what a person
// picks between. Its choices are what that Runner declares through
// engine.Asker, the source engine.Pending and Approve's own guard read, so
// an agent node offers approve or deny however many routes it declares.
func reportParked(w io.Writer, g *engine.Graph, r engine.Runner, cp *engine.Checkpoint, home, definition string) {
	kind := "unknown"
	prompt := ""
	var choices []string

	if n, found := g.Node(cp.Node); found {
		kind = n.Kind.String()
		if n.Kind == engine.KindHuman {
			choices = n.Routes
			if n.Human != nil {
				prompt = strings.TrimSpace(n.Human.Prompt)
			}
		} else if asker, ok := r.(engine.Asker); ok {
			choices = asker.AskRoutes(n)
		}
		if n.Kind == engine.KindTool && n.Tool != nil {
			kind = fmt.Sprintf("tool %s", n.Tool.Tool)
		}
	}

	writeWaiting(w, cp.ThreadID, cp.Node, kind, cp.ParkSurface, cp.Seq, choices, prompt, "")
	fmt.Fprintf(w, "answer it with: %s\n", resumeHint(g, cp, choices, home, definition))
}

// resumeHint is the "agent resume" line that answers a park, written to be
// pasted as it stands. The flag goes before the positionals because the
// flag package stops at the first positional and would read a trailing
// --at as two more. A human node that declares no routes is answered with
// none, so its line names none.
//
// The definition is the path the command was given, exactly as given: a
// relative one is right when pasted from where the run was started, and
// absolutizing it would print the user's home layout into every log. It,
// the thread and the route are quoted for a POSIX shell when they need
// it, since a path and "agent run --thread" can hold anything. No "--" is
// needed for a thread beginning with a dash, because the flag package has
// stopped at the definition before it. A definition that itself begins
// with a dash is the one case that would need "--", and it gets the
// leading "./" that makes it a path instead.
//
// home is the --home the command was given, and the line names it as
// given, for the definition's reasons, whenever a bare command would look
// somewhere else: without it the pasted line opens the default home, where
// the thread does not exist. It is the only runtime flag the line needs,
// because the rest are recorded in that home beside the thread and the
// resume inherits them. A home that is the default is left out, so the
// common line stays short.
func resumeHint(g *engine.Graph, cp *engine.Checkpoint, choices []string, home, definition string) string {
	if strings.HasPrefix(definition, "-") {
		definition = "./" + definition
	}
	hint := fmt.Sprintf("agentworker agent resume --at %d", cp.Seq)
	if !isDefaultHome(home) {
		hint += " --home " + shellWord(home)
	}
	hint += " " + shellWord(definition) + " " + shellWord(cp.ThreadID)
	switch {
	case len(choices) > 0:
		return hint + " " + shellWord(choices[0])
	case acknowledgeable(g, cp.Node):
		return hint
	}
	return hint + " <route>"
}

// isDefaultHome reports whether a --home of dir resolves where giving none
// would. The scheduler and the daemon pass the home they resolved, which
// is the default spelled out when no --home was given to them.
func isDefaultHome(dir string) bool {
	if dir == "" {
		return true
	}
	def, err := homeDir("")
	return err == nil && filepath.Clean(dir) == def
}

// shellWord returns s as one POSIX shell word: as it is when every byte is
// one no shell treats specially, and single-quoted otherwise, with each
// single quote inside closed, escaped and reopened.
func shellWord(s string) string {
	if s != "" && strings.Trim(s, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_.,/:=@+%") == "" {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// reportUnanswerable says why a park nobody can answer is the run
// failing: what it stopped to ask about, so an operator can write the
// rule that settles it, and what became of the run's memory, so nobody
// goes looking for a branch that is gone.
func reportUnanswerable(w io.Writer, g *engine.Graph, cp *engine.Checkpoint) {
	kind := "unknown"
	if n, found := g.Node(cp.Node); found {
		kind = n.Kind.String()
	}
	fmt.Fprintf(w, "thread %s stopped at node %q (%s) to ask a person, and nothing started it can answer\n", cp.ThreadID, cp.Node, kind)
	if cp.ParkSurface != "" {
		fmt.Fprintf(w, "  surface    %s\n", cp.ParkSurface)
	}
	fmt.Fprintf(w, "  checkpoint %d\n", cp.Seq)
	fmt.Fprintf(w, "allow or deny that surface in your permission rules so the next run does not stop on it\n")
	fmt.Fprintf(w, "the run's memory branch is discarded, and a later run's approval sweep abandons the thread once it is past its expiry\n")
}

// writeWaiting renders one waiting thread the way both a parked run's
// report and the inbox listing show it, so the two cannot drift: the
// thread, the node and what it is, what the call would do (the surface a
// permission ask carries; a human node has a prompt instead), the
// checkpoint an answer is given against, and the choices. note carries
// anything the graph could not resolve, such as a node the definition no
// longer has.
func writeWaiting(w io.Writer, threadID, node, kind, surface string, seq int, choices []string, prompt, note string) {
	fmt.Fprintf(w, "thread %s is waiting for a person\n", threadID)
	fmt.Fprintf(w, "  node       %s (%s)\n", node, kind)
	if surface != "" {
		fmt.Fprintf(w, "  surface    %s\n", surface)
	}
	fmt.Fprintf(w, "  checkpoint %d\n", seq)
	if len(choices) > 0 {
		fmt.Fprintf(w, "  answer     %s\n", strings.Join(choices, " | "))
	}
	if prompt != "" {
		for _, line := range strings.Split(prompt, "\n") {
			fmt.Fprintf(w, "  | %s\n", line)
		}
	}
	if note != "" {
		fmt.Fprintf(w, "  note       %s\n", note)
	}
}
