package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/memory"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/scheduler"
)

// dreamingRun is the dreaming pass as a scheduler job body: one run of
// the built-in consolidation graph under the dreaming block's options,
// with a fresh thread id each time, reported the way a scheduled
// definition's run is. Every non-zero exit is the job failing, a dream
// that stopped to ask included: a scheduled definition's park is the
// job done and waiting because a person can answer it, and nothing can
// answer a dream's (see driveUnattended). The scheduler's context is
// the run's parent, so a stop reaches a dream in flight.
func dreamingRun(home string, stdout, stderr io.Writer) func(context.Context, scheduler.RunOptions) error {
	return func(ctx context.Context, o scheduler.RunOptions) error {
		if code := runDreaming(ctx, scheduledOptions(home, scheduler.Schedule{Options: o}), stdout, stderr); code != 0 {
			return fmt.Errorf("dreaming exited %d", code)
		}
		return nil
	}
}

// runDreaming runs one consolidation pass over the group the options
// name. It is runDefinition over memory.Dreaming's graph instead of a
// file: the same rules, the same alias table, the same stores, the same
// registry over the same backends, the same contract pass, and the same
// completion loop, so a dream's tool calls are judged and spanned like
// any run's and its memory branch merges on success and is discarded on
// failure like any run's. Everything it can refuse it refuses before the
// model is paid for, as runDefinition does.
//
// Two things are the pass's own, and both follow from its running with
// nobody watching. A rule that would stop one of its own calls to ask
// refuses it here, beside the bare-deny check, because an ask a dream
// raises has no person awake to answer it. And a park the checks could
// not predict, a call to a surface no rule anticipated, is the pass
// failing rather than the pass waiting: see driveUnattended.
//
// Three things a definition's run gets are left out on purpose. Nothing
// mounts this machine's MCP servers, since the pass names only the
// memory tools and the agent loop refuses a tool its node does not
// declare, so a mounted server would be a process started for nothing.
// document_extract is rooted nowhere, since the pass has no definition
// directory to read from and calls no extractor. And nothing seeds the
// run, since an agent node declares no inputs and the prompt is the
// whole of what the loop starts from.
//
// What is left of that "runDefinition over a graph instead of a file" is
// the order every run's start has: open the home, build the rules, read
// the aliases, open the stores, sweep expired approvals, open memory,
// build the embedder, build the registry, check the contracts, start the
// thread, drive it. Two stretches of it are shared outright rather than
// copied, openRunStores and startThread, which is where a silent drift
// had already done damage: the approval sweep beside them was a copied
// line no test held, and dropping it passed. The rest is one line per
// step with its own report, and a helper carrying each difference as a
// parameter would be longer than the two lists and harder to read than
// either. So what has to be kept in step by hand is the order and the
// set: a step added to runDefinition that any run needs belongs here
// too, and the three absences above are the only ones that are on
// purpose.
func runDreaming(ctx context.Context, o runOptions, stdout, stderr io.Writer) int {
	if o.memoryDir == "" || o.memoryGroup == "" {
		fmt.Fprintln(stderr, "dreaming: a memory store and group are what the pass consolidates, and neither was given")
		return 1
	}
	g, err := memory.Dreaming(o.memoryGroup)
	if err != nil {
		fmt.Fprintf(stderr, "dreaming: %v\n", err)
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
	// What the pass calls and with which surface is internal/memory's to
	// say, since a surface is built by the tool that owns it, and both
	// checks below are about those calls.
	calls, err := memory.DreamingCalls(o.memoryGroup)
	if err != nil {
		fmt.Fprintf(stderr, "dreaming: %v\n", err)
		return 1
	}
	// A bare deny hides its tool from the model, and the loop cannot call
	// what it was never shown. A dream that cannot read has nothing to
	// consolidate and one that cannot write has nowhere to put it, so
	// the pass is refused here, naming the rule to scope, rather than
	// paid for and left to finish having done nothing.
	if hidden := hiddenTools(g, rules); len(hidden) > 0 {
		fmt.Fprintf(stderr, "dreaming: a bare deny rule hides %s from the model, and the pass cannot run without what it hides\n", strings.Join(hidden, " and "))
		for _, tool := range hidden {
			fmt.Fprintf(stderr, "  %s\n", scopedAdvice(tool, calls))
		}
		return 1
	}
	// And a rule that would stop one of the pass's own calls to ask. A
	// dream runs unattended over a graph that exists only in Go, so an
	// ask it raises has nobody awake to answer it and no definition for
	// "agent resume" to name: the run would wait for a resume nobody can
	// type while the scheduler counted the job done. Refusing here is
	// the same trade the bare-deny check makes, one surface further on.
	if asked := askedCalls(calls, rules); len(asked) > 0 {
		fmt.Fprintf(stderr, "dreaming: these rules would stop the pass to ask, and a dream has nobody to ask: %s\n", strings.Join(asked, "; "))
		fmt.Fprintln(stderr, "allow those surfaces for the group the pass consolidates, which is what the bundled own-group rules do, or stop scheduling it")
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

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
	defer stop()

	expireStaleApprovals(ctx, stores.checkpoints, g, stderr)

	// Opened without creating the group, unlike every other run: see
	// openMemoryStore and requireGroup.
	mem, err := openMemoryStore(ctx, o, false)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer mem.Close()

	records, err := requireGroup(ctx, mem, o.memoryGroup)
	if err != nil {
		fmt.Fprintf(stderr, "dreaming: %v\n", err)
		return 1
	}

	embed, err := recordEmbedder(ctx, o.modelURL, aliases, mem)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	registry, err := registryOver(rules, stores.spans, &models.Runner{BaseURL: o.modelURL, Aliases: aliases, Local: local}, mem, embed, "", filepath.Join(home, transcriptsDir), nil)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if failed := checkContracts(g, registry, aliases, aliasSource, "the dreaming pass", stderr); failed {
		return 1
	}

	threadID, err := newThreadID(g.Name)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	e := &engine.Executor{Graph: g, Runner: registry, Checkpointer: stores.checkpoints}
	// No hint about choosing another thread id: a dream's is generated,
	// so there is no flag for an operator to change.
	if !startThread(ctx, e, stores, threadID, nil, o, resolveModels(g, aliases, o.modelURL, embed), home, "", "dreaming", stderr) {
		return 1
	}

	fmt.Fprintf(stdout, "running %q over memory group %q as thread %s\n", g.Name, o.memoryGroup, threadID)
	fmt.Fprintf(stdout, "the group holds %s to consolidate\n", plural(records, "record"))
	fmt.Fprintf(stdout, "state in %s\n", home)

	return driveUnattended(ctx, e, mem, threadID, stdout, stderr)
}

// requireGroup refuses a dream over a group the store does not hold, and
// reports how much there is to consolidate when it does.
//
// The refusal is the half of this that matters. CreateGroup is
// idempotent and self-serve, which is right for a run that means to
// write into the group it names and wrong for a pass over what a group
// already holds: a misspelled memory_group became an empty group, was
// consolidated successfully every night, and the group the operator
// meant was never touched. The startup check on the block validates the
// name's shape and cannot do this one, because the store takes an
// exclusive lock on its directory and the daemon deliberately never
// holds it: every job that uses memory opens the store for its own
// duration. So the refusal lands on the first firing instead, where the
// scheduler reports it as the job failing, rather than never.
//
// The count is the other half. A group that exists and holds nothing is
// a legitimate dream that does nothing, and saying so is what keeps it
// from reading as work done.
func requireGroup(ctx context.Context, mem *memory.Store, group string) (int, error) {
	groups, err := mem.Groups(ctx)
	if err != nil {
		return 0, err
	}
	if !slices.Contains(groups, group) {
		if len(groups) == 0 {
			return 0, fmt.Errorf("memory group %q does not exist, and this store holds no groups at all: the pass consolidates what a group already knows and creates nothing", group)
		}
		return 0, fmt.Errorf("memory group %q does not exist, and the pass consolidates what a group already knows rather than creating one: this store holds %s", group, strings.Join(groups, ", "))
	}
	_, records, err := mem.Snapshot(ctx, group)
	if err != nil {
		return 0, err
	}
	return records, nil
}

// plural renders a count with its noun, for a report that reads as a
// sentence either way.
func plural(n int, noun string) string {
	if n == 1 {
		return "1 " + noun
	}
	return fmt.Sprintf("%d %ss", n, noun)
}

// askedCalls names the calls the pass itself makes that rules would stop
// to ask about, each with the rule that did it, so a refusal says what
// to change rather than that something is wrong.
//
// read_memory's surface is the query text, which nothing can predict, so
// its call is checked in the bare form the bundled rules use: a scoped
// ask on read_memory matching some queries and not others is not caught
// here, and meets driveUnattended at runtime instead.
//
// Only Ask is refused. A deny is already handled: the call is stopped at
// the chokepoint with a deny span, the model is told, and the loop
// carries on reading, which is a dream configured to read and not
// write, not a dream that cannot run.
func askedCalls(calls []permissions.ToolCall, rules permissions.RuleSet) []string {
	var asked []string
	for _, call := range calls {
		decision := permissions.Evaluate(rules, call)
		if decision.Verdict != permissions.VerdictAsk {
			continue
		}
		asked = append(asked, fmt.Sprintf("%s: %s", renderCall(call), decision.Reason))
	}
	return asked
}

// renderCall writes one call the way a rule naming it would be written,
// which is the form an operator has to add.
func renderCall(call permissions.ToolCall) string {
	if call.Surface == "" {
		return call.Tool
	}
	return call.Tool + "(" + call.Surface + ")"
}

// scopedAdvice says how to rewrite a bare deny on one of the pass's
// tools as a scoped one, which keeps the tool visible to the model and
// still gates the calls. The advice is derived from the surface that
// tool builds for the pass's own call rather than written per tool,
// because a pattern only means anything against the surface it is
// matched to, and a remedy naming the wrong one is worse than none.
//
// Three shapes, one per surface the memory tools build. A surface with a
// separator in it (update_memory's group/tier/label) scopes by its first
// component, so the rule covers the group rather than the single call. A
// surface that is one name (load_memory's group) is the pattern itself.
// An empty surface is read_memory, whose surface is the query text per
// #68's table: no pattern there can name a group, which memory's own
// DefaultRules says too, so the advice says that rather than offering a
// rule that would match nothing.
func scopedAdvice(tool string, calls []permissions.ToolCall) string {
	for _, call := range calls {
		if call.Tool != tool || call.Surface == "" {
			continue
		}
		if group, _, nested := strings.Cut(call.Surface, "/"); nested {
			return fmt.Sprintf("scope it to a surface, such as %s(%s/*), to keep the tool and gate the calls", tool, group)
		}
		return fmt.Sprintf("scope it to a surface, such as %s(%s), to keep the tool and gate the calls", tool, call.Surface)
	}
	return fmt.Sprintf("%s matches on the query text, not the group, so no scoped rule can gate which group answers: deny the queries you mean, such as %s(*secret*), or drop the rule", tool, tool)
}

// hiddenTools names the tools the graph's agent nodes declare that rules
// hide from the model, through the same filter the model layer builds
// its tools array with, so what is refused here is exactly what the loop
// would never have been able to call.
func hiddenTools(g *engine.Graph, rules permissions.RuleSet) []string {
	var hidden []string
	for i := range g.Nodes {
		n := &g.Nodes[i]
		if n.Agent == nil {
			continue
		}
		visible := make(map[string]bool, len(n.Agent.Tools))
		for _, name := range permissions.VisibleTools(rules, n.Agent.Tools) {
			visible[name] = true
		}
		for _, name := range n.Agent.Tools {
			if !visible[name] {
				hidden = append(hidden, name)
			}
		}
	}
	return hidden
}
