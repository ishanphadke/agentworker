package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/memory"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/scheduler"
)

// dreamingRun is the dreaming pass as a scheduler job body: one run of
// the built-in consolidation graph under the dreaming block's options,
// with a fresh thread id each time, reported the way a scheduled
// definition's run is. A parked dream is not a failure, since the graph
// stopped to ask and its own report says how to answer, and every other
// non-zero exit is the job failing. The scheduler's context is the run's
// parent, so a stop reaches a dream in flight.
func dreamingRun(home string, stdout, stderr io.Writer) func(context.Context, scheduler.RunOptions) error {
	return func(ctx context.Context, o scheduler.RunOptions) error {
		switch code := runDreaming(ctx, scheduledOptions(home, scheduler.Schedule{Options: o}), stdout, stderr); code {
		case 0, exitParked:
			return nil
		default:
			return fmt.Errorf("dreaming exited %d", code)
		}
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
// Two things a definition's run gets are left out on purpose. Nothing
// mounts this machine's MCP servers, since the pass names only the
// memory tools and the agent loop refuses a tool its node does not
// declare, so a mounted server would be a process started for nothing.
// And document_extract is rooted nowhere, since the pass has no
// definition directory to read from and calls no extractor.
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
	// A bare deny hides its tool from the model, and the loop cannot call
	// what it was never shown. A dream that cannot read has nothing to
	// consolidate and one that cannot write has nowhere to put it, so
	// the pass is refused here, naming the rule to scope, rather than
	// paid for and left to finish having done nothing.
	if hidden := hiddenTools(g, rules); len(hidden) > 0 {
		fmt.Fprintf(stderr, "dreaming: a bare deny rule hides %s from the model, and the pass cannot run without it: scope the rule to a surface, such as %s(%s/*), to keep the tool and gate the calls\n",
			strings.Join(hidden, " and "), hidden[0], o.memoryGroup)
		return 1
	}

	aliases, aliasSource, err := readModels(home, o.models)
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

	spans, err := observability.OpenSQLiteRecorder(filepath.Join(home, spansName))
	if err != nil {
		fmt.Fprintf(stderr, "opening the span store: %v\n", err)
		return 1
	}
	defer spans.Close()

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
	defer stop()

	expireStaleApprovals(ctx, checkpoints, g, stderr)

	mem, err := openMemory(ctx, o)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer mem.Close()

	embed, err := recordEmbedder(ctx, o.modelURL, aliases, mem)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	registry, err := registryOver(rules, spans, &models.Runner{BaseURL: o.modelURL, Aliases: aliases}, mem, embed, "", filepath.Join(home, transcriptsDir), nil)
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

	e := &engine.Executor{Graph: g, Runner: registry, Checkpointer: checkpoints}
	if _, err := e.Start(ctx, threadID, nil); err != nil {
		if errors.Is(err, engine.ErrThreadExists) {
			fmt.Fprintf(stderr, "thread %q already ran in %s, and starting it again would bury it\n", threadID, home)
			return 1
		}
		fmt.Fprintf(stderr, "dreaming: could not start the run: %v\n", err)
		return 1
	}
	if err := options.Save(ctx, threadID, optionsOf(o)); err != nil {
		fmt.Fprintf(stderr, "%v\nresuming thread %s will fall back to this build's defaults rather than inheriting these flags\n", err, threadID)
	}

	fmt.Fprintf(stdout, "running %q over memory group %q as thread %s\n", g.Name, o.memoryGroup, threadID)
	fmt.Fprintf(stdout, "state in %s\n", home)

	return driveToCompletion(ctx, e, mem, threadID, stdout, stderr)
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
