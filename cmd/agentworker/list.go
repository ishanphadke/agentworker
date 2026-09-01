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
	"strings"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
)

func runAgentList(args []string, stdout, stderr io.Writer) int {
	var home string

	fset := flag.NewFlagSet("agent list", flag.ContinueOnError)
	fset.SetOutput(stderr)
	fset.Usage = func() {
		fmt.Fprintln(stderr, "usage: agentworker agent list [flags] <definition>")
		fset.PrintDefaults()
	}
	fset.StringVar(&home, "home", "", "directory holding the checkpoint database (default ~/"+homeName+")")
	if err := fset.Parse(args); err != nil {
		return 2
	}
	// The definition is required because a waiting thread's prompt and
	// routes live on the graph, not the checkpoint, so resolving them
	// needs the graph in hand, the same way "agent run" takes it.
	if fset.NArg() != 1 {
		fset.Usage()
		return 2
	}

	return listInbox(fset.Arg(0), home, stdout, stderr)
}

// listInbox renders every thread waiting for a person, one block per
// thread in the shape "agent run" prints when a run parks, so a user sees
// the same thing from list that they saw when the run stopped.
func listInbox(path, homeFlag string, stdout, stderr io.Writer) int {
	g, ok := loadDefinition(path, stderr)
	if !ok {
		return 1
	}

	dir, err := homeDir(homeFlag)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	// A machine nobody has run anything on has no store, which is an empty
	// inbox rather than an error. Opening the store would create one, so
	// the missing file is checked first and nothing is written.
	cpPath := filepath.Join(dir, "checkpoints.db")
	if _, err := os.Stat(cpPath); errors.Is(err, fs.ErrNotExist) {
		fmt.Fprintln(stdout, "nothing is waiting for a person")
		return 0
	}

	checkpoints, err := engine.OpenSQLite(cpPath)
	if err != nil {
		fmt.Fprintf(stderr, "opening the checkpoint store: %v\n", err)
		return 1
	}
	defer checkpoints.Close()

	// The registry supplies a parked node's choices through Asker, the way
	// a run would. It dispatches nothing here, so it needs no rules, no
	// recorder behind a real database, and no model server, which is
	// exactly the stubbed table validate builds.
	registry, err := validationRegistry()
	if err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", path, err)
		return 1
	}

	asks, err := engine.Pending(context.Background(), checkpoints, g, registry, time.Now())
	if err != nil {
		fmt.Fprintf(stderr, "reading the inbox: %v\n", err)
		return 1
	}
	if len(asks) == 0 {
		fmt.Fprintln(stdout, "nothing is waiting for a person")
		return 0
	}

	for i, a := range asks {
		if i > 0 {
			fmt.Fprintln(stdout)
		}
		writeAsk(stdout, g, a)
	}
	return 0
}

// writeAsk renders one waiting thread from the inbox, resolving what a
// checkpoint alone cannot say from the graph: a tool node's tool name, and
// whether the node is still in the definition at all. A thread parked on a
// node this definition no longer has is listed with a note rather than
// hidden, since the thread is still waiting whatever the graph now says.
// So is a thread another graph parked, with the engine's note, and the
// graph is not consulted for it: a node here by the same name is a
// different node.
func writeAsk(w io.Writer, g *engine.Graph, a engine.PendingAsk) {
	kind := "unknown"
	note := a.Note
	if n, found := g.Node(a.Node); !found {
		// Both reasons can hold at once, and for two unrelated graphs
		// sharing a store both usually do. The engine's note is the one
		// that explains it, since it names the graph the thread belongs
		// to, so a missing node only speaks when nothing else has.
		if note == "" {
			note = "this node is not in the given definition, so only what the checkpoint recorded is shown"
		}
	} else if note == "" {
		kind = n.Kind.String()
		if n.Kind == engine.KindTool && n.Tool != nil {
			kind = fmt.Sprintf("tool %s", n.Tool.Tool)
		}
	}
	writeWaiting(w, a.ThreadID, a.Node, kind, a.Surface, a.Seq, a.Routes, strings.TrimSpace(a.Prompt), note)
}
