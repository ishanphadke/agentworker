package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"

	"github.com/ishanphadke/agentworker/internal/mcp"
	"github.com/ishanphadke/agentworker/internal/memory"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/observability"
)

// memoryServeOptions is everything "memory serve" takes from the command
// line. They are "agent run"'s runtime flags less the ones that name a
// graph or a thread, because a server has neither: it serves whichever
// group each call names, judged by the rules file alone.
type memoryServeOptions struct {
	home      string
	memoryDir string
	rules     string
	modelURL  string
	models    string
}

func runMemory(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "agentworker memory: missing subcommand, want: serve")
		return 2
	}
	switch args[0] {
	case "serve":
		return runMemoryServe(args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "agentworker memory: unknown subcommand %q, want: serve\n", args[0])
		return 2
	}
}

func runMemoryServe(args []string, stdout, stderr io.Writer) int {
	var o memoryServeOptions

	fset := flag.NewFlagSet("memory serve", flag.ContinueOnError)
	fset.SetOutput(stderr)
	fset.Usage = func() {
		fmt.Fprintln(stderr, "usage: agentworker memory serve --memory-dir DIR [flags]")
		fset.PrintDefaults()
	}
	fset.StringVar(&o.home, "home", "", "directory holding the span database and the machine's configuration (default ~/"+homeName+")")
	fset.StringVar(&o.memoryDir, "memory-dir", "", "directory of the memory store to serve; this process holds its lock until it exits")
	fset.StringVar(&o.rules, "permissions", "", "permission rules file every call is judged by (default <home>/"+rulesName+", when it exists)")
	fset.StringVar(&o.modelURL, "model-url", "", "base URL of the model server update_memory embeds records with, when the store has an embedding index (default "+models.DefaultBaseURL+")")
	fset.StringVar(&o.models, "models", "", "model configuration file the embedding model's alias resolves through (default <home>/"+modelsName+", when it exists)")

	if err := fset.Parse(args); err != nil {
		return 2
	}
	if fset.NArg() != 0 {
		fset.Usage()
		return 2
	}
	if o.memoryDir == "" {
		fmt.Fprintln(stderr, "memory serve: --memory-dir names the store to serve, and there is no default: the process that holds a store's lock is its memory system, and that is not something to pick by accident")
		return 2
	}

	// An interrupt ends the server, which closes the store and frees the
	// lock, rather than killing the process with the lock held.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	return serveMemory(ctx, o, os.Stdin, stdout, stderr)
}

// serveMemory is the composition root for "memory serve": it opens the
// same rules, alias table, span store and memory store "agent run" opens,
// wires the same searcher and embedder, and hands them to the server,
// which speaks the protocol on stdin and stdout until the client
// disconnects or ctx ends. Everything a person should read goes to
// stderr, because stdout is the wire.
//
// The rules are the machine's permissions.yaml as written, with no
// memory.DefaultRules layered in: those allow one group's own access to a
// run that belongs to that group, and a client belongs to no group, so
// what it may touch is the operator's to say. A machine with no rules
// asks about every call, through the client when it can be asked and as
// a denial naming the rule to add when it cannot.
//
// The store opens last and closes first. It takes the directory's lock
// for as long as this runs, which is the point: another process on this
// machine reaches the store through this one or finds it locked.
func serveMemory(ctx context.Context, o memoryServeOptions, stdin io.ReadCloser, stdout, stderr io.Writer) int {
	home, err := openHome(o.home)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	rules, err := ruleSet(home, runOptions{rules: o.rules})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	aliases, _, err := readModels(home, o.models)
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

	mem, err := memory.Open(ctx, o.memoryDir, memory.Options{})
	if err != nil {
		fmt.Fprintf(stderr, "opening the memory store: %v\n", err)
		return 1
	}
	defer mem.Close()

	embed, err := recordEmbedder(ctx, o.modelURL, aliases, mem)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	srv, err := mcp.NewMemoryServer(mem, keywordSearcher{store: mem}, embed, rules, spans)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	fmt.Fprintf(stderr, "serving memory store %s over stdio, spans in %s\n", o.memoryDir, home)
	if err := srv.Serve(ctx, stdin, stdout); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintf(stderr, "memory serve: %v\n", err)
		return 1
	}
	return 0
}
