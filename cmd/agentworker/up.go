package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/memory"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/scheduler"
	"github.com/ishanphadke/agentworker/internal/server"
)

// tokenName is the API token under the home, beside models.yaml, because
// it is the same kind of thing: which token this machine's daemon answers
// to is deployment, and it is the user's own, so it lives in the
// directory that is theirs and nobody else's (see server.LoadOrCreateToken
// for why loopback alone does not settle who is calling).
const tokenName = "api-token"

// daemonHolderName is the file under the home naming the "up" process
// that holds it, so a second one over the same home is refused instead
// of running beside the first. It is not the memory store's ".holder",
// even though it is the same mechanism and the same file format,
// because the two are different claims over what may be the same
// directory: that one describes the Dolt lock a store takes, and this
// one describes the daemon.
const daemonHolderName = ".daemon"

// defaultAddr is where "up" listens when --addr names nothing: loopback,
// for the reason server.Listen gives, on a port nothing else is likely
// to hold.
const defaultAddr = "127.0.0.1:7317"

// shutdownGrace bounds how long a stop waits for a request in flight. A
// run in flight was given the daemon's context, so the stop reaches it
// and it checkpoints as cancelled well within this; the bound is for a
// resume, which installs only its own interrupt handler.
const shutdownGrace = 30 * time.Second

// upOptions is everything "up" takes from the command line: "schedule
// run"'s two flags, since it embeds that command, plus where to listen.
type upOptions struct {
	home        string
	schedules   string
	addr        string
	allowRemote bool
}

func runUp(args []string, stdout, stderr io.Writer) int {
	var o upOptions

	fset := flag.NewFlagSet("up", flag.ContinueOnError)
	fset.SetOutput(stderr)
	fset.Usage = func() {
		fmt.Fprintln(stderr, "usage: agentworker up [flags]")
		fset.PrintDefaults()
	}
	fset.StringVar(&o.home, "home", "", "directory holding the checkpoint and span databases (default ~/"+homeName+")")
	fset.StringVar(&o.schedules, "schedules", "", "schedule file (default <home>/"+schedulesName+")")
	fset.StringVar(&o.addr, "addr", defaultAddr, "address to serve the API on")
	fset.BoolVar(&o.allowRemote, "allow-remote", false, "serve on an address other than loopback, which exposes the API beyond this machine with no TLS")
	if err := fset.Parse(args); err != nil {
		return 2
	}
	if fset.NArg() != 0 {
		fset.Usage()
		return 2
	}

	// An interrupt is how the daemon is stopped. It ends the scheduler,
	// which starts no further job, reaches a run in flight the way it
	// reaches one under "agent run", and closes the listener.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	return serveDaemon(ctx, o, stdout, stderr)
}

// serveDaemon is the long-running command: one process that runs the
// scheduler, holds the stores open, and serves the API over the same
// functions the other commands call, until ctx ends.
//
// It is a composition root and nothing else. The scheduler half is
// "schedule run" itself, called as it is and under the same context, so
// what "up" schedules is what that command schedules and what it refuses
// is refused here with the same words. The API half is internal/server
// over a Backend of this package's own functions: engine.Pending as
// "agent list" composes it, the span store as "agent spans" reads it,
// runDefinition, resumeDefinition and validateWith as the commands call
// them. There is no function here that runs a graph, answers a thread or
// reads a store on its own terms.
//
// The order of what it refuses is the order of what it costs, and the
// two refusals that write nothing come first. The home is taken before
// anything else, since a home another daemon holds is a refusal
// whatever address this one was given. The address is checked next,
// the token is read or created after that, and the stores open last.
// The scheduler starts after the listener is bound rather than before,
// because "schedule run" ticks until stopped and could not report a
// bind refusal that came after it, so a schedule it refuses ends a
// daemon that has already said where it listens: the exit code is the
// scheduler's and its reason is on stderr.
func serveDaemon(ctx context.Context, o upOptions, stdout, stderr io.Writer) int {
	home, err := openHome(o.home)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	// One daemon per home. Two of them are not two clients of one
	// machine. Each runs the same schedule.yaml against the same
	// schedule-state.json, so a job fires twice or neither daemon
	// records that it did. Each housekeeps the same stores. Each
	// serves the same token, so which one a request reaches is no more
	// than the port it was sent to. Only a default-port collision stops
	// the common case, and --addr is there to be given. The holder file
	// is the memory store's own, which is where this is already solved:
	// a live foreign holder is refused naming it, a dead one is stale
	// and overwritten, and a clean stop removes it.
	unhold, err := memory.Hold("home", home, daemonHolderName)
	if err != nil {
		fmt.Fprintf(stderr, "up: %v\n", err)
		return 1
	}
	defer unhold()

	ln, err := server.Listen(o.addr, o.allowRemote)
	if err != nil {
		fmt.Fprintf(stderr, "up: %v\n", err)
		return 1
	}
	defer ln.Close()

	tokenPath := filepath.Join(home, tokenName)
	token, err := server.LoadOrCreateToken(tokenPath)
	if err != nil {
		fmt.Fprintf(stderr, "up: %v\n", err)
		return 1
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// The refusal a request without the token gets names the token file
	// so the person at the machine can find it. Bound past loopback it
	// would name it to anyone who can reach the port, which hands an
	// unauthenticated stranger this user's name and the layout of their
	// home, so the hint is kept to the case it was written for.
	hint := tokenPath
	if !server.Loopback(ln.Addr()) {
		hint = ""
	}

	// The live view of whatever the API runs. It is created here, in
	// the composition root, because it is the one thing that spans all
	// three layers: it sets the model runner's consumer, the executor's
	// node hook, and the API's event source, none of which knows about
	// the others. See broker.go.
	events := newBroker()

	backend, closeStores, err := daemonBackend(ctx, home, o.schedules, hint, events)
	if err != nil {
		fmt.Fprintf(stderr, "up: %v\n", err)
		return 1
	}
	defer closeStores()

	h, err := server.New(backend, token)
	if err != nil {
		fmt.Fprintf(stderr, "up: %v\n", err)
		return 1
	}

	scheduled := make(chan int, 1)
	go func() {
		scheduled <- serveSchedules(ctx, scheduleOptions{home: home, schedules: o.schedules}, stdout, stderr)
	}()

	srv := &http.Server{Handler: h}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()

	fmt.Fprintf(stdout, "listening on http://%s, token in %s\n", ln.Addr(), tokenPath)

	// The scheduler's exit code is the daemon's, once it has one: -1 until
	// it returns, so the stop below knows whether it is still owed.
	code, schedCode := 0, -1
	select {
	case <-ctx.Done():
	case schedCode = <-scheduled:
		// The scheduler refused to start, or ended on its own, and a
		// daemon whose heartbeat is not running is not one to leave
		// serving.
	case err := <-served:
		fmt.Fprintf(stderr, "up: serving the API: %v\n", err)
		code = 1
	}
	cancel()

	grace, done := context.WithTimeout(context.Background(), shutdownGrace)
	defer done()
	if err := srv.Shutdown(grace); err != nil {
		fmt.Fprintf(stderr, "up: a request was still in flight after %s and was cut off: %v\n", shutdownGrace, err)
		srv.Close()
	}
	if schedCode < 0 {
		select {
		case schedCode = <-scheduled:
		case <-grace.Done():
			fmt.Fprintf(stderr, "up: the scheduler did not stop within %s\n", shutdownGrace)
			schedCode = 1
		}
	}
	if code == 0 {
		code = schedCode
	}
	// No line of its own for the stop. "schedule run" prints "stopped"
	// when its loop ends, and "up" embeds that command whole, so the
	// daemon saying it again is the same word twice for one process.
	return code
}

// daemonBackend wires the API over this package's functions and the
// stores it opens, which the returned func closes.
//
// ctx is the daemon's, and it is the context every run over the API gets:
// a run is the daemon's work once it has started, as a scheduled run is,
// so a client that disconnects mid-run does not cancel it and a stop of
// the daemon does. A resume gets none, since resumeDefinition installs
// its own interrupt handler exactly as "agent resume" does.
func daemonBackend(ctx context.Context, home, schedules, tokenPath string, events *broker) (server.Backend, func(), error) {
	checkpoints, err := engine.OpenSQLite(filepath.Join(home, checkpointsName))
	if err != nil {
		return server.Backend{}, nil, fmt.Errorf("opening the checkpoint store: %w", err)
	}
	spans, err := observability.OpenSQLiteRecorder(filepath.Join(home, spansName))
	if err != nil {
		checkpoints.Close()
		return server.Backend{}, nil, fmt.Errorf("opening the span store: %w", err)
	}
	closeStores := func() {
		spans.Close()
		checkpoints.Close()
	}

	// The registry supplies a parked node's choices through Asker, the
	// way "agent list" supplies them: it dispatches nothing, so it is the
	// stubbed table validate builds.
	registry, err := validationRegistry()
	if err != nil {
		closeStores()
		return server.Backend{}, nil, err
	}

	schedulePath := schedules
	if schedulePath == "" {
		schedulePath = filepath.Join(home, schedulesName)
	}

	b := server.Backend{
		TokenPath: tokenPath,
		Spans:     spans,
		Events:    events.Events,

		Inbox: func(ctx context.Context, definition string) ([]engine.PendingAsk, error) {
			g, err := load(definition)
			if err != nil {
				return nil, err
			}
			return engine.Pending(ctx, checkpoints, g, registry, time.Now())
		},

		Run: func(r server.RunRequest, stdout, stderr io.Writer) (string, int) {
			ro := runOptions{
				path:        r.Definition,
				home:        home,
				thread:      r.Thread,
				modelURL:    r.ModelURL,
				rules:       r.Permissions,
				models:      r.Models,
				memoryDir:   r.MemoryDir,
				memoryGroup: r.MemoryGroup,
				set:         r.Set,
				deny:        r.Deny,
				ask:         r.Ask,
				allow:       r.Allow,
			}
			// The thread is named before the run so the report can
			// carry it, derived as runDefinition derives one, from the
			// graph's name. A definition that does not load is left for
			// runDefinition to refuse in its own words.
			if ro.thread == "" {
				if g, ok := loadDefinition(r.Definition, io.Discard); ok {
					if id, err := newThreadID(g.Name); err == nil {
						ro.thread = id
					}
				}
			}
			ro.live = events.live()
			return ro.thread, publishing(events, ro.thread, stderr, func(stderr io.Writer) int {
				return runDefinition(ctx, ro, stdout, stderr)
			})
		},

		Resume: func(thread string, r server.ResumeRequest, stdout, stderr io.Writer) int {
			ro := resumeOptions{
				path:   r.Definition,
				thread: thread,
				route:  r.Route,
				home:   home,
				at:     -1,
				set:    r.Set,
				grant:  r.Grant,
				given:  map[string]bool{},
			}
			if r.At != nil {
				ro.at, ro.atGiven = *r.At, true
			}
			// A key present in the body is a flag passed, and one absent
			// is a flag left out, which is what resolveOptions needs to
			// tell an override from an inheritance. The names are the
			// ones runtimeFlags keys on.
			override := func(name string, v *string, dst *string) {
				if v != nil {
					ro.given[name] = true
					*dst = *v
				}
			}
			override("--model-url", r.ModelURL, &ro.cli.ModelURL)
			override("--permissions", r.Permissions, &ro.cli.Rules)
			override("--models", r.Models, &ro.cli.Models)
			override("--memory-dir", r.MemoryDir, &ro.cli.MemoryDir)
			override("--memory-group", r.MemoryGroup, &ro.cli.MemoryGroup)
			ro.live = events.live()
			return publishing(events, thread, stderr, func(stderr io.Writer) int {
				return resumeDefinition(ro, stdout, stderr)
			})
		},

		Validate: func(r server.ValidateRequest, stdout, stderr io.Writer) int {
			aliases, source, err := readModels(home, r.Models)
			if err != nil {
				fmt.Fprintln(stderr, err)
				return 1
			}
			return validateWith(r.Definition, aliases, source, stdout, stderr)
		},

		Schedule: func() (*scheduler.Config, string, error) {
			cfg, err := scheduler.Read(schedulePath)
			return cfg, schedulePath, err
		},
	}
	return b, closeStores, nil
}

// publishing runs one thread's work with the broker publishing it, and
// ends the stream when it finishes.
//
// It tees stderr so a run that failed can say why on the stream as well
// as in the report, which is the one thing a watcher cannot read out of
// the events themselves: what a client watching saw is the output up to
// the point it stopped.
//
// A thread the request did not name and the daemon could not derive is
// run without publishing. There is nothing for a client to have
// subscribed to, since a subscription is keyed by the thread.
func publishing(events *broker, thread string, stderr io.Writer, run func(stderr io.Writer) int) int {
	if thread == "" {
		return run(stderr)
	}
	done := events.begin(thread)
	var failure strings.Builder
	exit := run(io.MultiWriter(stderr, &failure))
	done(exit, failure.String())
	return exit
}

// load reads a definition the way every command does, with the loader's
// report as the error, for a caller that answers with an error value
// rather than a line on stderr.
func load(path string) (*engine.Graph, error) {
	var report strings.Builder
	g, ok := loadDefinition(path, &report)
	if !ok {
		return nil, errors.New(strings.TrimSpace(report.String()))
	}
	return g, nil
}
