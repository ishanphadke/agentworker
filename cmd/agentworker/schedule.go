package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/memory"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/scheduler"
)

// schedulesName is the machine's schedule, read out of the home directory
// when --schedules names none. It sits beside models.yaml because it is
// the same kind of thing: what runs at seven on this machine is
// deployment, not workflow.
const schedulesName = "schedule.yaml"

// scheduleStateName is the file under the home that remembers when each
// job last fired, so a restart knows what is overdue.
const scheduleStateName = "schedule-state.json"

func runSchedule(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "agentworker schedule: missing subcommand, want: run")
		return 2
	}
	switch args[0] {
	case "run":
		return runScheduleRun(args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "agentworker schedule: unknown subcommand %q, want: run\n", args[0])
		return 2
	}
}

// scheduleOptions is everything "schedule run" takes from the command
// line.
type scheduleOptions struct {
	home      string
	schedules string

	// queue is the daemon's, which every firing is handed to. Nil is
	// "schedule run", which has none and runs each job itself.
	queue *workQueue
}

func runScheduleRun(args []string, stdout, stderr io.Writer) int {
	var o scheduleOptions

	fset := flag.NewFlagSet("schedule run", flag.ContinueOnError)
	fset.SetOutput(stderr)
	fset.Usage = func() {
		fmt.Fprintln(stderr, "usage: agentworker schedule run [flags]")
		fset.PrintDefaults()
	}
	fset.StringVar(&o.home, "home", "", "directory holding the checkpoint and span databases (default ~/"+homeName+")")
	fset.StringVar(&o.schedules, "schedules", "", "schedule file (default <home>/"+schedulesName+")")
	if err := fset.Parse(args); err != nil {
		return 2
	}
	if fset.NArg() != 0 {
		fset.Usage()
		return 2
	}

	// An interrupt is how the daemon is stopped. It ends the loop, which
	// starts no further job, and it is the parent of the context each
	// run is given, so it reaches the run in flight the way Ctrl-C
	// reaches "agent run": the run is cancelled and checkpointed rather
	// than killed.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	return serveSchedules(ctx, o, stdout, stderr)
}

// serveSchedules is the long-running command: it reads the machine's
// schedule, refuses anything in it that cannot run, and ticks until ctx
// ends, running the engine's housekeeping first and each schedule when it
// is due. A scheduled run is "agent run" of the same definition with the
// same flags, through the same function, so what the scheduler does to a
// graph is exactly what a person at the terminal would have done.
//
// One process holds the memory store's lock, and this is that process:
// jobs run one at a time, and a run that configures memory opens the
// store for its own duration exactly as "agent run" does. Under "up" a due
// job is handed to the daemon's queue instead.
func serveSchedules(ctx context.Context, o scheduleOptions, stdout, stderr io.Writer) int {
	home, err := openHome(o.home)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	// The default file missing is refused rather than read as nothing
	// scheduled: a daemon that idles forever because the file is
	// misnamed is the silent failure, and one that says where it looked
	// is not.
	path := o.schedules
	named := path != ""
	if !named {
		path = filepath.Join(home, schedulesName)
	}
	cfg, err := scheduler.Read(path)
	if err != nil {
		if !named && errors.Is(err, fs.ErrNotExist) {
			fmt.Fprintf(stderr, "no %s in %s, so nothing is scheduled on this machine: write one there (internal/scheduler/README.md has the shape) or name one with --schedules\n", schedulesName, home)
			return 1
		}
		fmt.Fprintln(stderr, err)
		return 1
	}

	// Every definition loads now, so a schedule naming one that does not
	// is refused here rather than at seven tomorrow. The same loader
	// reads them again for each housekeeping pass, since the daemon
	// outlives its files' contents.
	load := func(path string) (*engine.Graph, error) {
		g, ok := loadDefinition(path, stderr)
		if !ok {
			return nil, fmt.Errorf("%s did not load", path)
		}
		return g, nil
	}
	definitions := make([]string, 0, len(cfg.Schedules))
	for _, s := range cfg.Schedules {
		if _, err := load(s.Definition); err != nil {
			fmt.Fprintf(stderr, "schedule %q: %v\n", s.Name, err)
			return 1
		}
		if err := checkRuntimePaths(s); err != nil {
			fmt.Fprintf(stderr, "schedule %q: %v\n", s.Name, err)
			return 1
		}
		definitions = append(definitions, s.Definition)
	}
	if cfg.Dreaming != nil {
		if err := checkRuntimePaths(scheduler.Schedule{Options: cfg.Dreaming.Options}); err != nil {
			fmt.Fprintf(stderr, "dreaming: %v\n", err)
			return 1
		}
		// The block's definition is the pass over the group it names, so
		// building it here is what loading a schedule's definition is: a
		// group the store would refuse is refused at startup rather than
		// at three tomorrow, and every morning after.
		if _, err := memory.Dreaming(cfg.Dreaming.Options.MemoryGroup); err != nil {
			fmt.Fprintf(stderr, "dreaming: %v\n", err)
			return 1
		}
	}

	checkpoints, err := engine.OpenSQLite(filepath.Join(home, checkpointsName))
	if err != nil {
		fmt.Fprintf(stderr, "opening the checkpoint store: %v\n", err)
		return 1
	}
	defer checkpoints.Close()

	spans, err := observability.OpenSQLiteRecorder(filepath.Join(home, spansName))
	if err != nil {
		fmt.Fprintf(stderr, "opening the span store: %v\n", err)
		return 1
	}
	defer spans.Close()

	housekeeping := &scheduler.Housekeeping{
		Checkpoints:   checkpoints,
		Spans:         spans,
		Definitions:   definitions,
		Load:          load,
		CheckpointTTL: cfg.CheckpointTTL,
		SpanTTL:       cfg.SpanTTL,
		Memory:        memorySweep(cfg, checkpoints),
		Log:           stdout,
	}
	jobs := []scheduler.Job{housekeeping.Job()}
	for _, s := range cfg.Schedules {
		jobs = append(jobs, scheduler.Job{Name: s.Name, Trigger: s.Trigger, Run: scheduledRun(home, s, stdout, stderr)})
	}
	// Dreaming goes last in line, so a dream due at the same moment as a
	// schedule consolidates what that run left rather than running ahead
	// of it.
	if cfg.Dreaming != nil {
		jobs = append(jobs, cfg.Dreaming.Job(dreamingRun(home, stdout, stderr)))
	}
	if o.queue != nil {
		jobs = o.queue.schedule(cfg, housekeeping)
		// Only now, since everything above can still refuse to start, and
		// a daemon about to exit should not have begun a job.
		o.queue.start(ctx)
	}

	fmt.Fprintf(stdout, "scheduling %d jobs from %s\n", len(jobs), path)
	fmt.Fprintf(stdout, "housekeeping keeps a failed run's checkpoints for %s and spans for %s\n", lifetime(cfg.CheckpointTTL), lifetime(cfg.SpanTTL))
	fmt.Fprintf(stdout, "state in %s\n", home)

	s := &scheduler.Scheduler{
		Jobs:      jobs,
		StatePath: filepath.Join(home, scheduleStateName),
		Log:       stdout,
	}
	if err := s.Run(ctx); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprintln(stdout, "stopped")
	return 0
}

// memorySweep is housekeeping's orphan run-branch sweep over the memory
// stores this machine's schedule names, or nil when it names none.
//
// A run branch is deleted by the completion that merges or discards it,
// and nothing deletes one whose completion never ran. A process killed
// mid-run, a dream that stopped where nothing could finish it, a thread
// whose checkpoints were later swept: each leaves one branch, forever,
// and Store.Runs had no caller outside its own tests. This is that
// caller. What may be deleted is decided by the store
// (Store.OrphanRunBranches) against the threads the checkpoint store
// still holds, so a branch belonging to anything that might still be
// resumed, rewound or retried is kept.
//
// The store is opened for the sweep and closed again, because one
// process holds its directory lock and this daemon deliberately never
// does: every job that uses memory opens it for its own duration, sharing
// it with any other that has it open, and this sweep is one more job. Each
// store is swept on its own, so one that will not open costs only its own
// branches.
func memorySweep(cfg *scheduler.Config, checkpoints engine.Checkpointer) func(context.Context, []string) ([]string, error) {
	seen := map[string]bool{}
	var dirs []string
	add := func(dir string) {
		if dir == "" || seen[dir] {
			return
		}
		seen[dir] = true
		dirs = append(dirs, dir)
	}
	for _, s := range cfg.Schedules {
		add(s.Options.MemoryDir)
	}
	if cfg.Dreaming != nil {
		add(cfg.Dreaming.Options.MemoryDir)
	}
	if len(dirs) == 0 {
		return nil
	}
	return func(ctx context.Context, threads []string) ([]string, error) {
		var swept []string
		var errs []error
		for _, dir := range dirs {
			branches, err := sweepStore(ctx, dir, threads, checkpoints)
			swept = append(swept, branches...)
			if err != nil {
				errs = append(errs, err)
			}
		}
		return swept, errors.Join(errs...)
	}
}

// sweepStore discards one store's orphan run branches. A branch that
// will not discard is reported and the rest still go, the way every
// other sweep here treats one failure.
//
// Another run may start while this sweeps, and its branch belongs to a
// thread that is not in threads. So the threads are read again after the
// branches were listed. A run saves its first checkpoint before it forks a
// branch, so any run whose branch was listed is in the second reading.
func sweepStore(ctx context.Context, dir string, threads []string, checkpoints engine.Checkpointer) ([]string, error) {
	store, err := memory.OpenShared(ctx, dir)
	if err != nil {
		return nil, fmt.Errorf("opening the memory store %s: %w", dir, err)
	}
	defer store.Close()

	listed, err := store.OrphanRunBranches(ctx, threads)
	if err != nil {
		return nil, fmt.Errorf("listing orphan run branches in %s: %w", dir, err)
	}
	if len(listed) == 0 {
		return nil, nil
	}
	started, err := checkpoints.Threads(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing threads, so no run branch in %s was swept: %w", dir, err)
	}
	orphans, err := store.OrphanRunBranches(ctx, slices.Concat(threads, started))
	if err != nil {
		return nil, fmt.Errorf("listing orphan run branches in %s: %w", dir, err)
	}
	var swept []string
	var errs []error
	for _, branch := range listed {
		if !slices.Contains(orphans, branch) {
			continue
		}
		if err := store.Discard(ctx, memory.Run{Branch: branch}); err != nil {
			errs = append(errs, fmt.Errorf("discarding %s in %s: %w", branch, dir, err))
			continue
		}
		swept = append(swept, branch)
	}
	return swept, errors.Join(errs...)
}

// checkRuntimePaths refuses a schedule whose runtime flags name a path
// that is not there: the permissions file, the models file, or the
// memory store's directory. "agent run" refuses each of those when it
// starts, and a scheduled run starts at seven tomorrow, so what it would
// refuse then is refused now. Each path is looked up the way the run
// will read it, so a relative one is relative to the daemon's working
// directory, not to the schedule file the way a relative definition is,
// and a refusal of one says so.
func checkRuntimePaths(s scheduler.Schedule) error {
	for _, p := range []struct {
		key, path string
		dir       bool
	}{
		{"permissions", s.Options.Rules, false},
		{"models", s.Options.Models, false},
		{"memory_dir", s.Options.MemoryDir, true},
	} {
		if p.path == "" {
			continue
		}
		info, err := os.Stat(p.path)
		where := lookedUpFrom(p.path)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return fmt.Errorf("%s %s: no such file or directory%s", p.key, p.path, where)
		case err != nil:
			return fmt.Errorf("%s %s: %w%s", p.key, p.path, err, where)
		case p.dir && !info.IsDir():
			return fmt.Errorf("%s %s: not a directory%s", p.key, p.path, where)
		case !p.dir && info.IsDir():
			return fmt.Errorf("%s %s: is a directory%s", p.key, p.path, where)
		}
	}
	return nil
}

// lookedUpFrom says where a relative runtime path was resolved, for a
// refusal: the daemon's working directory, which is not where a relative
// definition is resolved. Empty for an absolute path, which says where
// it was looked for itself.
func lookedUpFrom(path string) string {
	if filepath.IsAbs(path) {
		return ""
	}
	wd, err := os.Getwd()
	if err != nil {
		return " (a relative path is relative to the daemon's working directory, not to the schedule file)"
	}
	return fmt.Sprintf(" (relative to the daemon's working directory %s, not to the schedule file)", wd)
}

// scheduledRun is one schedule as a job: the run "agent run" makes of the
// same definition under the same flags, through the same function, with
// a fresh thread id each time. A parked run is not a failure: the graph
// did what it was asked and is waiting, and its own report on stdout says
// so and how to answer it. Every other non-zero exit is reported as the
// job failing. The scheduler's context is the run's parent, so a stop
// reaches a run in flight; the run's own interrupt handler, the one
// "agent run" installs, sits under it.
func scheduledRun(home string, s scheduler.Schedule, stdout, stderr io.Writer) func(context.Context) error {
	return func(ctx context.Context) error {
		switch code := runDefinition(ctx, scheduledOptions(home, s), stdout, stderr); code {
		case 0, exitParked:
			return nil
		default:
			return fmt.Errorf("agent run exited %d", code)
		}
	}
}

// scheduledOptions is the "agent run" invocation a schedule stands for:
// its definition, under this home, with its five runtime flags carried
// across field by field.
func scheduledOptions(home string, s scheduler.Schedule) runOptions {
	return runOptions{
		path:        s.Definition,
		home:        home,
		modelURL:    s.Options.ModelURL,
		rules:       s.Options.Rules,
		models:      s.Options.Models,
		memoryDir:   s.Options.MemoryDir,
		memoryGroup: s.Options.MemoryGroup,
	}
}

// lifetime renders a housekeeping lifetime for the startup report, where
// zero means never.
func lifetime(d time.Duration) string {
	if d == 0 {
		return "ever"
	}
	return d.String()
}
