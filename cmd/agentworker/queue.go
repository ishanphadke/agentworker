package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/jobs"
	"github.com/ishanphadke/agentworker/internal/scheduler"
	"github.com/ishanphadke/agentworker/internal/server"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// jobsName is the daemon's saved queue under the home directory.
const jobsName = "jobs.db"

// The kinds of job the daemon saves, each with its payload. A run and a
// dream carry a server.RunRequest, a resume a server.ResumeRequest, and
// housekeeping nothing: it does whatever schedule.yaml says when it runs.
const (
	kindRun          = "run"
	kindResume       = "resume"
	kindDream        = "dream"
	kindHousekeeping = "housekeeping"
)

// maxStarts is how many times a job may be started without finishing
// before a person is asked. A job that takes the daemon down with it would
// otherwise do so on every start.
const maxStarts = 3

// lane is a share of the queue with workers of its own, so that nothing in
// one waits for anything in another.
type lane struct {
	of      []jobs.Priority
	workers int
}

// lanes keeps a person from waiting for the machine's own work. What a
// person asked for or answered gets several workers, since a booking they
// approved can take minutes and the next question should not wait for it.
// The background gets one: nobody is watching it, and more would only slow
// the conversations, which share a model with it.
var lanes = []lane{
	{of: []jobs.Priority{jobs.Chat, jobs.Approved}, workers: conversations},
	{of: []jobs.Priority{jobs.Scheduled, jobs.Tidy}, workers: 1},
}

// conversations is how many jobs a person asked for run at once.
const conversations = 4

// queuePoll is how often an idle worker looks for work it was not told of,
// which is what "agentworker jobs continue" leaves from its own process.
const queuePoll = 2 * time.Second

// workQueue runs the daemon's jobs, several at a time (see lanes). Jobs
// running together share what the process can only open once, which is a
// memory store (memory.OpenShared), and have everything else to
// themselves: their own handles on the databases, their own tool servers,
// and a thread each, since the store holds one unfinished job per thread.
//
// What it runs is what the commands run. A job is "agent run" or "agent
// resume" of its payload through runDefinition and resumeDefinition, and
// there is nothing here that runs a graph on its own terms.
type workQueue struct {
	*jobs.Store
	home           string
	checkpoints    engine.Checkpointer
	events         *broker
	stdout, stderr io.Writer

	// housekeeping is the hourly sweep, set by schedule before start.
	housekeeping func(context.Context) error

	// done is closed when every worker has returned, or when it is known
	// that none will start. started is read and written only by whoever
	// starts the queue.
	done    chan struct{}
	started bool
}

var _ server.Queue = (*workQueue)(nil)

func newWorkQueue(home string, store *jobs.Store, checkpoints engine.Checkpointer, events *broker, stdout, stderr io.Writer) *workQueue {
	return &workQueue{
		Store: store, home: home, checkpoints: checkpoints, events: events, stdout: stdout, stderr: stderr,
		done: make(chan struct{}),
	}
}

// SubmitRun saves a run. The thread is named here, the way runDefinition
// names one, so the client learns it before the run starts. A definition
// that does not load gets no thread and is saved all the same, for
// runDefinition to refuse in its own words.
func (q *workQueue) SubmitRun(ctx context.Context, r server.RunRequest) (jobs.Job, error) {
	return q.submitRun(ctx, r, "", jobs.Chat)
}

func (q *workQueue) submitRun(ctx context.Context, r server.RunRequest, source string, p jobs.Priority) (jobs.Job, error) {
	for _, path := range []*string{&r.Definition, &r.Permissions, &r.Models, &r.MemoryDir} {
		if err := makeAbsolute(path); err != nil {
			return jobs.Job{}, err
		}
	}
	if r.Thread == "" {
		if g, ok := loadDefinition(r.Definition, io.Discard); ok {
			id, err := newThreadID(g.Name)
			if err != nil {
				return jobs.Job{}, err
			}
			r.Thread = id
		}
	} else if _, err := q.checkpoints.Latest(ctx, r.Thread); err == nil {
		// Refused now rather than when it runs. After a crash, a thread
		// with checkpoints is how the queue knows a job had begun, and it
		// must not take another run's for this one's.
		return jobs.Job{}, fmt.Errorf("thread %q already ran, and starting it again would bury it: use a different thread (it %w)", r.Thread, jobs.ErrBusy)
	} else if !errors.Is(err, engine.ErrNoCheckpoint) {
		return jobs.Job{}, fmt.Errorf("reading thread %q: %w", r.Thread, err)
	}
	return q.submit(ctx, jobs.Spec{Thread: r.Thread, Kind: kindRun, Source: source, Priority: p, Definition: r.Definition}, r)
}

// SubmitResume saves an answer. One given against no checkpoint is pinned
// to the thread's newest now, since that is the question the person was
// looking at, and by the time the job runs the thread may be asking
// another.
func (q *workQueue) SubmitResume(ctx context.Context, thread string, r server.ResumeRequest) (jobs.Job, error) {
	if err := makeAbsolute(&r.Definition); err != nil {
		return jobs.Job{}, err
	}
	for _, path := range []*string{r.Permissions, r.Models, r.MemoryDir} {
		if path == nil {
			continue
		}
		if err := makeAbsolute(path); err != nil {
			return jobs.Job{}, err
		}
	}
	if r.At == nil {
		latest, err := q.checkpoints.Latest(ctx, thread)
		switch {
		case err == nil:
			r.At = &latest.Seq
		case !errors.Is(err, engine.ErrNoCheckpoint):
			return jobs.Job{}, fmt.Errorf("reading thread %q: %w", thread, err)
		}
	}
	return q.submit(ctx, jobs.Spec{Thread: thread, Kind: kindResume, Priority: jobs.Approved, Definition: r.Definition}, r)
}

func (q *workQueue) submit(ctx context.Context, spec jobs.Spec, payload any) (jobs.Job, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return jobs.Job{}, fmt.Errorf("saving a job: %w", err)
	}
	spec.Payload = data
	return q.Store.Submit(ctx, spec)
}

// makeAbsolute resolves a path now, against the directory this daemon runs
// in. The one that runs the job may be another, started somewhere else.
func makeAbsolute(path *string) error {
	if *path == "" {
		return nil
	}
	abs, err := filepath.Abs(*path)
	if err != nil {
		return fmt.Errorf("resolving %s: %w", *path, err)
	}
	*path = abs
	return nil
}

// Wait is the store's, ended by the daemon's stop as well: a job still
// waiting its turn then will not run until the next start.
func (q *workQueue) Wait(ctx context.Context, id int64) (jobs.Job, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-q.done:
			cancel()
		case <-ctx.Done():
		}
	}()
	return q.Store.Wait(ctx, id)
}

// Answer settles an interrupted job, and ends the thread of an abandoned
// one so that it does not say running for good.
func (q *workQueue) Answer(ctx context.Context, id int64, a jobs.Action) (jobs.Job, error) {
	return answerJob(ctx, q.Store, q.checkpoints, id, a)
}

func answerJob(ctx context.Context, store *jobs.Store, checkpoints engine.Checkpointer, id int64, a jobs.Action) (jobs.Job, error) {
	j, err := store.Answer(ctx, id, a)
	if err != nil {
		return j, err
	}
	if a == jobs.Abandon && j.Thread != "" {
		if err := engine.Cancel(ctx, checkpoints, j.Thread); err != nil {
			return j, fmt.Errorf("job %d is abandoned, but its thread %s could not be marked cancelled: %w", id, j.Thread, err)
		}
	}
	return j, nil
}

// schedule turns the machine's schedule into jobs that save their firings
// here. Housekeeping is saved first and shares the schedules' priority and
// their one worker, so it still goes ahead of one due at the same moment;
// dreaming goes behind them all.
func (q *workQueue) schedule(cfg *scheduler.Config, h *scheduler.Housekeeping) []scheduler.Job {
	ttl := cfg.CheckpointTTL
	q.housekeeping = func(ctx context.Context) error {
		err := h.Run(ctx)
		if ttl <= 0 {
			return err
		}
		n, expireErr := q.Expire(ctx, time.Now().Add(-ttl))
		if n > 0 {
			fmt.Fprintf(q.stdout, "%s: deleted %d finished jobs older than %v\n", scheduler.HousekeepingJob, n, ttl)
		}
		return errors.Join(err, expireErr)
	}

	out := []scheduler.Job{{
		Name: scheduler.HousekeepingJob, Trigger: h.Job().Trigger,
		Submit: queued(func(ctx context.Context) (jobs.Job, error) {
			return q.submit(ctx, jobs.Spec{Kind: kindHousekeeping, Source: scheduler.HousekeepingJob, Priority: jobs.Scheduled}, struct{}{})
		}),
	}}
	for _, s := range cfg.Schedules {
		out = append(out, scheduler.Job{Name: s.Name, Trigger: s.Trigger,
			Submit: queued(func(ctx context.Context) (jobs.Job, error) {
				return q.submitRun(ctx, requestOf(s.Definition, s.Options), s.Name, jobs.Scheduled)
			}),
		})
	}
	if cfg.Dreaming != nil {
		out = append(out, scheduler.Job{Name: scheduler.DreamingJob, Trigger: cfg.Dreaming.Trigger,
			Submit: queued(func(ctx context.Context) (jobs.Job, error) {
				r := requestOf("", cfg.Dreaming.Options)
				for _, path := range []*string{&r.Permissions, &r.Models, &r.MemoryDir} {
					if err := makeAbsolute(path); err != nil {
						return jobs.Job{}, err
					}
				}
				return q.submit(ctx, jobs.Spec{Kind: kindDream, Source: scheduler.DreamingJob, Priority: jobs.Tidy}, r)
			}),
		})
	}
	return out
}

// queued is a firing handed to the queue. A schedule whose last firing is
// still in line gets no second one, as one still running never did.
func queued(submit func(context.Context) (jobs.Job, error)) func(context.Context) (string, error) {
	return func(ctx context.Context) (string, error) {
		j, err := submit(ctx)
		if errors.Is(err, jobs.ErrBusy) {
			return "skipped, " + err.Error(), nil
		}
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("queued as job %d", j.ID), nil
	}
}

// requestOf is a schedule's run as the API would be asked for it.
func requestOf(definition string, o scheduler.RunOptions) server.RunRequest {
	return server.RunRequest{
		Definition:  definition,
		ModelURL:    o.ModelURL,
		Permissions: o.Rules,
		Models:      o.Models,
		MemoryDir:   o.MemoryDir,
		MemoryGroup: o.MemoryGroup,
	}
}

// runOptionsOf is the "agent run" invocation a request stands for.
func (q *workQueue) runOptionsOf(r server.RunRequest) runOptions {
	return runOptions{
		path:        r.Definition,
		home:        q.home,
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
		live:        q.events.live(r.Thread),
	}
}

// resumeOptionsOf is the "agent resume" invocation a request stands for.
// A key present in the body is a flag passed, and one absent is a flag
// left out, which is what resolveOptions needs to tell an override from an
// inheritance. The names are the ones runtimeFlags keys on.
func (q *workQueue) resumeOptionsOf(thread string, r server.ResumeRequest) resumeOptions {
	o := resumeOptions{
		path:   r.Definition,
		thread: thread,
		route:  r.Route,
		home:   q.home,
		at:     -1,
		set:    r.Set,
		grant:  r.Grant,
		given:  map[string]bool{},
		live:   q.events.live(thread),
	}
	if r.At != nil {
		o.at, o.atGiven = *r.At, true
	}
	override := func(name string, v *string, dst *string) {
		if v != nil {
			o.given[name] = true
			*dst = *v
		}
	}
	override("--model-url", r.ModelURL, &o.cli.ModelURL)
	override("--permissions", r.Permissions, &o.cli.Rules)
	override("--models", r.Models, &o.cli.Models)
	override("--memory-dir", r.MemoryDir, &o.cli.MemoryDir)
	override("--memory-group", r.MemoryGroup, &o.cli.MemoryGroup)
	return o
}

// start recovers what the last daemon left running and begins working
// through the queue, until ctx ends.
func (q *workQueue) start(ctx context.Context) {
	q.started = true
	go func() {
		defer close(q.done)
		if err := q.recover(ctx); err != nil {
			fmt.Fprintf(q.stderr, "recovering interrupted jobs: %v\n", err)
		}
		var workers sync.WaitGroup
		for _, l := range lanes {
			for range l.workers {
				workers.Go(func() { q.work(ctx, l.of) })
			}
		}
		workers.Wait()
	}()
}

// startNone settles a queue whose scheduler refused to start, so that a
// client waiting on a job is answered instead of holding up the exit.
func (q *workQueue) startNone() {
	if !q.started {
		close(q.done)
	}
}

// stopped waits for the workers to return, and reports whether they did
// before ctx ended.
func (q *workQueue) stopped(ctx context.Context) bool {
	select {
	case <-q.done:
		return true
	case <-ctx.Done():
		return false
	}
}

// recover settles every job a daemon that died left marked running. One
// daemon holds a home (see daemonHolderName), so nothing is running them.
//
// A job goes back in line unless a tool call may have been in progress. A
// call is noted before it is made, and settled by the checkpoint that
// holds its result, so a note past the thread's newest checkpoint is a
// call that may or may not have happened. Only a person can find out.
func (q *workQueue) recover(ctx context.Context) error {
	left, err := q.List(ctx, jobs.Filter{Statuses: []jobs.Status{jobs.Running}})
	if err != nil {
		return err
	}
	var errs []error
	for _, j := range left {
		reason, err := q.doubt(ctx, j)
		if err != nil {
			// Not knowing is the same as knowing it might have happened.
			errs = append(errs, err)
			reason = fmt.Sprintf("the daemon stopped during this job, and what it had done could not be read: %v", err)
		}
		if reason != "" {
			errs = append(errs, q.Interrupt(ctx, j.ID, reason))
			q.logf("%s: interrupted: %s", label(j), reason)
			q.logf("%s: answer with: agentworker jobs continue %d, or: agentworker jobs abandon %d", label(j), j.ID, j.ID)
			continue
		}
		errs = append(errs, q.Requeue(ctx, j.ID))
		q.logf("%s: the daemon stopped during it, so it is back in line", label(j))
	}
	return errors.Join(errs...)
}

// doubt says why a job cannot simply go on, or nothing when it can.
func (q *workQueue) doubt(ctx context.Context, j jobs.Job) (string, error) {
	if j.Thread != "" {
		seq := -1
		latest, err := q.checkpoints.Latest(ctx, j.Thread)
		switch {
		case err == nil:
			seq = latest.Seq
		case !errors.Is(err, engine.ErrNoCheckpoint):
			return "", err
		}
		notes, err := q.Unsettled(ctx, j.Thread, seq)
		if err != nil {
			return "", err
		}
		if len(notes) > 0 {
			calls := make([]string, len(notes))
			for i, n := range notes {
				calls[i] = fmt.Sprintf("%s(%s) at %s", n.Tool, n.Surface, n.Time.Format(time.DateTime))
			}
			return fmt.Sprintf("the daemon stopped around these calls, and they may already have happened: %s. Check before continuing, which makes them again", strings.Join(calls, "; ")), nil
		}
	}
	if j.Attempts >= maxStarts {
		return fmt.Sprintf("it has been started %d times and the daemon stopped each time, so it may be what stops it", j.Attempts), nil
	}
	return "", nil
}

// work is one worker: it runs jobs of the given priorities until ctx ends.
// The one in flight is given ctx and ends however it ends, and none is
// started after.
func (q *workQueue) work(ctx context.Context, of []jobs.Priority) {
	for ctx.Err() == nil {
		changed := q.Changed()
		j, ok, err := q.Claim(ctx, of...)
		if err != nil && ctx.Err() == nil {
			q.logf("the queue could not be read, trying again: %v", err)
		}
		if ok {
			q.run(ctx, j)
			continue
		}
		timer := time.NewTimer(queuePoll)
		select {
		case <-ctx.Done():
		case <-timer.C:
		case <-changed:
			// A store that is failing also announces nothing, so this
			// cannot spin on an error.
		}
		timer.Stop()
	}
}

// run carries out one job and records how it ended.
func (q *workQueue) run(ctx context.Context, j jobs.Job) {
	q.logf("%s: running", label(j))
	var stdout, stderr strings.Builder
	exit := q.do(ctx, j, &stdout, &stderr)

	r := jobs.Result{Exit: exit, Stdout: stdout.String(), Stderr: stderr.String()}
	switch {
	case exit == 0:
		r.Status = jobs.Done
	case exit == exitParked:
		r.Status = jobs.Parked
	case ctx.Err() != nil:
		r.Status = jobs.Cancelled
	default:
		r.Status = jobs.Failed
	}
	if err := q.Finish(context.WithoutCancel(ctx), j.ID, r); err != nil {
		q.logf("%s: could not record that it is %s, so a restart will look at it again: %v", label(j), r.Status, err)
	}
	if exit == 0 || exit == exitParked {
		q.logf("%s: %s", label(j), r.Status)
	} else {
		q.logf("%s: %s: exited %d", label(j), r.Status, exit)
	}
}

// do is the job itself. A scheduled job prints on the daemon's own output
// as well as into its record, as it did when the scheduler ran it.
func (q *workQueue) do(ctx context.Context, j jobs.Job, out, errs io.Writer) (exit int) {
	if j.Source != "" {
		out, errs = io.MultiWriter(out, q.stdout), io.MultiWriter(errs, q.stderr)
	}
	// A panic in a handler was the HTTP server's to catch while requests
	// ran the work. One bad job must not take the rest of the queue along.
	defer func() {
		if p := recover(); p != nil {
			fmt.Fprintf(errs, "the job panicked: %v\n", p)
			fmt.Fprintf(q.stderr, "%s panicked: %v\n%s", label(j), p, debug.Stack())
			exit = 1
		}
	}()

	refuse := func(err error) int {
		fmt.Fprintln(errs, err)
		return 1
	}
	switch j.Kind {
	case kindHousekeeping:
		if q.housekeeping == nil {
			return refuse(errors.New("this daemon has no housekeeping to run"))
		}
		if err := q.housekeeping(ctx); err != nil {
			return refuse(err)
		}
		return 0

	case kindDream:
		var r server.RunRequest
		if err := json.Unmarshal(j.Payload, &r); err != nil {
			return refuse(fmt.Errorf("reading the job: %w", err))
		}
		// A dream interrupted is a dream begun again. All it writes is a
		// memory branch, which is merged only when it succeeds.
		o := q.runOptionsOf(r)
		o.live = live{}
		return runDreaming(ctx, o, out, errs)

	case kindRun, kindResume:
		ctx = tools.WithNotebook(ctx, notebook{q.Store})
		return publishing(q.events, j.Thread, errs, func(errs io.Writer) int {
			return q.drive(ctx, j, out, errs)
		})

	default:
		return refuse(fmt.Errorf("this build does not know how to run a %q job", j.Kind))
	}
}

// drive runs or resumes the job's thread. A job started before is
// continued from wherever its thread got to, which may be nowhere.
func (q *workQueue) drive(ctx context.Context, j jobs.Job, out, errs io.Writer) int {
	var latest *engine.Checkpoint
	if j.Attempts > 1 && j.Thread != "" {
		var err error
		latest, err = q.checkpoints.Latest(ctx, j.Thread)
		if err != nil && !errors.Is(err, engine.ErrNoCheckpoint) {
			fmt.Fprintf(errs, "reading thread %q: %v\n", j.Thread, err)
			return 1
		}
	}

	if j.Kind == kindRun {
		var r server.RunRequest
		if err := json.Unmarshal(j.Payload, &r); err != nil {
			fmt.Fprintf(errs, "reading the job: %v\n", err)
			return 1
		}
		o := q.runOptionsOf(r)
		if latest == nil {
			return runDefinition(ctx, o, out, errs)
		}
		return resumeDefinition(ctx, resumeOptions{
			path: o.path, home: q.home, thread: j.Thread, at: -1, live: o.live,
			after: &deadRun{invoked: &o},
		}, out, errs)
	}

	var r server.ResumeRequest
	if err := json.Unmarshal(j.Payload, &r); err != nil {
		fmt.Fprintf(errs, "reading the job: %v\n", err)
		return 1
	}
	o := q.resumeOptionsOf(j.Thread, r)
	// Still parked on the question this answers, so the answer never
	// landed. Past it, the answer is in the checkpoint already.
	if latest != nil && !(latest.Status == engine.StatusAwaitingApproval && r.At != nil && latest.Seq == *r.At) {
		o.after, o.grant, o.set = &deadRun{}, false, nil
	}
	return resumeDefinition(ctx, o, out, errs)
}

// notebook saves the tool layer's notes in the queue's own database.
type notebook struct{ store *jobs.Store }

func (n notebook) SaveNote(ctx context.Context, note tools.Note) error {
	return n.store.SaveNote(ctx, jobs.Note{Thread: note.Thread, Node: note.Node, Tool: note.Tool, Surface: note.Surface, Step: note.Step})
}

// label names a job in the daemon's log: the schedule it came from, or its
// number and thread.
func label(j jobs.Job) string {
	switch {
	case j.Source != "":
		return "job " + j.Source
	case j.Thread != "":
		return fmt.Sprintf("job %d (thread %s)", j.ID, j.Thread)
	default:
		return fmt.Sprintf("job %d", j.ID)
	}
}

func (q *workQueue) logf(format string, args ...any) {
	fmt.Fprintf(q.stdout, "%s %s\n", time.Now().Format(time.RFC3339), fmt.Sprintf(format, args...))
}
