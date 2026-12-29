// Package scheduler runs jobs on a schedule in one process: the engine's
// own housekeeping first, then whatever the machine's schedule.yaml names,
// each of those a run of an agent definition through the same function
// the CLI runs one with. README.md holds the design; cmd/agentworker does
// the wiring.
//
// One process holds the memory store's lock, and the scheduler is that
// process, which is why jobs run one at a time: a run that configures
// memory opens the store for its duration, and a second run alongside it
// would be a second handle on a directory embedded Dolt locks exclusively.
// The daemon has a queue and hands its due jobs to that (see Job.Submit).
package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"
)

// WakeEvery bounds how long the scheduler sleeps in one stretch. A timer
// armed for the whole gap to the next firing is the wrong tool on a
// laptop: the monotonic clock a Go timer counts does not run while the
// machine sleeps, so a job due at seven on a machine that slept from
// eleven to nine would fire at five in the afternoon. Sleeping no longer
// than this and reading the wall clock after each stretch notices a wake
// within a minute, at the cost of a tick a minute that finds nothing due.
const WakeEvery = time.Minute

// Trigger says when a job fires.
type Trigger interface {
	// Next returns the first firing strictly after t.
	Next(t time.Time) time.Time

	// First returns when a job with no recorded firing fires, given the
	// time it was scheduled. An interval fires at once, since "every
	// hour" starting now means now. A cron expression names moments and
	// fires at the next one, since nothing was missed before the job
	// existed.
	First(now time.Time) time.Time

	// String renders the trigger the way schedule.yaml wrote it, for the
	// log.
	String() string
}

// Interval fires every Every, counted from the previous firing.
type Interval struct {
	Every time.Duration
}

func (i Interval) Next(t time.Time) time.Time    { return t.Add(i.Every) }
func (i Interval) First(now time.Time) time.Time { return now }
func (i Interval) String() string                { return "every " + i.Every.String() }

// Job is one named unit of work and when it fires. Run is given a context
// that ends when the scheduler is stopped, and whatever it returns is
// logged and does not stop the scheduler: one job failing is not a reason
// to stop running the others.
//
// Submit is Run for a job something else will do: it hands the firing
// over, returns what to say of it, and does not wait. A job sets exactly
// one of the two.
type Job struct {
	Name    string
	Trigger Trigger
	Run     func(ctx context.Context) error
	Submit  func(ctx context.Context) (string, error)
}

// Scheduler ticks over its jobs in order, running each when it is due,
// and remembers when each last fired so a restart knows what is overdue.
//
// What it remembers is the firing, not the outcome: a job is recorded the
// moment it starts, so a job whose run took the process down is not fired
// again on every restart. What it does about a missed firing is to run
// the job once, now, and count from there: a job due every hour whose
// machine slept for five runs once when it wakes, not five times, and a
// job due at seven that was missed runs when the scheduler next starts
// and then at seven tomorrow. Anything more, such as skipping instead or
// catching up in full, is a policy this version does not have.
type Scheduler struct {
	// Jobs run in this order whenever more than one is due at once, which
	// is how housekeeping runs ahead of a schedule due at the same moment.
	Jobs []Job

	// StatePath is the file that remembers each job's last firing across
	// restarts. Empty keeps the memory in the process, which is what a
	// test wants and a daemon does not.
	StatePath string

	// Now is the clock, replaceable in tests. Nil means time.Now.
	Now func() time.Time

	// Log receives one line per firing and per outcome. Nil discards.
	Log io.Writer

	lastRun map[string]time.Time
	due     map[string]time.Time

	// wake bounds one stretch of sleep. Zero is WakeEvery; a test sets it
	// short so a wake it stages by moving the clock is noticed within
	// the test's patience.
	wake time.Duration
}

// Run ticks until ctx ends, and returns nil when it does: stopping is not a
// failure. The error it returns is for a scheduler that cannot start at
// all, which is a set of jobs it cannot run or a state file it cannot
// read.
func (s *Scheduler) Run(ctx context.Context) error {
	if err := s.start(); err != nil {
		return err
	}
	for {
		if ctx.Err() != nil {
			return nil
		}
		next := s.tick(ctx)
		if err := s.wait(ctx, next); err != nil {
			return nil
		}
	}
}

// start checks the jobs, loads what was remembered and works out when
// each job is first due. It is where a job with no history takes its
// trigger's First, and one with a history takes Next of it, which for a
// firing missed while the scheduler was down is a time already past.
func (s *Scheduler) start() error {
	if len(s.Jobs) == 0 {
		return errors.New("nothing to schedule")
	}
	names := make(map[string]bool, len(s.Jobs))
	for _, j := range s.Jobs {
		switch {
		case j.Name == "":
			return errors.New("a job has no name")
		case names[j.Name]:
			return fmt.Errorf("two jobs are named %q", j.Name)
		case j.Trigger == nil:
			return fmt.Errorf("job %q has no trigger", j.Name)
		case j.Run == nil && j.Submit == nil:
			return fmt.Errorf("job %q has nothing to run", j.Name)
		case j.Run != nil && j.Submit != nil:
			return fmt.Errorf("job %q both runs and submits, and a firing does one", j.Name)
		}
		names[j.Name] = true
	}

	remembered, err := loadState(s.StatePath)
	if err != nil {
		return err
	}
	now := s.now()
	// Only the jobs in hand are carried forward, so a job removed from
	// the schedule does not linger in the file as a firing nothing can
	// act on.
	s.lastRun = make(map[string]time.Time, len(s.Jobs))
	s.due = make(map[string]time.Time, len(s.Jobs))
	for _, j := range s.Jobs {
		last, ok := remembered[j.Name]
		if !ok {
			s.due[j.Name] = j.Trigger.First(now)
			s.logf(now, "job %s: %s, first due %s", j.Name, j.Trigger, dueText(s.due[j.Name]))
			continue
		}
		s.lastRun[j.Name] = last
		s.due[j.Name] = j.Trigger.Next(last)
		if due := s.due[j.Name]; !due.IsZero() && !due.After(now) {
			s.logf(now, "job %s: %s, last ran %s and was due %s, so it runs once now", j.Name, j.Trigger, last.Format(time.RFC3339), due.Format(time.RFC3339))
			continue
		}
		s.logf(now, "job %s: %s, last ran %s, next due %s", j.Name, j.Trigger, last.Format(time.RFC3339), dueText(s.due[j.Name]))
	}
	return nil
}

// tick runs every job that is due, in order, and returns when the next
// one is. A job is due when its time is not after now, so one due at
// exactly now runs. Each firing moves the job's next due time past the
// firing before the job runs, which is what makes a due job run once: a
// job that takes longer than its interval is not owed the firings its own
// run covered, and is simply due again the moment it finishes.
//
// A stop, which is ctx ending, is looked for before each job: the job in
// flight was given ctx and ends however it ends, and no job after it is
// started, so one interrupt ends the process rather than every job that
// was due behind the one it reached. A job not started stays due, and a
// restart runs it.
//
// A job whose trigger names no next firing has the zero time as its due
// time, and the zero time is never rather than long past: the job is
// idle, said once in the log when the firing that led nowhere was
// recorded, and not due on every tick with a wait of nothing between.
func (s *Scheduler) tick(ctx context.Context) time.Time {
	now := s.now()
	for _, j := range s.Jobs {
		if due := s.due[j.Name]; due.IsZero() || due.After(now) {
			continue
		}
		if ctx.Err() != nil {
			s.logf(s.now(), "job %s: due, not started: stopping", j.Name)
			continue
		}
		fired := s.now()
		// Handed over before the firing is remembered, the reverse of what
		// a job run here does. That order protects against a run that takes
		// the process down each time, and a submitted job has not run yet;
		// a firing remembered and never handed over would just be lost.
		if j.Submit != nil {
			said, err := j.Submit(ctx)
			if err != nil {
				s.logf(fired, "job %s: could not be queued: %v", j.Name, err)
			} else {
				s.logf(fired, "job %s: %s, next due %s", j.Name, said, dueText(j.Trigger.Next(fired)))
			}
		}
		s.lastRun[j.Name] = fired
		s.due[j.Name] = j.Trigger.Next(fired)
		if err := saveState(s.StatePath, s.lastRun); err != nil {
			s.logf(fired, "job %s: could not remember this firing, so a restart may run it again: %v", j.Name, err)
		}
		if j.Submit != nil {
			continue
		}

		s.logf(fired, "job %s: running", j.Name)
		if err := j.Run(ctx); err != nil {
			s.logf(s.now(), "job %s: failed: %v", j.Name, err)
		} else {
			s.logf(s.now(), "job %s: done, next due %s", j.Name, dueText(s.due[j.Name]))
		}
	}

	var next time.Time
	for _, j := range s.Jobs {
		if d := s.due[j.Name]; !d.IsZero() && (next.IsZero() || d.Before(next)) {
			next = d
		}
	}
	return next
}

// dueText renders a due time for the log, where the zero time is never:
// the trigger named no next firing, which a cron expression does when no
// date it names lies within the years Cron.Next searches, and the job is
// idle.
func dueText(due time.Time) string {
	if due.IsZero() {
		return "never: its trigger names no next firing, so it is idle"
	}
	return due.Format(time.RFC3339)
}

// wait sleeps until next, until a stretch of WakeEvery has passed, or
// until ctx ends, whichever is first. A zero next is nothing due ever,
// and sleeps the stretch. Waking early is harmless: the loop ticks, finds
// nothing due, and waits again, which is what lets it read the clock a
// machine slept through.
func (s *Scheduler) wait(ctx context.Context, next time.Time) error {
	d := s.wakeEvery()
	if !next.IsZero() {
		if until := next.Sub(s.now()); until < d {
			d = until
		}
	}
	if d < 0 {
		d = 0
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (s *Scheduler) wakeEvery() time.Duration {
	if s.wake > 0 {
		return s.wake
	}
	return WakeEvery
}

// now reads the clock stripped of its monotonic reading. Every time the
// scheduler compares is built from one of these, and the monotonic
// reading time.Now carries does not run while the machine sleeps: an
// interval's next firing is the firing plus the interval, which Add
// carries the reading into and After then compares by, so a job due
// during a sleep was not due on the wake. Stripped, every comparison is
// between wall clocks, and so is the gap wait sleeps for.
func (s *Scheduler) now() time.Time {
	if s.Now != nil {
		return s.Now().Round(0)
	}
	return time.Now().Round(0)
}

func (s *Scheduler) logf(at time.Time, format string, args ...any) {
	if s.Log == nil {
		return
	}
	fmt.Fprintf(s.Log, "%s %s\n", at.Format(time.RFC3339), fmt.Sprintf(format, args...))
}

// loadState reads the firings a previous process remembered, keyed by job
// name. No file is the ordinary state of a machine that has not scheduled
// anything yet, and reads as nothing remembered. Empty means nothing is
// remembered anywhere.
func loadState(path string) (map[string]time.Time, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading %s: %w", path, err)
	}
	var runs map[string]time.Time
	if err := json.Unmarshal(data, &runs); err != nil {
		return nil, fmt.Errorf("%s does not parse: %w", path, err)
	}
	return runs, nil
}

// saveState writes the firings, whole, so the file always holds exactly
// the jobs in hand. 0o600 because the home it lives in is private.
func saveState(path string, runs map[string]time.Time) error {
	if path == "" {
		return nil
	}
	data, err := json.MarshalIndent(runs, "", "  ")
	if err != nil {
		return fmt.Errorf("encoding %s: %w", path, err)
	}
	if err := os.WriteFile(path, append(data, '\n'), 0o600); err != nil {
		return fmt.Errorf("writing %s: %w", path, err)
	}
	return nil
}
