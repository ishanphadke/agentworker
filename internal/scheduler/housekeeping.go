package scheduler

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// HousekeepingEvery is how often the built-in job runs. Every limit it
// enforces is measured in days, so an hour bounds how late any of them is
// applied by an hour, and costs one pass over the store's threads per
// graph.
const HousekeepingEvery = time.Hour

// SpanStore is what housekeeping needs of the span store: the age-based
// expiry observability.SQLiteRecorder implements.
type SpanStore interface {
	Expire(ctx context.Context, before time.Time) (int, error)
}

// Housekeeping is the engine's own periodic work, which had nothing to run
// it until there was a scheduler. It is the first job in line: due at
// once on a first start, so nothing runs before the store has been
// swept, and ahead of any schedule due at the same moment. It is not
// ahead of every schedule: on a restart it is due an hour after its last
// remembered pass, and a schedule overdue in the meantime runs without
// waiting for it. Four sweeps.
//
// First, for each definition the machine schedules, engine.ExpireApprovals
// abandons the threads that graph parked past their approval expiry, and
// a pass over every thread applies that graph's retention policy through
// engine.Retain. The approval sweep goes first within a graph so a thread
// abandoned this pass is retained under its graph's failure policy in the
// same pass rather than an hour later. Both are graph-aware by
// fingerprint: a thread another graph ran is left to that graph, and a
// graph this machine does not schedule is never in hand here, so its
// threads wait as the engine's docs say they do. Definitions are loaded
// afresh on every run rather than once at startup, since a daemon outlives
// its files' contents and a stale graph would leave the edited one's new
// threads unswept without a word.
//
// Then engine.ExpireFailures deletes the checkpoints of failed runs
// CheckpointTTL old or older. That sweep is not graph-aware: it empties
// every failed thread in the store that old, whichever graph ran it and
// whether or not this machine schedules that graph, and it does not read
// the graph's retention policy, so on_failure: keep_all keeps a failure
// until CheckpointTTL rather than for good, and only a CheckpointTTL of
// never keeps one for good. Age is a fact about the store and whoever
// runs the store sets the lifetime, which is the argument ExpireFailures
// makes for itself. A thread abandoned this pass is stamped with this
// pass's time, so it cannot be past its lifetime yet whichever order the
// two ran in; expiry comes second because it is the sweep that cannot be
// taken back.
//
// Then Memory discards the memory run branches no thread in the store
// claims. A run branch is deleted by the completion that merges or
// discards it, and nothing deletes one whose completion never ran: a
// process killed mid-run, a dream that failed before its branch was
// settled, a thread whose checkpoints have since been swept away. One
// per such run, forever, until something sweeps them. The thread list
// handed over is the one read at the top of this pass, before anything
// here deleted a checkpoint, so a thread emptied by this pass's own
// expiry still claims its branch and that branch waits for the next
// pass rather than going with the run it belonged to.
//
// Last, the span store expires spans older than SpanTTL. Each of the
// age-based sweeps is skipped when its lifetime is zero, which is how a
// lifetime says never.
//
// A sweep that fails is reported and the rest still run, since each is
// worth doing on its own, and the run reports all of them together at
// the end.
type Housekeeping struct {
	Checkpoints engine.Checkpointer

	// Spans is the span store, or nil when there is none to expire.
	Spans SpanStore

	// Definitions are the paths of the graphs the machine schedules, and
	// Load reads one, the way the CLI reads a definition it is about to
	// run.
	Definitions []string
	Load        func(path string) (*engine.Graph, error)

	CheckpointTTL time.Duration
	SpanTTL       time.Duration

	// Memory discards the memory run branches whose thread is not among
	// the ids it is given, and returns the branches it deleted. Nil is a
	// machine that schedules nothing using memory, which is the state of
	// every schedule.yaml with no memory_dir in it.
	//
	// It is a function rather than a store because one process holds the
	// memory store's directory lock and this daemon deliberately never
	// does: every job that uses memory opens the store for its own
	// duration, and this sweep is one more job. The composition root
	// supplies one that opens, sweeps and closes.
	Memory func(ctx context.Context, threads []string) ([]string, error)

	// Now is the clock, replaceable in tests. Nil means time.Now.
	Now func() time.Time

	// Log receives one line per thing changed. Nil discards. Quiet when
	// nothing was.
	Log io.Writer
}

// Job is the housekeeping as the scheduler runs it.
func (h *Housekeeping) Job() Job {
	return Job{Name: HousekeepingJob, Trigger: Interval{Every: HousekeepingEvery}, Run: h.Run}
}

// Run performs the three sweeps once.
func (h *Housekeeping) Run(ctx context.Context) error {
	now := h.now()
	var errs []error

	threads, err := h.Checkpoints.Threads(ctx)
	knowThreads := err == nil
	if err != nil {
		errs = append(errs, fmt.Errorf("listing threads, so no graph-aware sweep ran: %w", err))
	} else {
		for _, path := range h.Definitions {
			g, err := h.Load(path)
			if err != nil {
				errs = append(errs, fmt.Errorf("%s did not load, so its threads were left alone: %w", path, err))
				continue
			}
			if err := h.sweepGraph(ctx, g, threads, now); err != nil {
				errs = append(errs, err)
			}
		}
	}

	if h.CheckpointTTL > 0 {
		expired, err := engine.ExpireFailures(ctx, h.Checkpoints, now, h.CheckpointTTL)
		if err != nil {
			errs = append(errs, fmt.Errorf("expiring failed runs: %w", err))
		} else if len(expired) > 0 {
			h.logf("deleted the checkpoints of %d failed threads older than %v: %s", len(expired), h.CheckpointTTL, strings.Join(expired, ", "))
		}
	}

	if h.Memory != nil && knowThreads {
		// Only with the thread list this pass read: without it there is
		// nothing to tell an orphan from a live run's branch, and a
		// sweep that guessed would delete the only copy of what a
		// running thread has written.
		swept, err := h.Memory(ctx, threads)
		if err != nil {
			errs = append(errs, fmt.Errorf("sweeping orphan memory run branches: %w", err))
		}
		if len(swept) > 0 {
			h.logf("discarded %d memory run branches no thread claims: %s", len(swept), strings.Join(swept, ", "))
		}
	}

	if h.Spans != nil && h.SpanTTL > 0 {
		n, err := h.Spans.Expire(ctx, now.Add(-h.SpanTTL))
		if err != nil {
			errs = append(errs, fmt.Errorf("expiring spans: %w", err))
		} else if n > 0 {
			h.logf("deleted %d spans older than %v", n, h.SpanTTL)
		}
	}

	return errors.Join(errs...)
}

// sweepGraph runs the two graph-aware sweeps under one graph: the
// approval expiry, then retention across every thread. Retain is given
// each thread's newest status as this pass read it and judges the rest
// itself, including whose thread it is.
func (h *Housekeeping) sweepGraph(ctx context.Context, g *engine.Graph, threads []string, now time.Time) error {
	var errs []error

	expired, err := engine.ExpireApprovals(ctx, h.Checkpoints, g, now)
	if err != nil {
		errs = append(errs, fmt.Errorf("expiring approvals under %q: %w", g.Name, err))
	} else if len(expired) > 0 {
		h.logf("abandoned parked threads of %q past their approval expiry: %s", g.Name, strings.Join(expired, ", "))
	}

	pruned, touched := 0, 0
	for _, id := range threads {
		latest, err := h.Checkpoints.Latest(ctx, id)
		if err != nil {
			if errors.Is(err, engine.ErrNoCheckpoint) {
				continue
			}
			errs = append(errs, fmt.Errorf("reading thread %s: %w", id, err))
			continue
		}
		n, err := engine.Retain(ctx, h.Checkpoints, g, id, latest.Status)
		if err != nil {
			errs = append(errs, fmt.Errorf("retaining thread %s under %q: %w", id, g.Name, err))
			continue
		}
		if n > 0 {
			pruned += n
			touched++
		}
	}
	if pruned > 0 {
		h.logf("pruned %d checkpoints from %d finished threads of %q under its retention policy", pruned, touched, g.Name)
	}

	return errors.Join(errs...)
}

func (h *Housekeeping) now() time.Time {
	if h.Now != nil {
		return h.Now()
	}
	return time.Now()
}

func (h *Housekeeping) logf(format string, args ...any) {
	if h.Log == nil {
		return
	}
	fmt.Fprintf(h.Log, "%s: %s\n", HousekeepingJob, fmt.Sprintf(format, args...))
}
