package main

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/ishanphadke/agentworker/internal/memory"
)

// exitMemoryConflict is what "agent run" exits with when the graph
// succeeded but merging its memory into the group hit a conflict. The
// run's other outcomes already own 0, 1, 2 and exitParked, and a script
// watching for them must not read "your agent finished, but its beliefs
// need a person" as either a success or an ordinary failure.
const exitMemoryConflict = 4

// mergeRunMemory settles a successful run's memory: every run branch
// threadID created merges into its group, preserving the per-call
// commits for blame and revert. The branches come from RunsForThread
// rather than from anything remembered during the run, so completion
// also sweeps a branch left behind when an earlier invocation of this
// thread crashed partway through its own completion.
//
// The sweep is per-branch and sequential, with no cross-branch
// atomicity: a crash between branches leaves the rest in place for the
// next completion of this thread, and that replay is safe because Merge
// no-ops on a branch that is already gone. A run that used no memory
// tools forked no branch, so the sweep finds nothing and changes
// nothing.
//
// A *MergeConflictError means the group accumulated changes to the same
// keys while the run was underway. Nothing is clobbered and nothing is
// lost: the branch survives untouched, every other branch still
// completes, and the conflict is reported through stderr. The return is
// the exit code completion imposes on an otherwise successful run: 0
// when every branch merged, exitMemoryConflict when one conflicted, and
// 1 when a merge failed outright, since a broken store needs attention
// before a parked question does.
func mergeRunMemory(ctx context.Context, mem *memory.Store, threadID string, stderr io.Writer) int {
	if mem == nil {
		return 0
	}
	// The outcome is already decided, so completion survives a signal
	// that lands after it, the same way the engine saves a cancelled
	// checkpoint on a dead context.
	ctx = context.WithoutCancel(ctx)

	runs, err := mem.RunsForThread(ctx, threadID)
	if err != nil {
		fmt.Fprintf(stderr, "listing thread %s's memory branches failed, so none merged into group memory: %v\n", threadID, err)
		return 1
	}

	var conflicted, failed bool
	for _, run := range runs {
		err := mem.Merge(ctx, run)
		var conflict *memory.MergeConflictError
		switch {
		case err == nil:
		case errors.As(err, &conflict):
			// v1 conflict semantics: preserve the branch and report. The
			// approval inbox that would carry this as a question does not
			// exist yet (agentworker-kw8), and when it does, this arm is
			// the one edit: park the conflict there instead of printing
			// it.
			reportMergeConflict(stderr, threadID, conflict)
			conflicted = true
		default:
			fmt.Fprintf(stderr, "thread %s succeeded, but merging %s into group %q failed, so the branch is kept: %v\n", threadID, run.Branch, run.Group, err)
			failed = true
		}
	}
	switch {
	case failed:
		return 1
	case conflicted:
		return exitMemoryConflict
	}
	return 0
}

// reportMergeConflict says what collided in the terms a person acts on:
// the group, the branch that survives, and every conflicting key the
// store surfaced.
func reportMergeConflict(w io.Writer, threadID string, c *memory.MergeConflictError) {
	fmt.Fprintf(w, "thread %s succeeded, but its memory conflicts with what group %q accumulated while it ran\n", threadID, c.Group)
	fmt.Fprintf(w, "  branch %s is preserved, with nothing merged and nothing discarded\n", c.Branch)
	for _, k := range c.Keys {
		if k.Key == "" {
			fmt.Fprintf(w, "  conflict in table %s\n", k.Table)
			continue
		}
		fmt.Fprintf(w, "  conflict on %s/%s\n", k.Table, k.Key)
	}
}

// discardRunMemory settles a failed run's memory: every run branch
// threadID created is deleted, so a failed run's beliefs vanish the way
// checkpoint semantics promise. Every terminal outcome other than
// success lands here, matching what engine.RunStatus.Failure counts as
// failure, cancellation included.
//
// Problems are reported and swallowed rather than returned: the run's
// own failure is already on stderr and stays the primary story, so
// completion appends to the report and never replaces the exit code. A
// branch a failed Discard leaves behind is swept by the next completion
// of this thread, exactly like one a crash leaves, because Discard
// no-ops on a branch that is already gone.
func discardRunMemory(ctx context.Context, mem *memory.Store, threadID string, stderr io.Writer) {
	if mem == nil {
		return
	}
	// WithoutCancel for the same reason mergeRunMemory gives, and more so
	// here: a Ctrl+C is the usual way a run becomes cancelled, and the
	// discard it calls for must not be aborted by the very signal that
	// called for it.
	ctx = context.WithoutCancel(ctx)

	runs, err := mem.RunsForThread(ctx, threadID)
	if err != nil {
		fmt.Fprintf(stderr, "also: listing thread %s's memory branches to discard them failed: %v\n", threadID, err)
		return
	}
	for _, run := range runs {
		if err := mem.Discard(ctx, run); err != nil {
			fmt.Fprintf(stderr, "also: discarding memory branch %s failed: %v\n", run.Branch, err)
		}
	}
}
