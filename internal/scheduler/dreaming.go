package scheduler

import "context"

// DreamingJob is the name of the built-in memory consolidation job,
// reserved like HousekeepingJob so a schedule cannot shadow it in the log
// or in the state file.
const DreamingJob = "dreaming"

// Dreaming is the memory consolidation pass as schedule.yaml configures
// it: when it fires, and the runtime flags the pass runs under, in the
// shape every schedule's are. MemoryDir and MemoryGroup are required,
// since together they name the group the pass consolidates; the other
// three default as they do for any run.
//
// The pass itself is internal/memory's (memory.Dreaming), and running it
// is the composition root's, exactly as running a scheduled definition
// is: it opens the stores and reaches the model server a run reaches,
// which this package does not do for a schedule either. So this holds
// the trigger and nothing of the pass, which is the contract
// internal/memory/README.md fixes between the two packages: the
// scheduler owns the consolidation trigger, and the memory package
// exposes the pass and never schedules itself.
type Dreaming struct {
	Trigger Trigger
	Options RunOptions
}

// Job is the pass as the scheduler runs it, given run, the function that
// runs one pass under the block's options. A Dreaming with no run is a
// wiring mistake, and Scheduler.start refuses the job it produces rather
// than a firing finding out.
func (d *Dreaming) Job(run func(ctx context.Context, o RunOptions) error) Job {
	if run == nil {
		return Job{Name: DreamingJob, Trigger: d.Trigger}
	}
	return Job{Name: DreamingJob, Trigger: d.Trigger, Run: func(ctx context.Context) error {
		return run(ctx, d.Options)
	}}
}
