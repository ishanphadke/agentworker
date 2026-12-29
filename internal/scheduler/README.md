# internal/scheduler

The in-process scheduler — the feature that makes a worker a worker rather than a chatbot, and the fourth load-bearing primitive.

What lives here:

- **Triggers**: cron expressions, fixed intervals, and one-shot dates attached to agent definitions ("summarize my RSS feeds every morning at 7").
- **Persistent job store**: jobs live in the shared SQLite database and survive restarts. No broker, no external cron, no separate worker process.
- **Misfire policy**: explicit per-job catch-up behavior for the reality of local hardware — the laptop was asleep at 9am, so does the job run now, once, or skip? This is a first-class setting, not an accident.
- **Job runs are agent runs**: a scheduled execution goes through the same engine, permissions, and tracing as an interactive one. If it hits an `ask` verdict, it parks durably until the human approves from the dashboard.

The scheduler is also the heartbeat for internal work: it triggers sleep-time memory consolidation (internal/memory) during idle windows.

## What this version implements

The bounded v1 agentworker-4c9 scoped for branch claude-one-shot. `agentworker schedule run` is the process: it reads `schedule.yaml` beside `models.yaml` under the home directory, runs the engine's housekeeping as the first job, and then each schedule when it is due, each as an `agent run` of the definition through the same function the CLI uses. One process holds the memory store's lock, and this is that process, so jobs run one at a time. Under `agentworker up` a due job is handed to the daemon's saved queue instead (`Job.Submit`, `internal/jobs`), where scheduled jobs still take turns among themselves and run beside what the API was asked for.

- **Triggers**: a five-field cron expression (`cron`) or a fixed interval (`every`). One-shot dates are not read yet. A clock set forward or back is handled Vixie cron's way: an expression whose minute or hour field begins with `*` is read off the running clock, so an hourly job fires once a real hour through either change, while one naming a time of day fires once a day, at the first showing of a time the clock repeats and at the first instant after a skip that swallowed it, so a nightly job at two is run at three that morning rather than dropped.
- **Last firing**: remembered in `schedule-state.json` under the home rather than in the shared SQLite database, the persistence the scoped design allows. A job is recorded the moment it starts, so a run that took the process down is not fired again on every restart. One handed to the queue is recorded just after, since a firing recorded and never handed over would be lost.
- **Misfire**: one policy, run once now if overdue. A job due every hour whose machine slept for five runs once when it wakes. A job due at seven that was missed runs when the scheduler next starts and then at seven tomorrow. A cron job that has never fired waits for its next moment, since nothing was missed before it existed. A wake is noticed within a minute: the scheduler sleeps in stretches no longer than that and reads the clock after each, since a timer armed for the whole gap does not run while the machine sleeps. Per-job catch-up or skip is not a setting yet.
- **Housekeeping**: `engine.ExpireApprovals` and `engine.Retain` under each scheduled definition, graph-aware by fingerprint, then `engine.ExpireFailures` at `checkpoint_ttl`, which is not: it empties every failed thread in the store that old, whichever graph ran it and whether or not this machine schedules that graph, and without reading the graph's `on_failure` policy, so `keep_all` keeps a failure until `checkpoint_ttl` and only `never` keeps one for good. Then the memory run branches no thread in the checkpoint store claims, over each `memory_dir` the file names, opened for the sweep and closed again. That sweep is the only thing in the build that retires one: a run branch is deleted by the completion that merges or discards it, and a run whose completion never ran (killed mid-pass, stopped where nothing could answer it) leaves one for good. The thread list is the one read at the start of the pass, before anything deleted a checkpoint, so a thread this pass emptied keeps its branch for one more hour, and a thread that is still known keeps its branch whatever state it is in, a conflicted merge's included, since that branch is the only copy of what the run wrote. Then the span store's `Expire` at `span_ttl`. Hourly, and first in line: due at once on a first start, so nothing runs before the store has been swept, and ahead of a schedule due at the same moment. Not ahead of every schedule: on a restart it is due an hour after its last remembered pass, and a schedule overdue in the meantime runs without waiting for it.
- **Memory consolidation**: the `dreaming` block below, run last in line as one more built-in job.

## schedule.yaml

```yaml
housekeeping:
  checkpoint_ttl: 7d    # every failed run in the store, whatever graph ran it and whatever its on_failure says; the default. never keeps them
  span_ttl: never       # spans; the default, since nothing rolls them up yet

schedules:
  - name: digest
    cron: "0 7 * * *"   # minute hour day-of-month month day-of-week
    definition: agents/digest.yaml   # relative to this file
    model_url: http://127.0.0.1:11434/v1
    memory_dir: /var/lib/agentworker/memory
    memory_group: notes
    permissions: /etc/agentworker/permissions.yaml
    models: /etc/agentworker/models.yaml
  - name: tidy
    every: 90m
    definition: /srv/agents/tidy.yaml
```

`name` is how a job's firings are remembered and reported, and `housekeeping` is reserved for the built-in job. Exactly one of `cron` and `every`. Durations are a positive number followed by `s`, `m`, `h` or `d`, the grammar a human node's `expires` takes in a definition. The five runtime keys are `agent run`'s flags, and one left out is that flag unset, as a command line that did not pass it would leave it. `memory_dir` and `memory_group` go together. Everything the file gets wrong is refused when the scheduler starts, not when the job is due, including a definition that does not load and a `permissions`, `models` or `memory_dir` path that is not there.

A relative `definition` is resolved against the schedule file, so the file means the same thing wherever the daemon is started from. A relative `permissions`, `models` or `memory_dir` is not: each is read the way `agent run` reads the flag, relative to the working directory `schedule run` was started in, and a refusal of one that is not there names that directory. Name those three absolutely unless the daemon's working directory is what is meant.

## dreaming

```yaml
dreaming:
  cron: "0 3 * * *"   # or every: 1d
  model_url: http://127.0.0.1:11434/v1
  memory_dir: /var/lib/agentworker/memory
  memory_group: notes
  permissions: /etc/agentworker/permissions.yaml
  models: /etc/agentworker/models.yaml
```

The sleep-time memory consolidation pass (internal/memory/README.md's dreaming pass, agentworker-vlk) as the scheduler triggers it. The block is a schedule less its name, which is the built-in job's, `dreaming`, reserved beside `housekeeping`, and its definition, which is the pass this build ships: the same trigger keys and the same five runtime keys, carried to the run in the same `RunOptions` every schedule's are, so a dream is invoked exactly as a scheduled definition is and its invocation is recorded beside its thread in the same shape. `memory_dir` and `memory_group` are required, since together they name the group the pass consolidates, and a block that names no store is refused when the file is read rather than left to fire and fail every night. A `memory_dir` that is not there is refused when the scheduler starts, as a schedule's is, and so is a `memory_group` the store would refuse: the block's definition is the pass over the group it names, so building it at startup is what loading a schedule's definition is. Whether the group *exists* is checked on the first firing rather than at startup, because the store takes an exclusive lock on its directory and the daemon never holds one: a group nothing created is the job failing, with the groups the store does hold named, rather than a misspelling created on the spot and consolidated successfully every night. The other three default as they do for any run, and the pass drafts with the `smart` alias, which `models` says the meaning of. No block is no job, which is every `schedule.yaml` written before the block existed.

The job runs last in line, after every schedule due at the same moment, so a dream consolidates what those runs left rather than running ahead of them, and on a first start an `every` block is due at once. Each firing is one run of the pass through the same function `schedule run` runs a definition with: a fresh `dreaming-` thread, the group's bundled own-group rules layered under the machine's `permissions`, every tool call spanned, the run branch merged into the group on success and discarded on failure. A dream that fails, or whose merge conflicts with what the group accumulated meanwhile, is the job failing, reported with the exit code, and the scheduler goes on. A dream that stops to ask is the job failing too: it runs unattended over a graph that exists only in Go, so an ask has nobody awake to answer it and no definition for `agent resume` to name, and a run left parked there would be reported done while holding its run branch until something swept it. The report names the surface that stopped it and the branch is discarded there and then, and the thread itself is left parked until a later pass's approval sweep abandons it at the default expiry, which is the one sweep that ever reaches a dreaming thread. Everything the rules can be asked about first is refused before the model is called: a bare `deny` of one of the three memory tools, since the loop cannot call what it is never shown, named with the scoped form that keeps the tool and gates the calls; and an `ask` on any of the pass's own calls, named with the surface to allow. A scoped `deny` is not refused, since a denied call is stopped at the chokepoint with a deny span and the loop carries on reading, which is a dream configured to read and not write.
