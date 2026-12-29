# internal/jobs

The daemon's saved work queue. Everything `agentworker up` is asked to do is a row in `<home>/jobs.db` before it starts: a run over the API, an answer to a parked run, a firing of `schedule.yaml`, the hourly housekeeping, a dream. This package stores the rows and says which is next. `cmd/agentworker/queue.go` has the workers that run them, through the functions the commands call.

## A job

A row holds the thread, the kind, the definition, the payload (the request as JSON, which this package never reads), the schedule it came from, the priority, the status, how many times it was started, when it was added, started and finished, and what it exited with and printed.

The lowest priority number runs first, and jobs of one priority run in the order they were added: `chat` (asked for over the API), `approved` (an answer to a parked run), `scheduled`, then `tidy` (dreaming). Priority chooses what starts next. It never stops what is running.

A worker claims only the priorities it is for, so jobs run side by side in two lanes. Four workers take `chat` and `approved`, and one takes `scheduled` and `tidy`. What a person asks for therefore starts at once while the background works, unless four such jobs are already running. The background takes turns, so housekeeping still goes before the schedules due with it, and dreaming after them.

Running side by side does not make a local model faster. Its server still answers one request at a time, in the order they arrive, so a chat's first model call can wait for a price check's to finish.

| Status | Meaning | What happens next |
|---|---|---|
| `waiting` | saved, not started | it runs in its turn, after a restart too |
| `running` | started | it ends, or a restart recovers it |
| `done`, `failed` | the run ended | nothing |
| `parked` | the run stopped to ask a person | the answer is a new job |
| `cancelled` | the daemon was told to stop while it ran | nothing |
| `interrupted` | the daemon died, and going on could repeat something | a person answers `continue` or `abandon` |
| `abandoned` | a person decided against it | nothing |

One unfinished job may hold a thread, which is a unique index rather than a check, so two requests arriving together cannot both get through. A schedule whose last firing is still waiting or running is not given another.

## After a crash

A row still marked `running` when the daemon starts is a job the last one never finished. Whether it can go on depends on what it was doing.

Before each tool call, `internal/tools` saves a note here: this thread is about to make this call, and its result will be in checkpoint N. The note is on the disk before the call is made, and a call whose note cannot be saved is not made. Once the thread has checkpoint N the note is settled, because the checkpoint holds what the call returned.

- **No unsettled note**: the job goes back in line. A thread with checkpoints continues from the newest, under the options and rules its run was started with. One with none starts from the beginning.
- **An unsettled note**: the call may or may not have happened, and nothing on this machine can tell. The job is `interrupted`, naming the calls, until a person says. `continue` makes them again.
- **Started three times without finishing**: `interrupted` as well, since it may be what stops the daemon. Jobs running beside the one at fault are counted too, as nothing says which of them it was.

A tool marked `Repeatable` leaves no note, since making its call twice does no harm. The builtins that only read or compute are marked, and `mcp.yaml` marks a server's with `repeatable`. A tool nobody marked is asked about, which is the safe mistake.

The note errs towards asking. A call that finished in the moment before its checkpoint was saved is asked about too.

## Not here

Ordering model calls (agentworker-e3.6), and `agent run` from a terminal, which does not go through the queue (agentworker-492.5).
