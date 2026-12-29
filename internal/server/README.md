# internal/server

The HTTP layer, started by `agentworker up`. What it serves today is a JSON API over the functions the CLI calls, plus a live event stream of one thread, on loopback, behind one bearer token. There is no dashboard. "What this version implements" below is the whole of it, endpoint by endpoint.

What it is for, which is not yet what it does:

- **REST API**: sessions (list, resume, fork), agent runs (start, inspect), agent definitions (CRUD over `agents/`), scheduled jobs (history, next runs), and pending approvals. This API is the contract the future visual UI builds against — design it as if the UI already existed.
- **SSE streaming**: live token and event streams for in-flight runs, mirroring the streaming the model layer consumes.
- **Approvals**: the durable inbox for `ask` verdicts from the permission engine — the place where a paused 3am job waits for a human. This is the reason the server exists early, and it is load-bearing from the first run: unmatched tool calls default to `ask`, so everything a user has not explicitly allowed lands here. Approval grants are stored here too and layered into the rule set as session-scoped rules before evaluation; the permission engine itself holds no grant state.
- **Dashboard**: server-rendered pages (html/template) for sessions, traces, approvals, and job history. Deliberately boring technology; the React Flow builder comes later as a separate frontend once the graph serialization contract is stable, and talks to this same API.

Binds to localhost by default. One token and one user is the whole of the auth, and TLS is a reverse proxy's job, until multi-user becomes real.

## What this version implements

The bounded v1 agentworker-2v5 scoped for branch claude-one-shot: JSON over HTTP, started by `agentworker up`, over the functions the CLI calls and nothing else. Those functions live in `cmd/agentworker`, so it hands them in as a `Backend`, and this package decodes a request into their arguments, calls one, and encodes what came back. Every request is judged against the bearer token before anything routes, so an unauthenticated caller learns nothing, not even which paths exist. `cmd/agentworker/README.md` documents the token, why loopback alone does not settle who is calling, the loopback default and `--allow-remote`.

| Method and path | What it calls | Answer |
|---|---|---|
| `GET /inbox?definition=PATH` | `engine.Pending` under the definition, as `agent list` composes it | the waiting threads: `thread`, `seq`, `node`, `kind`, `graph`, `prompt`, `surface`, `routes`, `since`, `expires`, `note` |
| `GET /threads/{thread}/spans` | `observability.Reader.Spans` filtered to the thread | the trace: `seq`, `time`, `tool`, `surface`, `verdict`, `rule` (null when none applied), `outcome`, `ask` (`approved`, `latency`), `abandoned`, `waited`, `ref` |
| `GET /threads/{thread}/stream` | `Backend.Events` subscribed to the thread | `text/event-stream`: one event per thing that happened, live |
| `POST /runs[?wait=true]` | saves `agent run` of the body as a job | 202 and the job, or with `wait` 200 and `job`, `thread`, `exit`, `stdout`, `stderr` |
| `POST /threads/{thread}/resume[?wait=true]` | saves `agent resume` of the thread with the body as a job | the same |
| `GET /jobs[?status=S][&thread=T]` | the saved jobs, newest first, at most 100 | jobs without their output |
| `GET /jobs/{job}` | one saved job | `job`, `status`, `thread`, `kind`, `schedule`, `priority`, `definition`, `attempts`, `created`, `started`, `finished`, `reason`, and once it has ended `exit`, `stdout`, `stderr` |
| `POST /jobs/{job}/answer` | settles an interrupted job, with `{"action":"continue"}` or `{"action":"abandon"}` | the job |
| `GET /validate?definition=PATH[&models=FILE]` | `agent validate` | `exit`, `stdout`, `stderr` |
| `GET /schedule` | `scheduler.Read` of the file `schedule run` reads | `path`, `checkpoint_ttl`, `span_ttl`, `schedules` |

`GET /threads/{thread}/stream` is the live view, and the only endpoint that answers with something other than JSON. Each event is an SSE event whose name is its kind and whose `data` is the same event as a JSON object (`kind`, and the `node`, `text` and `route` it has):

- `delta` — a fragment of the model's output, as the provider sent it, with `start` true on the one that opens a block. JSON is what makes this safe to send: a model's text contains newlines, and a raw newline would end the SSE field. A block is one model call, and one node makes several with nothing between them: a model node re-prompts itself when an answer will not parse, and an agent loop takes a turn at a time. Without the boundary a client shows a rejected answer and the answer that replaced it as one run of text. It says where a call began and not whether the call was kept, so a client marks a block superseded when the next one starts.
- `node` — a transition. `node` is the node the thread has entered and `route` the label the node before it left by, empty for the first node of a run.
- `error` — the run failed, `text` says why.
- `done` — the run ended. It is the endpoint's own, written when the backend closes the channel and never published, because a connection that simply stopped could as easily be a dropped one.

The id is judged by `checkThread` first, as it is on every other `{thread}` route. It keys a subscription here rather than a file, which is why it is cheap to close and not a reason to leave one route out of the rule: the mux hands `..%2F..%2Fpwn` over as an ordinary-looking id, and a publisher keyed by whatever the caller sent is one edit away from being a path. It is judged before the 503 below, because an id that is not an id is a bad request whatever the daemon was built with.

The stream does not take the run slot: a stream of a running thread that queued behind the run would deliver the run's events after the run had finished. A thread that is not running is not refused either, because subscribing and then starting the run is the only order a client can watch a run from its first token, `POST /runs` holding its connection for the whole run. The client going away ends the subscription: the request's context is what `Backend.Events` is handed, and it is the unsubscribe.

`Backend.Events` is the one optional field of a `Backend`. A daemon built without an event source answers this endpoint with 503 rather than holding a connection open that will never carry anything. `agentworker up` sets it: publishing a run's deltas and transitions means handing `models.Runner.Stream` and the executor's node hook to a broker in the composition root, which is wiring this package does not own and `cmd/agentworker/broker.go` is.

A body is the command line as JSON. `POST /runs` takes `definition`, `thread`, `set`, `deny`, `ask`, `allow` (one entry per flag occurrence, in the flag's own syntax) and `model_url`, `permissions`, `models`, `memory_dir`, `memory_group`. `POST /threads/{thread}/resume` takes `definition`, `route`, `at`, `set`, `grant` and the same five runtime keys, where a key left out inherits what the thread's run used and one given, even empty, overrides it, which is the distinction `agent resume` draws between a flag omitted and a flag passed. An unknown key is refused, as `schedule.yaml` refuses one, since a misspelled flag silently ignored is a run under different flags than the caller asked for. A `{thread}`, and a `thread` in a run's body, must be one path segment of ASCII letters, digits, `-`, `_` and `.`, and not a name made only of dots: the id is the path a resume with `grant` writes the thread's grants to, so one with `..` in it writes the grant outside the home with no rule evaluated and no span recorded, and the mux stops a literal slash but unescapes `%2F` into the value. `exit` carries the CLI's meaning: 0 succeeded, 1 failed, 3 stopped to wait for a person. A `kind` is left out of an inbox entry for a thread another graph parked, whose node the given definition cannot describe, rather than rendered as a guess.

Statuses: 400 a body, a query or a thread id the command would not take, 401 no token or the wrong one, 404 no such path or no such job, 405 the wrong method, 409 a thread that already has unfinished work or has already run, or an answer to a job that is not asking, 500 a store or a file that could not be read, 503 a stream asked of a daemon with no event source. A run waited for that failed is 200 with `exit` 1: the request was served, and the outcome is the answer.

Asking for work saves it and answers at once. The job is on disk by the time the 202 arrives, so a client can leave and ask after it later, across a restart of the daemon too. The daemon runs several jobs at once, and a request beyond what it runs waits in line, so one never has to be repeated because others are running. Each stream carries its own thread and nothing of the others. `wait=true` holds the connection until the job is over; it still answers 202 with the job if the daemon stops first or the job is interrupted, since there is no outcome to report yet. `internal/jobs/README.md` has the statuses and what a crash does.

Not in this version, deliberately: TLS, more than one user or token, the dashboard, agent definition CRUD, and next firings, which need a read the scheduler does not export yet. Approval grants live where `agent resume --grant` writes them, `<home>/grants/<thread>.yaml`, and not here. What the daemon keeps of its own is the job queue, in `<home>/jobs.db`.
