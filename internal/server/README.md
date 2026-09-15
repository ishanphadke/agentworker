# internal/server

The HTTP layer, started by `agentworker up`. What it serves today is a JSON API over the functions the CLI calls, on loopback, behind one bearer token. There is no SSE and no dashboard. "What this version implements" below is the whole of it, endpoint by endpoint.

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
| `POST /runs` | `agent run` of the body | `thread`, `exit`, `stdout`, `stderr` |
| `POST /threads/{thread}/resume` | `agent resume` of the thread with the body | `thread`, `exit`, `stdout`, `stderr` |
| `GET /validate?definition=PATH[&models=FILE]` | `agent validate` | `exit`, `stdout`, `stderr` |
| `GET /schedule` | `scheduler.Read` of the file `schedule run` reads | `path`, `checkpoint_ttl`, `span_ttl`, `schedules` |

A body is the command line as JSON. `POST /runs` takes `definition`, `thread`, `set`, `deny`, `ask`, `allow` (one entry per flag occurrence, in the flag's own syntax) and `model_url`, `permissions`, `models`, `memory_dir`, `memory_group`. `POST /threads/{thread}/resume` takes `definition`, `route`, `at`, `set`, `grant` and the same five runtime keys, where a key left out inherits what the thread's run used and one given, even empty, overrides it, which is the distinction `agent resume` draws between a flag omitted and a flag passed. An unknown key is refused, as `schedule.yaml` refuses one, since a misspelled flag silently ignored is a run under different flags than the caller asked for. A `{thread}`, and a `thread` in a run's body, must be one path segment of ASCII letters, digits, `-`, `_` and `.`, and not a name made only of dots: the id is the path a resume with `grant` writes the thread's grants to, so one with `..` in it writes the grant outside the home with no rule evaluated and no span recorded, and the mux stops a literal slash but unescapes `%2F` into the value. `exit` carries the CLI's meaning: 0 succeeded, 1 failed, 3 stopped to wait for a person. A `kind` is left out of an inbox entry for a thread another graph parked, whose node the given definition cannot describe, rather than rendered as a guess.

Statuses: 400 a body, a query or a thread id the command would not take, 401 no token or the wrong one, 404 no such path, 405 the wrong method, 409 a run or resume is in flight (the daemon runs one at a time, as the scheduler does), 500 a store or a file that could not be read. A run that failed is 200 with `exit` 1: the request was served, and the outcome is the answer.

Not in this version, deliberately: TLS, more than one user or token, the dashboard, SSE streaming (agentworker-ae3 lands on top of this), agent definition CRUD, and job history or next firings, which need a read the scheduler does not export yet. Approval grants live where `agent resume --grant` writes them, `<home>/grants/<thread>.yaml`, and not here: the daemon holds no state of its own.
