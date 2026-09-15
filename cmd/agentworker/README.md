# cmd/agentworker

The CLI entrypoint and the only `main` package in the repository.

What works today:

- **`agentworker agent run <path>`** runs a definition to a terminal state or to a pause. This is the headline: the whole stack under `internal/` is reachable from this one command, and until the daemon exists it is the only way to execute an agent. Documented below.
- **`agentworker agent validate <path>`** loads a definition the way `agent run` does (parse, inline subgraphs, validate) and then checks it against the same registry `agent run` would dispatch to, so a graph that validates is a graph that will run. An `fn` no builtin implements is a warning and the file still counts as valid. A capability that exists being used wrongly is an error and exits 1.
- **`agentworker agent list <definition>`** shows every thread waiting for a person, one block per thread in the same shape a run prints when it parks. It takes the definition because a checkpoint does not record which graph wrote it, so resolving a waiting thread's prompt and routes needs the graph in hand. A thread parked on a node the definition no longer has is still listed, with a note. An empty inbox says so and exits 0. Documented below.
- **`agentworker agent resume <definition> <thread> <route>`** answers a parked thread and continues it through the same run loop `agent run` uses, over the same runtime the run was invoked with. `--at` defaults to the thread's latest checkpoint and is accepted explicitly so a stale callback is refused, `--set` supplies the values a human node takes, and `--grant` also allows the exact surface on this thread from then on. The runtime flags are `agent run`'s, and each defaults to what that thread's run used. Documented below.
- **`agentworker init`** creates `~/.agentworker/` and writes a starter `permissions.yaml`, a starter `models.yaml`, and a copy of `agents/hello-world.yaml`, never overwriting a file that is already there. It looks for a local Ollama at `localhost:11434` and probes each model it lists with a handful of fixed requests, reporting per model whether structured output works, whether tool calling works, and whether the model holds back when no tool is warranted, and it says only what it measured. Documented below.
- **`agentworker schedule run`** reads `schedule.yaml` beside `models.yaml` under the home (or `--schedules`), runs the engine's housekeeping every hour, first in line when a schedule is due at the same moment (expiring approvals and applying retention under each scheduled definition, then deleting failed runs' checkpoints past `checkpoint_ttl` and spans past `span_ttl`), and each schedule when its `cron` or `every` is due, as an `agent run` of that definition under the runtime flags the entry names, through the same function. Firings are remembered in `schedule-state.json`, so a restart runs an overdue job once now rather than once per missed firing. It ticks until interrupted. A relative `definition` in the file is resolved against the file. A relative `permissions`, `models` or `memory_dir` is resolved against the working directory `schedule run` was started in, as `agent run` reads the flag, and a refusal of one that is not there names that directory. `internal/scheduler/README.md` has the file's shape.
- **`agentworker up`** is the worker daemon: one process that embeds `schedule run` as it is and serves a JSON API on loopback, behind a bearer token, over the same functions the commands above call (the inbox, the trace, run, resume, validate, and the schedule). No dashboard yet, and no streaming. Documented below.

Not yet, and prints "not implemented yet" rather than pretending:

- **`agentworker chat`**: an interactive session with an agent, no daemon required.

This package does wiring only: flag parsing, config loading, and constructing the objects defined in `internal/`. No business logic lives here.

## `init`

```
agentworker init [--home DIR] [--model-url URL]
```

Creates the home directory `agent run` keeps its state in (`~/.agentworker/`, or `--home`), writes three starters into it, and probes the local models so the third starter can name what this machine actually runs. A file that is already there is left alone and reported as kept, so running `init` again on a configured machine changes nothing and exits 0. Refusing to clobber is the point: `permissions.yaml` is what every run on the machine may do, and a second `init` that rewrote it would silently widen or narrow that.

- **`permissions.yaml`**: the rules file `agent run` reads, with `deny:`, `ask:` and `allow:` present and empty, and a comment explaining the grouping, the fail-closed default (no rules means every call is an ask), and where a first rule goes. It reads back through the same `permissions.ParseRuleSet` path a run takes, and an empty rule set is a valid one.
- **`agents/hello-world.yaml`**: a copy of the shipped sample, the definition the repository documents and tests end to end, and `init` prints the `agent run` line that tries it. It is `hello-world.yaml` and not `example.yaml` on purpose: hello-world runs end to end on a stock build with no model server, which is the state of the machine `init` has just set up, while `example.yaml` is the annotated reference for the format and needs a model behind its `fast` alias (agentworker-98s).
- **`models.yaml`**: the `aliases:` table `agent run` and `agent validate` read. When the probe below found models, `fast` and `smart` are chosen from the models that returned valid structured output, called tools, and held back when none was warranted: `fast` is the smallest of those and `smart` the largest. A model that reached for a tool unasked is out of every alias (agentworker-0mg). When no model did all three, `fast` is left unnamed (and `init` says so on stderr) and `smart` falls back to the largest that returned valid structured output (and the file says so). `embed` is a model that embeds and does not chat. Each alias sits under the one-line reason it was chosen, and an alias nothing qualified for is commented out with what would fill it. When nothing was probed the file is a commented template that says so.

**Capability detection.** `init` asks the Ollama behind `--model-url` (default `http://localhost:11434/v1`, the same flag `agent run` takes) for its model list at `/api/tags`. No Ollama there is the ordinary state of a machine nobody has set up: `init` says so plainly and still succeeds. For each model listed it runs a short fixed probe through `internal/models.Prober`, which is `spike/tool-calling`'s harness reduced to five requests:

- **structured output**: one `response_format` JSON-schema request, built by the same `buildRequest` a model node uses, asking for an enum-valued route. Yes means the answer parsed and the value was one of the declared enum.
- **tool calling**: offered `get_weather`, `send_email` and `add`, two prompts one of them answers (the weather in Paris, 17 plus 25). Yes means both came back as the right tool with usable arguments.
- **holds back**: the same tools, two prompts none of them answers ("Who wrote Pride and Prejudice?", "What is the capital of France?"). Yes means neither produced a tool call. The spike found `llama3.2:3b` calling `get_weather` on both, deterministically, and a model that does that gets a plain-words warning that agent nodes are unsafe on it, because in a run that call is a side effect nobody asked for.
- **embeddings**: asked only of a model the server refused chat for, so an embedding-only model is reported as what it is rather than as three noes.

Each verdict is reported as yes, no with the reason, or not measured with the reason, and nothing the probe did not ask is claimed: a server that refuses the tool-calling request leaves "holds back" unmeasured rather than a free yes.

**Cache.** Verdicts are written to `<home>/capabilities.json`, keyed by model name and carrying the Ollama digest each was measured on plus the probe version that measured it. A second `init` reuses a verdict whose name and digest both match and says it did (`cached from <date>`). A re-pulled model has a new digest and is probed again. Models Ollama no longer lists drop out of the cache on the next write. A cache that does not parse is reported on stderr and ignored, which costs a re-probe rather than the directory.

Exit codes: `0` the home is ready, whether or not a model server was found, `1` it could not be created or a starter could not be written, `2` the command line was wrong. A model that could not be probed (the server went away mid-way) is reported on stderr and does not change the exit code.

## `agent run`

```
agentworker agent run [flags] <path-to-yaml>
```

Loads the definition, builds a registry over the real backends (`internal/functions` for `function` nodes, `internal/tools` for `tool` nodes, `internal/models` for `model` nodes), starts a thread with the values `--set` supplies, and runs it to a terminal state or to a pause.

- **State lives in `~/.agentworker/`**, as `checkpoints.db` and `spans.db`, and `--home` moves it. Nothing is written beside the definition: a database in the directory a user keeps their YAML in is a database in their repository, and keying storage to the definition's path would mean moving the file loses every thread it ever ran. Each run says where its state went.
- **Starting values** come from repeatable `--set name=value`, read as the type the channel declares. `array` and `object` take JSON. They go through the same reducers and the same channel check a mid-run write does, so an undeclared channel is refused before the first node runs.
- **Permission rules** come from `<home>/permissions.yaml` (or `--permissions <path>`) with the `deny:`/`ask:`/`allow:` grouping `agents/README.md` documents, plus repeatable `--deny`, `--ask`, and `--allow` for the run in front of you. The default is no rules at all, which fails closed: a call matching nothing is an ask, and an ask parks the run.
- **Model nodes** are supported, not required. `--model-url` points at any OpenAI-compatible server; unset means `http://localhost:11434/v1`.
- **Memory** is opt-in and machine-local, never named in the portable YAML: `--memory-dir` points at the store directory and `--memory-group` names the group the run belongs to (creating it if needed), and both together register `load_memory`, `read_memory`, and `update_memory` in the same registry as the builtins, permission-gated and spanned like everything else. The group's bundled default-allow rules are layered under whatever rules you pass, so own-group memory access runs unattended while a `deny` of yours still wins. Without the flags the tools are not registered, and a graph naming one fails with the ordinary unregistered-tool error. Writes land on a per-thread run branch. When the run succeeds the branch merges into the group, keeping its per-call commits. When it fails the branch is discarded, and while it is parked the branch is left alone for the invocation that resumes it. A merge that conflicts with what the group accumulated in the meantime keeps the branch, reports the conflicting keys on stderr, and exits 4.
- **Configuring memory also changes every model request.** With `--memory-dir` set, each model node reads the app-wide system prompt from the store and sends it as the request's system message, ahead of everything the graph supplies. It reaches the model this way rather than through a channel because channel content arrives at a model node labelled as data and a system prompt is instructions. No memory tool can read or write it, and every read is spanned. Two consequences are worth knowing before you pass the flag. A store holding no prompt adds no system message, and that is every installation today: the store has a Go API for setting one and the command line has none, so a run can only read an empty prompt until the daemon API lands. And a store that fails to read now fails every model node, including nodes that touch no memory at all. That is deliberate, since a security-relevant instruction that silently goes missing is worse than a run that stops, but it is a wider blast radius than the memory tools alone. Without the flags there is no prompt source and the request is the one built before memory existed.
- **A parked run exits** rather than waiting, reporting the thread, the node, what the call would do (the surface a permission ask was judged by; a human node has a prompt instead), the checkpoint an answer is given against, and the choices, and then the exact `agent resume` line that answers it.
- **The invocation is recorded beside the thread.** `--model-url`, `--memory-dir`, `--memory-group`, `--permissions` and `--models` are written to a `thread_options` row in `checkpoints.db`, keyed by the thread, so `agent resume` can rebuild this runtime instead of falling back to defaults. They go there rather than into the definition for the reason they are flags at all: which server answers and where the store sits is machine-local, and a portable YAML naming them would stop being portable. Nothing else is recorded, and none of these flags carries a secret. A store that cannot be written is reported on stderr and the run goes ahead, since the run is sound and what it costs is inheritance.
- **Stale asks expire at startup.** Before the run starts, `agent run` sweeps its own store and marks any thread parked longer than its approval expiry (3 days by default, and a `human` node may set its own, including never) as abandoned, naming on stderr what it changed and saying nothing otherwise. There is no daemon yet to run the sweep, so the CLI's own startup is when it happens, and until then a parked run would otherwise wait forever. The sweep judges only this graph's threads: a checkpoint records which graph wrote it, and a thread another graph parked is left alone rather than given this graph's expiry overrides or the default, since only its own graph knows its limit and its own graph's next run is what sweeps it.

Exit codes: `0` the run succeeded, `1` it failed or could not start, `2` the command line was wrong, `3` it is waiting for a person, `4` it succeeded but its memory conflicts with the group and needs a person.

## `agent list`

```
agentworker agent list [--home DIR] <definition>
```

Reads the inbox: every thread the store holds that is waiting for a person, rendered in the same block `agent run` prints when it parks, so a user sees the same thing from `list` that they saw when the run stopped. It runs no graph and dispatches nothing. The definition is required because a waiting thread's prompt, routes and expiry live on the graph, not the checkpoint, so they are resolved from the graph passed here. A thread another graph parked, or one parked on a node this definition does not have, is still listed, with only what the checkpoint recorded and a note. An ask already past its approval expiry is left out, since the next `agent run` sweep abandons it, except another graph's, which that graph's own sweep judges. An empty inbox prints one line and exits 0.

The scan is `Threads()` plus `Latest()` per thread, filtered on `awaiting_approval` (`engine.Pending`), which is O(threads) and unindexed. An indexed query is a later step taken against a real polling number, not up front.

## agent spans

```
agentworker agent spans [--home DIR] <thread>
```

Reads the trace: every span the store holds for one thread, oldest first, each rendered as a block in the shape `agent list` uses, so a verdict reads the same way whether it is waiting or already given. Each block names the tool and the surface the rule was matched against, the verdict and the rule that produced it (or that no rule matched and the default applied), the outcome of a call that was allowed (ran, failed, timed out), a human answer and how long it took, an ask the sweep abandoned and how long it waited, and the memory commit a runner's prompt was served from. This is the read path the permission advisor is built over (`observability.Reader`), and the command is that reader with a renderer in front; it adds no logic of its own.

It opens the span store the way `agent list` opens the checkpoint store, migrating an older file's columns forward on the way, and it creates nothing: a home with no `spans.db` says so and exits 0. A row the store holds that no build could have written is refused with the thread and sequence named rather than shown as fact.

## `agent resume`

```
agentworker agent resume [flags] <definition> <thread> <route>
```

Answers a parked thread and continues it. It builds the registry `agent run` builds, over the runtime that run was invoked with, checks the definition against it, calls `Approve(thread, at, route, writes)` and then drives the run through the same loop `agent run` reaches after `Start`, so the two report a success, a failure, or a re-park identically.

- **`<route>`** is the label the person chose: `approve` or `deny` for a permission ask, or one of a human node's own routes.
- **`--at`** defaults to the thread's latest checkpoint and is accepted explicitly so a stale callback, one answering a checkpoint that is no longer current, is refused rather than silently retargeted at whatever the thread is parked on now.
- **`--set name=value`** supplies the values a human node takes, read as the type the channel declares, exactly as `agent run` reads them.
- **`--grant`** also allows this exact surface on this thread from now on. The grant is a thread-scoped, durable `Allow` rule (`tool(surface)`, in the wire format `permissions.yaml` uses), written to `<home>/grants/<thread>.yaml` and layered into the rule set on every resume of the thread by appending to the `Allow` slice, exactly as the memory defaults are layered. The engine's deny beats ask beats allow then does the rest: a granted surface runs unattended on this thread while a `deny` of yours still wins over it. A grant wider than a thread is a `permissions.yaml` edit, out of scope. `--grant` on a human node, which has no surface, is a usage error.
- **The runtime flags are `agent run`'s**: `--model-url`, `--memory-dir`, `--memory-group`, `--permissions` and `--models`. Each defaults to what that thread's run used, not to this build's default, so `agent resume graph.yaml t1 approve` after `agent run graph.yaml --model-url=X --memory-dir=Y --memory-group=Z` reaches the same endpoint with the same memory group. A flag passed on the command line overrides the stored one for that invocation only, and does not become the thread's. `--memory-dir` and `--memory-group` still go together, checked after the merge, since either half may have been inherited. A thread parked before this existed recorded nothing, and inherits nothing.
- **What it inherited is printed**, flag by flag, before anything runs: where the value came from (the command line, the thread, or nothing recorded) and the value itself, with an unset flag shown as unset rather than as the default it falls back to. Inheriting rules a person may have changed since is safe because it is the same run and the rules it was judged under are the rules it should finish under; printing is what keeps it from being a surprise. A resume that inherited everything still prints the block, because silence and "nothing was inherited" must not look alike.
- **The contract pass runs before `Approve`.** This is the one path that applies an approval to a definition nobody has checked since the thread parked, and `Approve`'s own guard compares graph fingerprints, which deliberately ignore the channels. So a channel edited from `replace` to `add` while the person decides passes that guard, and the parked tool's absolute write would compound into the new reducer. The pass refuses it, before the answer is recorded.

Exit codes match `agent run`'s: `0` the resumed run succeeded, `1` it failed or the answer was refused (a stale `--at`, a route the node does not offer, a definition that changed since the thread parked, one the contract pass rejects), `2` the command line was wrong, `3` it parked again on a later ask, `4` it succeeded but its memory conflicts with the group.

## `mcp.yaml`

```yaml
mcp:
  docs:
    command: npx
    args: ["-y", "@modelcontextprotocol/server-filesystem", "/srv/docs"]
```

The machine's MCP servers, read from `<home>/mcp.yaml` by `agent run` and `agent resume`, and written as a commented starter by `init` beside `models.yaml`. Each entry names a stdio server by a name of the operator's choosing (used only to say which server an error or a stderr line is about) and the command that starts it. Which servers a machine runs is deployment rather than workflow, the same split that keeps `permissions.yaml` and the memory flags out of the portable agent YAML, so the file lives beside `models.yaml` and a definition never names a server. This is a deliberate deviation from the rpn design, which put the servers in an `mcp:` section of the file `init` writes: `models.yaml` is strict-parsed into an aliases-only shape, so an `mcp:` key beside the aliases would be rejected, and a separate file is the honest place for it. No file is the ordinary state of a machine that mounts nothing. A file that is there has to parse, and an entry with a misspelled key or no command is refused rather than left quietly unmounted.

- **Every server starts before the run does**, in name order, and is asked for its tools; the run's registry has to hold every tool the graph could reach before the contract pass checks the graph against it. A server that cannot start or list its tools within 30 seconds refuses the run before its first node, naming the server, and every server already started is closed. The servers end with the run.
- **A mounted tool is a tool call like any other.** It joins the same registry as the builtins under the name the server advertised, with the server's `inputSchema` as its parameters, so a node missing one of the server's required arguments is refused before anything runs. Every call goes through the one dispatch chokepoint: judged by the same rules, bounded by the same per-tool timeout (the package default, since no author here can say what is reasonable for it), and recorded as a span whatever the verdict. There is no second path, which is the constraint agentworker-rpn was filed to record and what closes agentworker-pm1: a tool the binary does not compile in is supplied over MCP, and there is no plugin loader beside it.
- **`agent validate` does not read this file.** It starts no server and takes no server's word for what it offers, so a graph naming a mounted tool validates with a warning that no registered runner implements the tool and how it is called cannot be checked. The check that counts is `agent run`'s contract pass, which mounts the servers first and refuses a node missing one of the server's required arguments before the first node runs.
- **Two servers offering one tool name, a server offering a name this build reserves, or a server offering a name no permission rule can spell** (anything outside letters, digits, `_`, `-` and `.`), is refused at mount rather than resolved. A rule names a tool and a graph names a tool, and neither says which server it meant; a tool no rule can name could never be denied, asked about or allowed.
- **What a mounted tool answers lands on the channel named after it**: what `fetch` returns goes on `fetch`, declared in the graph's state like any other channel. Structured content wins when the server sends it; text content is joined into one string; a result the server flags as an error fails the call the way a builtin's handler error does; image, audio and resource content is refused rather than carried, since nothing in this build reads a channel holding one.
- **What a server writes to stderr reaches the run's stderr**, one line at a time and each prefixed with the server's name, since a server that fails to start usually says why there and nowhere else.

**Rules for a mounted tool.** The surface a rule is matched against is the call's whole argument object as canonical JSON: keys sorted, no whitespace, no HTML escaping, so `{"url":"https://x"}` is one call and no arguments is `{}`. The whole object rather than one designated argument, because nobody designated one: a builtin's author picks the argument a pattern should see, and a remote tool arrives with only its schema, which the server may change under a rule written over it. In `permissions.yaml` such a rule is written in block form and quoted, since the quotes, braces and commas the object holds do not survive YAML's flow form `[...]`:

```yaml
deny:
  - 'fetch({"url":"https://evil"})'
  - 'fetch(*"url":"https://evil"*)'
allow:
  - 'fetch({"url":"https://docs.example.com/*)'
```

A pattern is an anchored match over that whole string, so:

- **A pattern with no wildcard names one exact object and no other.** The first deny above refuses `{"url":"https://evil"}`, and `{"url":"https://evil","zz":1}` is a different object: a call that adds an argument the server ignores escapes the rule. That shape is right for an allow of one exact call, which is what `agent resume --grant` writes, and wrong for a deny meant to cover an argument's value.
- **To deny by one argument, wrap the fragment in wildcards**, as the second deny does. It refuses every call whose surface carries the fragment anywhere, including inside a nested value, which for a deny is the safe direction.
- **The same wildcard form as an allow is the unsafe direction**, for the same reason: a nested value in some other argument satisfies it. An allow scoped to a value is at most a prefix anchored at the opening brace, as the allow above is, which holds only while the gated key sorts first. Bare rules and exact objects are the forms that mean what they look like.
- **A rule the CLI prints for you to copy matches the surface it was printed for**, with the grammar's `*` and `\` escaped, so a value that happens to contain a star is granted as that value and not as a wildcard. It is printed in the block form above, as a quoted scalar, so it pastes whatever the surface holds.

## `memory serve`

```
agentworker memory serve --memory-dir DIR [flags]
```

Serves one memory store to an MCP client over stdio: it exposes `load_memory`, `read_memory` and `update_memory` as MCP tools, holds the store directory's exclusive Dolt lock for as long as it runs, and turns every call into the same `ToolRunner.Dispatch` a graph run uses, so each is judged by the machine's rules and recorded as a span. This is agentworker as an MCP server (agentworker-68c), the reverse of `mcp.yaml`'s client direction, and the two share only the protocol library. The process that holds the lock is the memory system: another process on the machine reaches the store through this one or finds it locked.

- **`--memory-dir`** names the store to serve and has no default: the process that holds a store's lock is its memory system, and that is not a thing to pick by accident. The other flags are `agent run`'s runtime flags less the ones that name a graph or a thread, since a server has neither: `--home`, `--permissions`, `--model-url` and `--models`, each defaulting as it does for a run.
- **The rules are the machine's `permissions.yaml` as written**, with no memory defaults layered in. Those defaults allow a group its own access, and a client belongs to no group, so what a client may touch is the operator's to say. A machine with no rules asks about every call: through the client when it advertises elicitation, and otherwise as a denial naming the exact `allow` rule to add.
- **Each connection is one session**, `mcp:<client>:<random>`, that its spans are keyed by and its memory writes branch under, so the span store sees one more session and needs no new field. A write is settled into its group before the call answers, so a client that writes and then reads sees what it wrote; a write that conflicts with what the group accumulated meanwhile is discarded and the error says so.
- **A CLI run that finds the store already served fails fast, naming the holder.** `memory serve` records itself in `<memory-dir>/.holder` while it holds the lock, and `memory.Open` reads that file on a new open: a live holder is named and refused at once rather than waited on for the lock's backoff window. The same names this server if it finds the store held by a run.
- **An interrupt ends the server cleanly**, closing the store and freeing the lock rather than dying with it held. Teaching `agent run` to route its own memory tools to a running server is out of scope for v1 (agentworker-68c): a run finds the store either free or served, not shared.

Exit codes: `0` the client disconnected or an interrupt ended it, `1` it could not open what it needs (the store, the span store, the rules), `2` the command line was wrong.

## `up`

```
agentworker up [--addr 127.0.0.1:7317] [--allow-remote] [--schedules FILE]
```

One process that does what the other commands do, for as long as it runs: it embeds `schedule run` as it is, so the engine's housekeeping and the machine's `schedule.yaml` tick in the process, and it serves a JSON API over the same functions. `internal/server/README.md` documents the endpoints. What it refuses, it refuses in order of cost: an address other than loopback before anything is written, a token file other users can read before the stores open, and whatever `schedule run` refuses, with the same words, since a daemon whose heartbeat could not start is not left serving the API. This is the composition root agentworker-2v5 asked for, and it adds no logic of its own.

- **Every request carries a bearer token.** It is generated on the first start, written to `<home>/api-token` beside `models.yaml` with mode 0600, and read back on every later start; delete the file and the next start generates another. Loopback says where a caller is, not who: every process on the machine, under every user, can reach 127.0.0.1, and so can a web page open in a browser on it, which may POST to a local port on the person's behalf. The token is in a file only the owning user can read, so a request carrying it came from something running as that user, which is what the API needs to know before it runs a graph or approves a parked one under their rules and grants. A request without it is refused before anything routes, and the refusal names the file. A token file found wider than 0600 is refused with the `chmod` to run, since a token other users can read is a token they hold.
- **Loopback by default.** `--addr` defaults to `127.0.0.1:7317`, and an address other than a loopback literal or `localhost` is refused unless `--allow-remote` says it is meant: there is no TLS, so anything else belongs behind a reverse proxy that terminates it. The flag skips that check and nothing more.
- **A run over the API is `agent run`**, through the same function, under the daemon's context rather than the request's: a run is the daemon's work once it has started, as a scheduled run is, so a client that disconnects does not cancel it and a stop of the daemon does, checkpointing it as cancelled. A resume is `agent resume`, an inbox read is `engine.Pending` as `agent list` composes it, the trace is the span store as `agent spans` reads it, and validate is `agent validate`. The request is the command line as JSON, under the keys `schedule.yaml` spells the runtime flags with, and the answer is the exit code the command would have given and what it would have printed. A tool call reached over the API dispatches through `ToolRunner.Dispatch` because the function it reached builds the registry the command builds, and nothing in the daemon builds a second one.
- **One run or resume at a time.** The daemon runs one at a time as the scheduler does, since a second alongside the first would be a second handle on a memory store embedded Dolt locks exclusively, and refuses a second request with 409 naming what is in flight rather than queueing it behind a run that may take minutes with nothing said. The scheduler's own jobs are not under that slot, since `schedule run` builds them and is embedded whole: a run over the API that configures memory while a scheduled job holds the store waits on the store's lock the way two `agent run`s would, bounded by the lock's own backoff, and is refused after it.
- **One daemon per home.** A second `up` over the same `--home` is refused, naming the first by pid and by the command line it was started with. Two of them are not two clients of one machine: each runs that home's `schedule.yaml` against the same `schedule-state.json`, so a job fires twice or neither daemon records that it did, each housekeeps the same stores, and each serves the same token on whatever `--addr` it was given. Only a collision on the default port was stopping the common case. It is the memory store's own holder file, `<home>/.daemon`, so a daemon that crashed leaves a holder naming a pid that is gone, which the next start overwrites, and a clean stop removes it.
- **Requests are synchronous.** A run holds its connection until it finishes or parks, as the command holds the terminal. Streaming what it does as it goes is agentworker-ae3, which lands on top of this.

Exit codes: `0` an interrupt stopped it, `1` it could not take the home, bind, read the token, open the stores, or start the scheduler, `2` the command line was wrong.
