# cmd/agentworker

The CLI entrypoint and the only `main` package in the repository.

What works today:

- **`agentworker agent run <path>`** runs a definition to a terminal state or to a pause. This is the headline: the whole stack under `internal/` is reachable from this one command, and until the daemon exists it is the only way to execute an agent. Documented below.
- **`agentworker agent validate <path>`** loads a definition the way `agent run` does (parse, inline subgraphs, validate) and then checks it against the same registry `agent run` would dispatch to, so a graph that validates is a graph that will run. An `fn` no builtin implements is a warning and the file still counts as valid. A capability that exists being used wrongly is an error and exits 1.

Not yet, and each prints "not implemented yet" rather than pretending:

- **`agentworker init`**: creating `~/.agentworker/` with a config and a starter agent, detecting a local Ollama at `localhost:11434`, and reporting honestly what the model it finds can do (tool calling? structured output?).
- **`agentworker chat`**: an interactive session with an agent, no daemon required.
- **`agentworker up`**: the worker daemon (scheduler, HTTP server, dashboard), the mode where agentworker is a persistent worker rather than a chatbot. Neither `internal/scheduler` nor `internal/server` has code yet.
- **`agentworker agent list`**: listing the definitions in `agents/`.

This package does wiring only: flag parsing, config loading, and constructing the objects defined in `internal/`. No business logic lives here.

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
- **A parked run exits** rather than waiting, reporting the thread, the node, what the call would do (the surface a permission ask was judged by; a human node has a prompt instead), the checkpoint an answer is given against, and the choices. Answering one is not implemented yet.
- **Stale asks expire at startup.** Before the run starts, `agent run` sweeps its own store and marks any thread parked longer than its approval expiry (3 days by default, and a `human` node may set its own, including never) as abandoned, naming on stderr what it changed and saying nothing otherwise. There is no daemon yet to run the sweep, so the CLI's own startup is when it happens, and until then a parked run would otherwise wait forever. The sweep covers every thread in the store, not only this graph's, and it reads human-node expiry overrides from the graph being run, since a checkpoint does not record which graph wrote it.

Exit codes: `0` the run succeeded, `1` it failed or could not start, `2` the command line was wrong, `3` it is waiting for a person, `4` it succeeded but its memory conflicts with the group and needs a person.
