# cmd/agentworker

The CLI entrypoint and the only `main` package in the repository.

Responsibilities:

- **`agentworker init`** — creates `~/.agentworker/` (SQLite database, default config, starter agent), auto-detects a local Ollama at `localhost:11434`, and runs capability detection on whatever model it finds (does it support tool calling? structured output?), reporting the result honestly.
- **`agentworker chat`** — interactive session with an agent, no daemon required.
- **`agentworker up`** — starts the worker daemon: scheduler, HTTP server, and dashboard. This is the mode where agentworker is a persistent worker rather than a chatbot.
- **`agentworker agent list/run/validate`** — manage agent definitions in `agents/`.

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
- **Memory** is opt-in and machine-local, never named in the portable YAML: `--memory-dir` points at the store directory and `--memory-group` names the group the run belongs to (creating it if needed), and both together register `load_memory`, `read_memory`, and `update_memory` in the same registry as the builtins, permission-gated and spanned like everything else. The group's bundled default-allow rules are layered under whatever rules you pass, so own-group memory access runs unattended while a `deny` of yours still wins. Without the flags the tools are not registered, and a graph naming one fails with the ordinary unregistered-tool error. Writes land on a per-thread run branch and reach the group only when run completion merges them, which is not built yet.
- **Configuring memory also changes every model request.** With `--memory-dir` set, each model node reads the app-wide system prompt from the store and sends it as the request's system message, ahead of everything the graph supplies. It reaches the model this way rather than through a channel because channel content arrives at a model node labelled as data and a system prompt is instructions. No memory tool can read or write it, and every read is spanned. Two consequences are worth knowing before you pass the flag. A store holding no prompt adds no system message, and that is every installation today: the store has a Go API for setting one and the command line has none, so a run can only read an empty prompt until the daemon API lands. And a store that fails to read now fails every model node, including nodes that touch no memory at all. That is deliberate, since a security-relevant instruction that silently goes missing is worse than a run that stops, but it is a wider blast radius than the memory tools alone. Without the flags there is no prompt source and the request is the one built before memory existed.
- **A parked run exits** rather than waiting, reporting the thread, the node, the checkpoint an answer is given against, and the choices. Answering one is not implemented yet.

Exit codes: `0` the run succeeded, `1` it failed or could not start, `2` the command line was wrong, `3` it is waiting for a person.
