# agentworker

An open-source agentic framework for local enthusiasts running their own intelligent workers. Local-first: one Go binary, one SQLite file, your own models via Ollama or any OpenAI-compatible endpoint.

## Layout

```
cmd/agentworker/          CLI entrypoint: every command this binary offers
internal/engine/          State graph engine: YAML loader, validator, executor, SQLite checkpointer, retention
internal/sqlitestore/     Connection setup and schema migration shared by the SQLite-backed stores
internal/functions/       Built-in function library backing function nodes
internal/models/          Provider layer: OpenAI-compatible chat and embeddings client, model-node runner, streaming
internal/agents/          The agent loop: a model choosing tool calls until it routes, backing agent nodes
internal/tools/           Native tool registry and permission-gated dispatch for tool nodes (code executor: planned)
internal/mcp/             MCP client and server, mounting external tools through the same dispatch chokepoint
internal/permissions/     Rules engine gating every tool call (deny -> ask -> allow)
internal/memory/          Cross-run memory on embedded Dolt: groups, run branches, blocks, archival records, memory tools
internal/subgraphs/       Subgraph definitions the engine inlines, including the ingest pipeline
internal/observability/   Tool-call span recording and read-back over SQLite (OTLP export: planned)
internal/scheduler/       Cron and interval scheduling for standing agent jobs, and the engine's housekeeping (v1: `schedule run`)
internal/server/          HTTP JSON API and SSE stream, started by `agentworker up` (approval dashboard: planned)
agents/                   User-space agent definitions (YAML)
```

## Architecture in one paragraph

Four primitives carry the design: a **serializable state graph** (engine) that both code-defined and UI-defined agents compile to; a **SQLite checkpointer** (engine) that makes every run durable, resumable, and pausable for human approval; a **permission engine** (permissions) wrapping the single chokepoint through which all tool calls — native, MCP, or generated code — must pass; and an **in-process scheduler** that turns the daemon into a persistent worker. Everything else is a feature on top.

## Status

`agentworker agent run` is the entry point, and it works end to end. It loads a YAML definition, runs `function`, `tool`, and `model` nodes through the engine with every step checkpointed to SQLite, gates every tool call through the permission engine, records a span per call, and parks the run (exit code 3) on a permission ask or a `human` node. `agentworker agent validate` checks a definition the way `agent run` would load it.

```bash
go build ./cmd/agentworker
./agentworker agent run --set 'who=["hello, world"]' agents/hello-world.yaml
```

That first run parks: `uppercase` matches no permission rule, and no rule means ask. Add `--allow 'uppercase(hello*)'` and it finishes with `result = "HELLO, WORLD"`. State lives in `~/.agentworker/`, and `cmd/agentworker/README.md` documents the flags.

What is real and what is not:

- **Implemented and tested**: `engine`, `memory`, `models`, `functions`, `tools`, `permissions`, `observability`, `sqlitestore`, and `cmd/agentworker`. Each package's README or doc comment says how much of its own design is built, and the ones with aspirational sections label them as such.
- **Implemented, no dashboard yet**: `scheduler` and `server`. `agentworker up` is the daemon, serving the JSON API and an SSE stream of a run in flight on loopback behind a bearer token.
- **Every command this binary offers is implemented**: `init`, `agent validate`, `agent run`, `agent list`, `agent resume`, `agent spans`, `memory serve`, `schedule run`, `chat` and `up`. The sandboxed code executor `internal/tools` describes does not exist, and `internal/observability` records tool-call spans only.

```bash
go test ./...
```
