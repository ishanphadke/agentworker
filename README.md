# agentworker

An open-source agentic framework for local enthusiasts running their own intelligent workers. Local-first: one Go binary, one SQLite file, your own models via Ollama or any OpenAI-compatible endpoint.

## Layout

```
cmd/agentworker/          CLI entrypoint (init, chat, up)
internal/engine/          State graph engine + SQLite checkpointer
internal/models/          Provider layer (OpenAI-compatible client, capability registry)
internal/tools/           Tool registry, MCP client, sandboxed code executor
internal/permissions/     Rules engine gating every tool call (deny -> ask -> allow)
internal/memory/          Memory blocks, archival store, sleep-time consolidation
internal/scheduler/       Persistent cron scheduling for standing agent jobs
internal/observability/   OpenTelemetry GenAI tracing
internal/server/          HTTP API, SSE streaming, approval dashboard
agents/                   User-space agent definitions (YAML)
```

## Architecture in one paragraph

Four primitives carry the design: a **serializable state graph** (engine) that both code-defined and UI-defined agents compile to; a **SQLite checkpointer** (engine) that makes every run durable, resumable, and pausable for human approval; a **permission engine** (permissions) wrapping the single chokepoint through which all tool calls — native, MCP, or generated code — must pass; and an **in-process scheduler** that turns the daemon into a persistent worker. Everything else is a feature on top.

## Status

The permission engine (`internal/permissions`) is implemented and tested — rule parsing, pattern matching, and evaluation, with no dependencies beyond the standard library. Every other package is still scaffolding; each folder has a README describing what will live there.

```bash
go test ./...
```
