# cmd/agentworker

The CLI entrypoint and the only `main` package in the repository.

Responsibilities:

- **`agentworker init`** — creates `~/.agentworker/` (SQLite database, default config, starter agent), auto-detects a local Ollama at `localhost:11434`, and runs capability detection on whatever model it finds (does it support tool calling? structured output?), reporting the result honestly.
- **`agentworker chat`** — interactive session with an agent, no daemon required.
- **`agentworker up`** — starts the worker daemon: scheduler, HTTP server, and dashboard. This is the mode where agentworker is a persistent worker rather than a chatbot.
- **`agentworker agent list/run/validate`** — manage agent definitions in `agents/`.

This package does wiring only: flag parsing, config loading, and constructing the objects defined in `internal/`. No business logic lives here.
