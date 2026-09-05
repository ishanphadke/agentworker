# internal/models

The provider layer. agentworker speaks exactly one protocol — the OpenAI-compatible chat completions API — and lets Ollama, LocalAI, vLLM, and cloud providers meet it there.

What lives here:

- **Client**: a single OpenAI-compatible HTTP client with streaming (SSE), tool-call parsing, and structured-output (JSON schema) support. Provider differences are handled by configuration, not by per-provider adapters.
- **Capability registry**: which model supports tool calling, vision, structured output, and what context window it has. Small local models vary wildly here; the registry is what lets `init` warn "tinyllama can't do tool calling — agents will be chat-only" instead of failing mysteriously mid-run.
- **Routing**: named model aliases (`fast`, `smart`, `embed`) that agent definitions reference, with fallback chains.

The tool list advertised to a model must be built through `permissions.VisibleTools`, never straight from the registry: a bare deny rule hides its tool from the agent entirely, and reading the registry directly would leak a hidden tool into the model's context.

## The system role

The system role is the runner's, not the graph's. `Runner.SystemPrompt`, when set, is read once per `Run` and placed in the system role ahead of every message the graph supplies; the graph's own prompt and inputs stay user turns in the order `initialMessages` built them. Leaving it unset is the unconfigured installation: no read, no span, and exactly the request this package built before a memory store existed.

The prompt arrives this way rather than through a channel on purpose. Channel content reaches a model node as data and is labelled as such, and a system prompt is instructions, so routing one through the data path would either demote it to data or make the exception that voids the labelling for everything else. `internal/memory/prompt.go` owns the other half of that boundary.

The read is traced, so `Recorder` is required whenever `SystemPrompt` is set and `Run` fails rather than reading untraced. The span it writes is not a tool call: it carries the synthetic name `system_prompt`, an empty `Surface`, an allow verdict, and a nil rule, a pairing the tool chokepoint cannot produce. See `internal/observability/README.md`.

A read that fails fails the node, before the model is called. With a prompt source configured that applies to every model node, including nodes that reference no memory. Failing closed is the point: an installation-wide instruction that silently goes missing is a worse outcome than a run that stops.

Design rule: keep the abstraction thin. Provider-specific extras (prompt caching, thinking budgets) stay reachable through escape hatches rather than being averaged away.
