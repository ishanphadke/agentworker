# internal/models

The provider layer. agentworker speaks exactly one protocol — the OpenAI-compatible chat completions API — and lets Ollama, LocalAI, vLLM, and cloud providers meet it there.

What lives here:

- **Client**: a single OpenAI-compatible HTTP client with streaming (SSE), tool-call parsing, and structured-output (JSON schema) support. Provider differences are handled by configuration, not by per-provider adapters.
- **Capability registry**: which model supports tool calling, vision, structured output, and what context window it has. Small local models vary wildly here; the registry is what lets `init` warn "tinyllama can't do tool calling — agents will be chat-only" instead of failing mysteriously mid-run.
- **Routing**: named model aliases (`fast`, `smart`, `embed`) that agent definitions reference, with fallback chains.

The tool list advertised to a model must be built through `permissions.VisibleTools`, never straight from the registry: a bare deny rule hides its tool from the agent entirely, and reading the registry directly would leak a hidden tool into the model's context.

Design rule: keep the abstraction thin. Provider-specific extras (prompt caching, thinking budgets) stay reachable through escape hatches rather than being averaged away.
