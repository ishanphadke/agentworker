# internal/observability

Tracing and metrics for every agent run, following the OpenTelemetry GenAI semantic conventions rather than inventing a schema.

What lives here:

- **Span model**: agent run → LLM call → tool call as nested spans, with `gen_ai.*` attributes (operation name, model, token counts). Trace context propagates across subagent boundaries so a multi-agent run reads as one tree.
- **SQLite exporter**: the local-first default — spans land in the shared database, and the dashboard renders trace trees from there. No collector, no external service, works offline.
- **OTLP export**: the escape hatch for users who already run Jaeger or Grafana; standard OpenTelemetry wiring, off by default.
- **Cost and token accounting**: per-run and per-session token counts (and cost, when a priced provider is used) derived from span attributes — the "what has this worker been doing all week" view.

Everything emits through this package; no other package calls a tracing API directly.
