# internal/observability

Tracing and metrics for every agent run, following the OpenTelemetry GenAI semantic conventions rather than inventing a schema.

What lives here:

- **Span model**: agent run → LLM call → tool call as nested spans, with `gen_ai.*` attributes (operation name, model, token counts). Trace context propagates across subagent boundaries so a multi-agent run reads as one tree.
- **SQLite exporter**: the local-first default — spans land in the shared database, and the dashboard renders trace trees from there. No collector, no external service, works offline.
- **OTLP export**: the escape hatch for users who already run Jaeger or Grafana; standard OpenTelemetry wiring, off by default.
- **Cost and token accounting**: per-run and per-session token counts (and cost, when a priced provider is used) derived from span attributes — the "what has this worker been doing all week" view.

Everything emits through this package; no other package calls a tracing API directly.

## Current state

Only the tool-call verdict slice below exists in code so far: `Span`, `Recorder`, and `SQLiteRecorder` (`span.go`, `sqlite.go`). Everything else this README describes — the nested agent-run/LLM-call/tool-call span tree, `gen_ai.*` attributes, OTLP export, cost and token accounting — is still aspirational; none of it exists yet. `Span` here is flat and tool-call-only, deliberately not a node in that future tree.

## Permission decisions must be traced

Every tool call emits a span **whatever its verdict** — denied and asked calls included, not only the ones that executed. The instinct when writing dispatch is to trace what runs; that instinct throws away the data permanently.

Each tool-call span carries:

- the tool name and the call's `Surface`
- the permission verdict
- the **structured** identity of the causing rule (`Decision.Rule.String()`), not just the prose `Decision.Reason`
- session id and ordering, so "what did the agent try next after being denied" is reconstructable
- for `ask` verdicts, the human's answer and how long it took

This is a hard requirement, not a nice-to-have. The permission advisor (#7) is entirely retrospective, so a call that goes untraced here is invisible to it forever and no later migration recovers it. The window to get this right closes when `internal/tools` dispatch is written.

`Span` (`span.go`) carries exactly these fields, taking `Rule` straight from `Decision.Rule` rather than re-deriving it. `Recorder.Record` assigns `Seq` and, if unset, `Time`, so a dispatch caller never invents either. `SQLiteRecorder` (`sqlite.go`) is the local-first implementation, one `tool_spans` table, `Rule` stored as `Rule.String()`. For an `ask` verdict, `Record` is meant to be called once resolution is known — the span's `Ask` field is required exactly when `Verdict` is `VerdictAsk` — so dispatch calls it after a parked call's checkpoint resumes with a human answer, not at the moment the question is raised.
