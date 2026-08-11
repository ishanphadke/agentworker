# internal/permissions

The permission engine — agentworker's clearest differentiator. No open-source framework ships tool-level permissions as a first-class primitive; this package is that primitive.

What lives here:

- **Rules engine**: pattern-matched rules over tool calls with strict precedence — deny → ask → allow, deny always winning. Rules can name a bare tool (`shell` — tool hidden from the agent entirely) or scope a pattern within one (`shell(rm *)` — tool visible, matching calls blocked).
- **Ask verdicts**: an `ask` outcome produces a durable approval request (via the engine's checkpointing), so a scheduled 3am job can wait for morning approval rather than failing. Human-in-the-loop is one verdict here, not a separate system.
- **Hooks**: user-supplied programs that run before rule evaluation and can approve, deny, or rewrite a call — the programmatic escape hatch for policies patterns can't express.
- **Grant lifetimes**: per-call, per-session, and durable grants, kept distinct so one approval never silently generalizes.

Every tool dispatch — native, MCP, or generated code — passes through this package. There is no second path.
