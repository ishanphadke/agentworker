# internal/permissions

The permission engine — agentworker's clearest differentiator. No open-source framework ships tool-level permissions as a first-class primitive; this package is that primitive.

The package is pure: no I/O, no clock, no state. It is a function from a `RuleSet` and a `ToolCall` to a `Decision`.

What lives here:

- **Rules engine**: pattern-matched rules over tool calls with strict precedence — deny → ask → allow. Precedence is by category and never by specificity, so a broad `shell(*)` deny beats an exact `shell(git status)` allow. Rules name a bare tool (`shell`, matching its every call) or scope a pattern within one (`shell(rm *)`).
- **Default ask**: a call matching no rule at all returns `ask`, not `allow`. Rule sets therefore list only what differs from that default, and a newly mounted MCP server's tools prompt rather than running unattended.
- **Tool visibility**: a bare *deny* rule hides its tool from the agent entirely — the model is never told it exists. Scoped deny rules hide nothing; their tool stays visible and matching calls are blocked at evaluation. `internal/models` must build the tool list it advertises through `VisibleTools`, never from the registry directly.
- **The Surface contract**: a rule's pattern matches `ToolCall.Surface`, one canonical string the *tool* supplies per call — the full command line for a shell tool, the designated primary argument for others. The engine never inspects structured arguments; one string in, one verdict out. Every tool registered in `internal/tools` must supply a Surface.
- **Rule strings are the wire format**: the `tool` and `tool(pattern)` forms are what users write in agent YAML, what the CLI prints, and what the dashboard will display and edit. `ParseRuleSet` takes the same deny/ask/allow grouping the YAML uses, so definitions deserialize directly, and parsed rules round-trip back to the exact string the user wrote.
- **The pattern grammar**: deliberately tiny, and the test table is its specification. `*` matches any run of characters *including spaces*, `\*` and `\\` are escapes, and everything else is literal and case-sensitive. There is no `?`, no character class, no separator handling. Written in-package, so the engine carries no dependencies.
- **Ask verdicts**: `ask` is a value this package returns, not a workflow it runs. Parking the run durably until a human answers is the engine's job via checkpointing, so a scheduled 3am job waits for morning approval rather than failing.
- **Hooks**: user-supplied logic consulted before rule evaluation that can approve, deny, or rewrite a call — the programmatic escape hatch for policies patterns can't express.
- **Grants belong to the caller**: "approve for this session" is a session-scoped rule layered into the `RuleSet` before evaluation, never state held here. Grant storage lives in `internal/server`.

Everything fails closed: the zero value of `Verdict` is deny.

Every tool dispatch — native, MCP, or generated code — passes through this package. There is no second path.
