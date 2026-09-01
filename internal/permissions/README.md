# internal/permissions

The permission engine — agentworker's clearest differentiator and its security boundary. No open-source framework ships tool-level permissions as a first-class primitive; this package is that primitive.

Pure throughout: no I/O, no clock, no state. A function from a `RuleSet` and a `ToolCall` to a `Decision`.

## Semantics

- **Precedence** is deny → ask → allow, by category and never by specificity: a broad `shell(*)` deny beats an exact `shell(git status)` allow. Rules name a bare tool (`shell`, matching its every call) or scope a pattern within one (`shell(rm *)`).
- **Default ask**: a call matching no rule returns `ask`, not `allow`. Rule sets list only what differs from that default, so a newly mounted MCP server's tools prompt rather than running unattended.
- **Tool visibility**: a bare *deny* rule hides its tool from the agent entirely — the model is never told it exists. Scoped denies hide nothing; the tool stays visible and matching calls are blocked at evaluation.
- **The Surface contract**: patterns match `ToolCall.Surface`, one canonical string the *tool* supplies per call — the full command line for a shell tool, the designated primary argument for others. Structured arguments are never inspected; one string in, one verdict out.
- **Rule strings are the wire format**: `tool` and `tool(pattern)` are what users write in agent YAML, what the CLI prints, and what the dashboard will display and edit. Parsed rules round-trip back to the exact text the user wrote.
- **The pattern grammar** is deliberately tiny and its test table is the specification: `*` matches any run of characters including spaces, `\*` and `\\` are escapes, everything else is literal and case-sensitive. No `?`, no character classes, no separator handling, and no dependencies. Because `*` is literal and separator-blind, a pattern is an anchored text match on the surface string and not a semantic filter on the call: `shell(rm *)` matches `rm -rf /` and none of `sudo rm -rf /`, `cd /tmp && rm -rf /`, or `/bin/rm -rf /`. A prefix pattern means what it looks like over a surface the tool composes in one canonical spelling, like `update_memory(research/block/*)` over `group/tier/label`. Over a free-form command line, the rule that actually holds is a bare deny on the tool.
- **Grants belong to the caller**: "approve for this session" is a session-scoped rule layered into the `RuleSet` before evaluation, never state held here.
- **Everything fails closed**: the zero value of `Verdict` is deny, and a hook that errors denies.

## Hooks: a contract nothing executes yet

`hook.go` declares `Hook`, `HookOutcome`, and `HookResult`, and **nothing runs them**. The tools layer has arrived, and `ToolRunner.Run` in `internal/tools` calls `Evaluate` directly with no hook step in front of it. `Evaluate` itself consults no hooks either. A hook implemented today fires nowhere, so do not design a safety control on top of it: a policy that has to hold now belongs in rules.

The contract is kept so that implementations written now and the dispatch pipeline that eventually runs them agree from day one. Hooks run before rules, `HookDeny` is final, `HookApprove` never overrides a matching deny or ask rule, `HookRewrite` substitutes the call before rules run, and a hook that errors denies. Whether to wire hooks into dispatch or remove them waits on a real caller (agentworker-8of).

## Files

- **`permissions.go`** — `Verdict`, `Rule`, `RuleSet`, `ToolCall`, and `Decision` (verdict plus the causing rule and a human-readable reason for the approvals UI).
- **`match.go`** — the pattern matcher.
- **`parse.go`** — `ParseRule` and `ParseRuleSet`; the deny/ask/allow grouping mirrors agent YAML, and every invalid rule is reported at once rather than one per attempt.
- **`engine.go`** — `Evaluate` and `VisibleTools`.
- **`hook.go`** — the `Hook` interface and its outcomes. Declared and not executed by anything: see the Hooks section above before building on it.

## Contracts other packages depend on

- `internal/tools`: every tool must supply a `Surface` string per call.
- `internal/models`: build the model-visible tool list via `VisibleTools`, never from the registry directly.
- `internal/engine`: an `Ask` verdict is a value, not a workflow — parking the run durably until approval is the engine's job via checkpointing.
- `internal/server`: approval grants become session-scoped rules layered into the `RuleSet` by the caller; grant storage lives outside this package.

Every tool dispatch — native, MCP, or generated code — passes through this package. There is no second path.
