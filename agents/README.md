# agents/

User space. Agent definitions live here as YAML — data, not code.

Each file declares one agent: its model alias, system prompt, tools (native and MCP), memory configuration, permission rules, and optional schedule. Definitions deserialize into the same serializable graph format (internal/engine) that code-defined agents compile to — which is the design decision that makes the future visual builder an editor for these files rather than a second product.

`example.yaml` is the annotated starter agent that `agentworker init` copies into a new installation.

`hello-world.yaml` is the first thing to run on a new installation, and the smallest definition `agentworker agent run` executes end to end, over one builtin function and one native tool. Its first run parks rather than doing anything, which is the quickest way to see the permission system work.

Permission rules are written as strings under `deny:`, `ask:`, and `allow:` keys — either a bare tool name (`shell`, matching every call to it) or a tool scoping a pattern (`update_memory(daily-briefing/block/*)`). A pattern is matched literally against the one string the tool supplies per call, with `*` as the only wildcard and no notion of separators: internal/permissions/README.md has the grammar and a `shell` example of what a prefix pattern does not catch. That grouping deserializes directly into `internal/permissions.ParseRuleSet`, and rules round-trip back to the exact text written here, so what the dashboard shows is what the user typed. An invalid file reports every bad rule at once rather than one per attempt.

Validation: `agentworker agent validate` checks definitions against the published JSON Schema for this format. Schema versioning is taken seriously — these files are the user's property and must survive upgrades.
