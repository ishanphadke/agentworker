# agents/

User space. Agent definitions live here as YAML — data, not code.

Each file declares one agent: its model alias, system prompt, tools (native and MCP), memory configuration, permission rules, and optional schedule. Definitions deserialize into the same serializable graph format (internal/engine) that code-defined agents compile to — which is the design decision that makes the future visual builder an editor for these files rather than a second product.

`example.yaml` is the annotated starter agent that `agentworker init` copies into a new installation.

`shout.yaml` is the smallest definition `agentworker agent run` executes end to end, over one builtin function and one native tool. It is what to run when checking that an installation works.

Permission rules are written as strings under `deny:`, `ask:`, and `allow:` keys — either a bare tool name (`shell`, matching every call to it) or a tool scoping a pattern (`shell(rm *)`). That grouping deserializes directly into `internal/permissions.ParseRuleSet`, and rules round-trip back to the exact text written here, so what the dashboard shows is what the user typed. An invalid file reports every bad rule at once rather than one per attempt.

Validation: `agentworker agent validate` checks definitions against the published JSON Schema for this format. Schema versioning is taken seriously — these files are the user's property and must survive upgrades.
