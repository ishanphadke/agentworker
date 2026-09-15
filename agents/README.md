# agents/

User space. Agent definitions live here as YAML: data, not code.

Each file declares one graph: the channels its state holds, the nodes that read and write them (function, tool, model, agent, human, subgraph), the edges that say where each node's routes lead, and how long a finished run's checkpoints are kept. The format is internal/engine's, the same serializable graph that code-defined agents compile to, which is the design decision that makes the future visual builder an editor for these files rather than a second product. Which model an alias names, which permission rules apply, and where memory lives are machine-local and never written here: `agentworker init` sets them up under `~/.agentworker/` and `agent run` reads them from there.

`example.yaml` is the annotated reference for the format: every field explained where it is used, in a graph that validates on a stock build and runs once `init` has named a model for `fast`.

`hello-world.yaml` is the first thing to run on a new installation, and what `agentworker init` copies into it: the smallest definition `agentworker agent run` executes end to end, over one builtin function and one native tool, needing no model server. Its first run parks rather than doing anything, which is the quickest way to see the permission system work.

Permission rules are written as strings under `deny:`, `ask:`, and `allow:` keys — either a bare tool name (`shell`, matching every call to it) or a tool scoping a pattern (`update_memory(daily-briefing/block/*)`). A pattern is matched literally against the one string the tool supplies per call, with `*` as the only wildcard and no notion of separators: internal/permissions/README.md has the grammar and a `shell` example of what a prefix pattern does not catch. That grouping deserializes directly into `internal/permissions.ParseRuleSet`, and rules round-trip back to the exact text written here, so what the dashboard shows is what the user typed. An invalid file reports every bad rule at once rather than one per attempt.

Validation: `agentworker agent validate` loads a definition the way `agent run` does and checks it against the runners a stock build ships, so a file that validates is one that will run. The format's JSON Schema is published at internal/engine/schema/agent.v1.schema.json, and schema versioning is taken seriously: these files are the user's property and must survive upgrades.
