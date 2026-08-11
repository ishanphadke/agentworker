# agents/

User space. Agent definitions live here as YAML — data, not code.

Each file declares one agent: its model alias, system prompt, tools (native and MCP), memory configuration, permission rules, and optional schedule. Definitions deserialize into the same serializable graph format (internal/engine) that code-defined agents compile to — which is the design decision that makes the future visual builder an editor for these files rather than a second product.

`example.yaml` is the annotated starter agent that `agentworker init` copies into a new installation.

Validation: `agentworker agent validate` checks definitions against the published JSON Schema for this format. Schema versioning is taken seriously — these files are the user's property and must survive upgrades.
