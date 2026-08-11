# internal/tools

The tool layer. Every capability an agent has — native functions, MCP servers, generated code — is registered here and dispatched through one chokepoint, which is what makes the permission system airtight.

What lives here:

- **Registry**: native Go tools with JSON Schema parameter definitions, discoverable by the model layer and the future UI's component palette.
- **MCP client**: mounts external MCP servers (stdio for local child processes — the default; Streamable HTTP for remote) and translates their tools, resources, and prompts into registry entries. agentworker is an MCP *host*; this is its integration surface with the whole MCP ecosystem.
- **Code executor**: the code-as-action runtime. Agents emit Python; it runs in an isolated Docker container, never in-process. The host being Go makes this clean — there is no in-process interpreter to be tempted by, and the smolagents lesson (a restricted interpreter is not a security boundary) is enforced by architecture.

Dispatch order for every call: permission check (internal/permissions) → execute → trace span (internal/observability) → result back to the engine.
