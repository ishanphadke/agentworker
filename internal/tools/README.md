# internal/tools

The tool layer. Every capability an agent has — native functions, MCP servers, generated code — is registered here and dispatched through one chokepoint, which is what makes the permission system airtight.

What lives here:

- **Registry**: native Go tools with JSON Schema parameter definitions, discoverable by the model layer and the future UI's component palette.
- **MCP client**: mounts external MCP servers (stdio for local child processes — the default; Streamable HTTP for remote) and translates their tools, resources, and prompts into registry entries. agentworker is an MCP *host*; this is its integration surface with the whole MCP ecosystem.
- **Code executor**: the code-as-action runtime. Agents emit Python; it runs in an isolated Docker container, never in-process. The host being Go makes this clean — there is no in-process interpreter to be tempted by, and the smolagents lesson (a restricted interpreter is not a security boundary) is enforced by architecture.

Every registered tool must supply a **Surface** for each call: one canonical string that permission patterns match against — the full command line for the shell tool, a designated primary argument for others. `internal/permissions` matches against this string and never inspects structured arguments, so a tool without a Surface cannot be gated. The registry requires it.

Dispatch order for every call: permission check (internal/permissions) → execute if allowed → trace span (internal/observability) → result back to the engine. The span is emitted whatever the verdict: denied and asked calls are traced too, never dropped for not having run — see [internal/observability](../observability/README.md) for the attributes each span must carry and why losing them is unrecoverable.

## Current state

Only the native-tool slice exists in code so far: `Tool` and `Registry` (`tool.go`) and `ToolRunner`, the `engine.Runner` backend for `KindTool` nodes (`runner.go`). The MCP client and the code executor described above are still aspirational.

`ToolRunner.Run` is the dispatch chokepoint: it builds a `permissions.ToolCall` from the node, calls `permissions.Evaluate`, and on Allow runs the tool and records an Allow span, on Deny records a Deny span and returns a `*DeniedError` (a normal node failure the graph can route around via its error route), and on Ask parks the run.

Parking on Ask needed one small addition to `internal/engine`, since a tool node discovers the need to park from inside its own `Run` call rather than the executor knowing upfront the way it does for a `human` node. `engine.Result.Park` is a Runner's way of asking for the same `StatusAwaitingApproval` state a human node produces. For a parked node that is not `KindHuman`, `engine.Approve` stores the person's decision as an `engine.Answer` on the checkpoint instead of resolving a route itself, and the retried super-step hands it to that one node's `Runner.Run` through context (`engine.AnswerFromContext`). `ToolRunner` uses this to finish the call on resume: running the tool if approved, denying it otherwise. That resumed call is the only place an Ask verdict's span is recorded, since it is the first point a real `AskOutcome` (approved, and how long the wait took) exists. See the doc comments on `engine.Result.Park`, `engine.Answer`, and `ToolRunner.Run` for the full mechanics.

A tool node that parks discards whatever an earlier sibling in the same super-step already computed, and reruns the whole step on resume, `KindTool`'s asking node included. `internal/engine/DESIGN.md` already asks every `tool` node to tolerate a rerun ("Needs idempotency"), so this is within that existing contract, but a sibling with a real side effect forked alongside a node that can ask would see that side effect happen twice. There is no load-time rule yet forbidding that pairing the way `validateHumanForks` forbids a human node from sharing a fork with anything else. Worth a follow-up if a real workflow hits it.
