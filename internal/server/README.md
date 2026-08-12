# internal/server

The HTTP layer, started by `agentworker up`. Serves both the REST/SSE API and the human-facing dashboard.

What lives here:

- **REST API**: sessions (list, resume, fork), agent runs (start, inspect), agent definitions (CRUD over `agents/`), scheduled jobs (history, next runs), and pending approvals. This API is the contract the future visual UI builds against — design it as if the UI already existed.
- **SSE streaming**: live token and event streams for in-flight runs, mirroring the streaming the model layer consumes.
- **Approvals**: the durable inbox for `ask` verdicts from the permission engine — the place where a paused 3am job waits for a human. This is the reason the server exists early, and it is load-bearing from the first run: unmatched tool calls default to `ask`, so everything a user has not explicitly allowed lands here. Approval grants are stored here too and layered into the rule set as session-scoped rules before evaluation; the permission engine itself holds no grant state.
- **Dashboard**: server-rendered pages (html/template) for sessions, traces, approvals, and job history. Deliberately boring technology; the React Flow builder comes later as a separate frontend once the graph serialization contract is stable, and talks to this same API.

Binds to localhost by default. Auth and reverse-proxy guidance are documentation concerns until multi-user becomes real.
