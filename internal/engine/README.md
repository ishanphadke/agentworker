# internal/engine

The state graph engine — the substrate every agent runs on, and the first of the four load-bearing primitives.

What lives here:

- **Graph model**: nodes (a deterministic function or an autonomous agent step), conditional edges, and state reducers that merge each node's output into shared run state.
- **Executor**: runs the graph in super-steps; after every step the full state is checkpointed.
- **Checkpointer**: SQLite-backed snapshots keyed by thread ID. This is what makes runs durable (crash → resume from last step), rewindable, forkable, and pausable — a human-in-the-loop interrupt is just a checkpoint waiting for approval before resuming.
- **Serialization**: the JSON graph format. Code-defined agents, YAML definitions in `agents/`, and (eventually) the visual UI all compile to this same format. This contract is the most important interface in the project — the future React Flow builder is an editor for it, not a second product.

Depends on nothing else in `internal/`. Models, tools, and permissions plug in as node implementations from outside.
