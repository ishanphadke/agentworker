# internal/engine

The state graph engine, the substrate every agent runs on and the first of the four load-bearing primitives.

What lives here:

- **Graph model**: nodes (a deterministic function or an autonomous agent step), conditional edges, and state reducers that merge each node's output into shared run state.
- **Executor**: runs the graph in super-steps. After every step the full state is checkpointed.
- **Checkpointer**: SQLite-backed snapshots keyed by thread ID. This is what makes runs durable (a crash costs only the step in flight) and pausable: a human-in-the-loop interrupt is a checkpoint waiting for approval before resuming.
- **Rewind and fork**: `Executor.Rewind` puts a thread back at an earlier step, and `Executor.Fork` copies that step into a thread of its own, which the caller names. Both append rather than delete, so the steps they leave behind stay readable, which is the whole point of retention keeping every checkpoint of a run that failed. A fork of a thread parked on a still-open ask is parked too, keeps the ask's age, and carries the payload its Runner needs to finish the call. Neither will branch from a question the approval machinery has already ruled on: a rewind onto any parked or abandoned checkpoint is refused, and so is a fork of an abandoned checkpoint or of a park the thread has moved past. Both refuse a checkpoint whose fingerprint differs from the definition in hand, the same rule `Approve` applies to an answer, and both refuse one with no fingerprint at all or one that carries an answer: an unstamped checkpoint cannot say what wrote it and branching would record that this graph did, and an answered one is an authorization already spent. That proves the nodes and their wiring match, not that the definition is the same one: the fingerprint leaves out channels, so a definition that differs only there passes the guard and fails at the first write to a channel it does not declare.
- **Serialization**: the JSON graph format. Code-defined agents, YAML definitions in `agents/`, and (eventually) the visual UI all compile to this same format. This contract is the most important interface in the project: the future React Flow builder is an editor for it, not a second product.

Depends on nothing else in `internal/`. Models, tools, and permissions plug in as node implementations from outside.
