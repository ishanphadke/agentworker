# internal/memory

Self-improving memory, following the MemGPT/Letta architecture. The goal: workers that know more about you and their job next month than they did last month.

What lives here:

- **Memory blocks**: small, character-limited, always-in-context segments (persona, human, task) that the agent edits itself via tools. Memory writes are tool calls the agent chooses to make, gated by permissions like everything else.
- **Recall memory**: searchable conversation history beyond the context window, backed by the shared SQLite database.
- **Archival memory**: long-term vector-indexed storage using sqlite-vec in the same database file, paired with FTS5 for hybrid (keyword + semantic) search. This store also serves general RAG over user documents.
- **Sleep-time consolidation**: a background agent, triggered by the scheduler during idle periods, that reorganizes messy incremental memories into clean, dense ones — the "dreaming" pass.

Embeddings come from the model layer (an `embed` alias, typically an Ollama embedding model).

## Semantics

- **Blocks are bounded, and overflow is the agent's problem.** A write exceeding a block's character limit fails as a tool error reporting the attempted size against the limit. The agent compacts and retries. A block is never silently truncated: truncation discards the tail and leaves the agent believing the write landed whole.
- **Blocks are always in context. Recall and archival never are.** The two searchable tiers enter the context window only as the result of a search tool call the agent chose to make. That boundary is the point of the hierarchy, and it is what holds context cost flat as stored memory grows.
- **Consolidation never deletes a source.** The dreaming pass writes new consolidated memories and marks the originals superseded. It holds no delete authority. A background agent that can erase memory unattended is one bad generation away from amnesia, with no session present to notice it happened.
- **Supersession is structural.** A superseded memory records an edge to the memory that replaced it, so retrieval excludes dead records by query rather than by convention and any consolidation pass can be audited and reversed. Supersession asserted only in a memory's own prose enforces nothing and ages nothing out.
- **Memory tools are ordinary tools.** They register in the shared registry and supply a `Surface` string per call like every other tool: the block label for a block write, the query text for a search. Nothing here is exempt from the permission engine, and denying the block-write tool yields a worker that reads its memory and never edits it.

## Contracts other packages depend on

- `internal/models`: the `embed` alias. The embedding model and its dimension are part of the archival index's identity, so changing either invalidates every stored vector and forces a re-index rather than a config edit.
- `internal/engine`: memory shares the checkpointer's SQLite file, and blocks are injected into context at node boundaries.
- `internal/permissions`: every memory tool supplies a `Surface` string, per above.
- `internal/scheduler`: the scheduler owns the consolidation trigger. This package exposes the pass as a callable job and never schedules itself.
- `internal/tools`: memory tools live in the shared registry, which is what makes them visible, deniable, and auditable on the same terms as `shell`.
