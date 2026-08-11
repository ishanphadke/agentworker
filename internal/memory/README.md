# internal/memory

Self-improving memory, following the MemGPT/Letta architecture. The goal: workers that know more about you and their job next month than they did last month.

What lives here:

- **Memory blocks**: small, character-limited, always-in-context segments (persona, human, task) that the agent edits itself via tools — memory writes are tool calls the agent chooses to make, gated by permissions like everything else.
- **Recall memory**: searchable conversation history beyond the context window, backed by the shared SQLite database.
- **Archival memory**: long-term vector-indexed storage using sqlite-vec in the same database file, paired with FTS5 for hybrid (keyword + semantic) search. This store also serves general RAG over user documents.
- **Sleep-time consolidation**: a background agent, triggered by the scheduler during idle periods, that reorganizes messy incremental memories into clean, dense ones — the "dreaming" pass. A perfect use of idle local hardware.

Embeddings come from the model layer (an `embed` alias, typically an Ollama embedding model).
