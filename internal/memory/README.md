# internal/memory

Self-improving memory across runs: what an agent knows on Monday that it learned on Friday. The goal is workers that know more about you and their job next month than they did last month. Issue #68 is the design of record and amends the earlier version of this README.

What lives here:

- **The store core** (this package's code today): embedded Dolt via `dolthub/driver/v2`, a library over a directory with no server process. Memory gets its own database, separate from the checkpoint/span SQLite stores, because versioned knowledge and append-heavy operational data have different shapes. Dolt's version control is load-bearing: history, per-belief blame, revert, and three-way merge with conflict detection are bought rather than hand-rolled.
- **Memory blocks**: the `intro/` tier. Small, character-limited entries (persona, task, index) the agent edits itself via tools, gated by permissions like everything else.
- **Archival records**: searchable entries carrying provenance and structural supersession edges. Search over them (Dolt FULLTEXT plus Dolt vector indexes, both from day one) is the next slice.
- **Sleep-time consolidation**: a scheduler-triggered background pass that reorganizes messy incremental memories into clean, dense ones (the "dreaming" pass). It drafts in a budgeted agent loop and commits through a deterministic tool node, on its own run branch.

Embeddings come from the model layer (an `embed` alias, typically an Ollama embedding model).

## Identity and lifecycle

- A long-lived Dolt branch is a **memory group**, the unit of "whose memory this is". Several agents may share a group. Creation is explicit, and group selection is machine-local runtime configuration, never graph YAML.
- A **run branch** forks off the group when a run starts using memory. Every write is one Dolt commit whose message carries the thread id that produced it, which links a belief back to its run. Per-call trace linkage lives outside the commit message: the tool write path deliberately stamps span seq 0 (see the idempotency key below), and every `update_memory` call records an observability span under the same thread id. On success the run merges to the group preserving its individual commits. On failure or abandonment it is discarded: memory obeys checkpoint semantics, and a failed run's beliefs vanish.
- A **merge conflict** between concurrent runs surfaces as a typed error carrying the conflicting keys, with the group untouched and the run branch kept. The tool layer parks it as an ask through the approval inbox.
- Writes carry an idempotency key. The store API keys on (thread, seq, content hash), and the tool write path passes seq 0 on every call, because engine step and span numbers never reach a tool handler and a sequence derived from anything that moves would hand a crash replay a different key than the original write. A tool-written record's key therefore degrades to (thread, content hash): replaying identical content in the same thread is structurally the same row and no-ops instead of committing a duplicate. The cost is that one thread cannot hold two live records with byte-identical content, which the supersession model treats as one belief anyway.
- Embedded Dolt takes an exclusive lock on the directory: one store handle per process, application-serialized writes, the same discipline `internal/sqlitestore` documents for SQLite. Whichever of CLI/daemon exists mediates memory.

## Semantics

- **Blocks are bounded, and overflow is the agent's problem.** A write exceeding a block's character limit fails as a tool error reporting the attempted size against the limit. The agent compacts and retries. A block is never silently truncated: truncation discards the tail and leaves the agent believing the write landed whole.
- **Blocks bootstrap deterministically. Recall and archival enter context only by search.** `load_memory` is placed by the graph author as a tool node at graph entry, feeding the group's `intro/` blocks and index into channels as data, so the bootstrap does not depend on a weak local model choosing to call anything. The searchable tier enters the context window only as the result of a `read_memory` call. That boundary is what holds context cost flat as stored memory grows.
- **Consolidation never deletes a source.** The dreaming pass writes new consolidated memories and marks the originals superseded. It holds no delete authority. A background agent that can erase memory unattended is one bad generation away from amnesia, with no session present to notice it happened. The store exposes no record delete at all: supersession is the only way a record dies.
- **Supersession is structural.** A superseded memory records an edge to the memory that replaced it, so retrieval excludes dead records by query rather than by convention and any consolidation pass can be audited and reversed. Supersession asserted only in a memory's own prose enforces nothing and ages nothing out.
- **A record without a vector is enumerable, and backfilling it is an explicit pass.** Records written before the embedding index existed, or by a keyword-only writer after it, never surface in vector search, and `UnembeddedRecords` lists the live ones on a ref so a half-embedded corpus is detectable rather than silent. Draining that set is a pass by whoever holds the embedder (init after establishing the index, ingest, a re-index), on its own run branch like any other write. It is never a side effect of `update_memory`: a tool write stays one commit whose footprint is fixed by its own arguments and idempotency key, and repairing the corpus does not wait on an agent choosing to write again.
- **Memory tools are ordinary tools.** They register in the shared registry and supply a `Surface` string per call like every other tool: `group/tier/label` for a write, the query text for a search. Nothing here is exempt from the permission engine, and denying the write tool yields a worker that reads its memory and never edits it. Memory tools ship with bundled default-allow rules for own-group writes, so unattended consolidation never parks on a default-ask verdict. The safety model is reversibility, not pre-approval: every write is one revertible commit.
- **Instructions never travel the data path.** `load_memory` returns only data, never instructions. The design (issue #68) also gives the store an application-wide system prompt that the model/agent runner reads and places in the system role, recorded as a span through the `Recorder`, with the prompt surface read-only to agents. That prompt is a designed contract, not a built one: the store does not hold it today and nothing serves it, so do not build against it yet. Tracked as agentworker-01z.

## Contracts other packages depend on

- `internal/models`: the `embed` alias, needed when the search slice lands. The embedding model and its dimension are part of the archival index's identity, so changing either invalidates every stored vector and forces a re-index rather than a config edit.
- `internal/engine`: no shared storage and no engine-side injection. Memory integrates as graph composition: a `load_memory` tool node at entry, a `read_memory` tool node feeding a model node's inputs. Run branches give memory the same fork/discard semantics as checkpoints.
- `internal/permissions`: every memory tool supplies a `Surface` string, per above.
- `internal/scheduler`: the scheduler owns the consolidation trigger. This package exposes the pass as a callable job and never schedules itself.
- `internal/tools`: memory tools live in the shared registry, which is what makes them visible, deniable, and auditable on the same terms as `shell`.

## Building

The embedded Dolt engine depends on `go-icu-regex`, which links the system ICU libraries through cgo and has no bundled fallback. A `replace` directive in `go.mod` points it at `third_party/go-icu-regex`, which is go-mysql-server's own pure-Go implementation of the same API, so `go build` works without ICU headers and without a build tag. MySQL `REGEXP` semantics degrade to Go's `regexp`, which nothing here uses.
