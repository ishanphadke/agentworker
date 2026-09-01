package memory

// Search over the records tier, per issue #68: Dolt FULLTEXT for keyword
// search and Dolt vectors for semantic search, both from day one.
//
// # What the embedded driver actually supports, verified
//
// Every claim here was tested against dolthub/driver/v2 in this repo, not
// taken from the docs.
//
//   - FULLTEXT works on the read path: an inline FULLTEXT KEY,
//     MATCH...AGAINST with placeholders, AS OF 'HEAD', and on run
//     branches. Two quirks. A multi-term query returns one row per
//     matched term, and deduplicating with GROUP BY plus MAX trips a data
//     race in the engine's parallel aggregation, so SearchKeyword
//     collapses the duplicates in Go instead.
//   - FULLTEXT does NOT reliably survive a three-way merge. Dolt's merge
//     skips modified pseudo-index tables and relies on a rebuild pass,
//     but the rebuild only fires when the merged records table differs
//     from BOTH sides. When the merge result equals theirs exactly, which
//     is any merge whose records contribution is one-sided while the
//     group moved for another reason, the group keeps its stale pseudo
//     tables and MATCH silently returns nothing. Reproduced empirically;
//     the mechanism is the TableModified skip in dolt's merge.go against
//     the theirsChanged gate in fulltext_rebuild.go. The store therefore
//     rebuilds the index after every merge, see rebuildFulltext.
//   - The VECTOR(N) column type works: the engine itself rejects an
//     insert whose dimension disagrees with the column, NULL is legal,
//     VEC_DISTANCE_L2_SQUARED orders correctly, and vector data survives
//     branch and merge like any other column.
//   - A Dolt vector index is NOT usable for this schema, for two verified
//     reasons. CREATE VECTOR INDEX refuses nullable columns, and records
//     without embeddings must stay legal because keyword-only writers
//     exist. And the indexed read path (IndexedTableAccess in EXPLAIN
//     PLAN) only engages for a bare single-table ORDER BY distance LIMIT:
//     any WHERE filter or join reverts to a TopN scan, and excluding
//     superseded records is exactly such a filter.
//
// So the shipped vector path is the brute-force distance scan over live
// records that #68 accepts at this scale: a TopN over the branch's live
// rows, computed by the engine. If the store outgrows it, the candidates
// are a NOT NULL side table with over-fetching or the SQLite sidecar #68
// defers.
//
// # Index identity
//
// The vector tier's identity is the embedding model name plus dimension,
// stored as data in the embedding_index table rather than as
// configuration, so a config edit cannot silently invalidate every stored
// vector. EnsureEmbeddingIndex establishes the identity and adds the
// embedding column on every branch, because the VECTOR type carries the
// dimension. Changing the identity is ReindexEmbeddings, an explicit
// destructive operation that wipes stored vectors, because vectors from
// different models are not comparable. The migration lands as one
// identical commit per branch; verified that a run branch migrated this
// way still merges into its group cleanly.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// EmbeddingIndex is the identity of the vector tier: which model produced
// the stored vectors and at what dimension. Vectors from a different
// model or dimension are not comparable to the stored ones, so this pair
// gates every embedding write and vector search.
type EmbeddingIndex struct {
	Model     string
	Dimension int
}

// ErrNoEmbeddingIndex reports a vector operation on a store whose
// embedding index has never been configured.
var ErrNoEmbeddingIndex = errors.New("memory: no embedding index configured")

// EmbeddingIndexMismatchError reports an EnsureEmbeddingIndex call whose
// identity disagrees with what the store has recorded. Changing the
// identity invalidates every stored vector, so it requires an explicit
// ReindexEmbeddings call rather than a config edit.
type EmbeddingIndexMismatchError struct {
	Stored   EmbeddingIndex
	Proposed EmbeddingIndex
}

func (e *EmbeddingIndexMismatchError) Error() string {
	return fmt.Sprintf("memory: embedding index is %s/%d but %s/%d was configured; changing it requires ReindexEmbeddings",
		e.Stored.Model, e.Stored.Dimension, e.Proposed.Model, e.Proposed.Dimension)
}

// EmbeddingDimensionError reports a vector whose length disagrees with
// the recorded embedding index. Nothing was stored or searched.
type EmbeddingDimensionError struct {
	Index EmbeddingIndex
	Got   int
}

func (e *EmbeddingDimensionError) Error() string {
	return fmt.Sprintf("memory: vector has %d dimensions but the embedding index %s expects %d",
		e.Got, e.Index.Model, e.Index.Dimension)
}

// KeywordHit is one keyword search result. Score is the FULLTEXT
// relevance, higher is better.
type KeywordHit struct {
	Record
	Score float64
}

// VectorHit is one vector search result. Distance is the squared L2
// distance to the query vector, lower is closer. Squared L2 preserves
// cosine ordering for the unit-normalized vectors embedding models emit.
type VectorHit struct {
	Record
	Distance float64
}

// GetEmbeddingIndex returns the recorded embedding index identity, or
// false when none has been configured.
func (s *Store) GetEmbeddingIndex(ctx context.Context) (EmbeddingIndex, bool, error) {
	var idx EmbeddingIndex
	var ok bool
	err := s.withDB(ctx, func(conn *sql.Conn) error {
		var err error
		idx, ok, err = readEmbeddingIndex(ctx, conn)
		return err
	})
	if err != nil {
		return EmbeddingIndex{}, false, err
	}
	return idx, ok, nil
}

// EnsureEmbeddingIndex records idx as the store's embedding identity and
// adds the embedding column to records on every branch. It is idempotent:
// re-ensuring the recorded identity heals any branch a crash left
// unmigrated and otherwise no-ops. Ensuring a different identity fails
// with a *EmbeddingIndexMismatchError, because changing the identity is
// ReindexEmbeddings, not a config edit.
//
// The guard cannot rely on the default branch alone. A crashed migration
// can leave some branch stamped while the default branch still reads as
// unconfigured, and forks of the stamped branch accept embedding writes
// in that state. So Ensure also scans every branch and refuses with the
// mismatch error when any of them carries a different identity, because
// proceeding would remigrate that branch and silently discard its
// stored vectors.
func (s *Store) EnsureEmbeddingIndex(ctx context.Context, idx EmbeddingIndex) error {
	if err := validateEmbeddingIndex(idx); err != nil {
		return err
	}
	return s.withDB(ctx, func(conn *sql.Conn) error {
		stored, ok, err := readEmbeddingIndex(ctx, conn)
		if err != nil {
			return err
		}
		if ok && stored != idx {
			return &EmbeddingIndexMismatchError{Stored: stored, Proposed: idx}
		}
		branches, err := queryStrings(ctx, conn, "SELECT name FROM dolt_branches ORDER BY name")
		if err != nil {
			return err
		}
		for _, br := range branches {
			if err := useBranch(ctx, conn, br); err != nil {
				return err
			}
			got, ok, err := readEmbeddingIndex(ctx, conn)
			if err != nil {
				return err
			}
			if ok && got != idx {
				return &EmbeddingIndexMismatchError{Stored: got, Proposed: idx}
			}
		}
		msg := fmt.Sprintf("embedding index %s/%d", idx.Model, idx.Dimension)
		return migrateEmbeddings(ctx, conn, idx, false, msg)
	})
}

// ReindexEmbeddings replaces the embedding index identity with idx and
// wipes every stored vector on every branch, because vectors from a
// different model or dimension are not comparable. Records and their
// content are untouched. UnembeddedRecords then lists every live record
// and the caller re-embeds them with PutRecordEmbedding.
func (s *Store) ReindexEmbeddings(ctx context.Context, idx EmbeddingIndex) error {
	if err := validateEmbeddingIndex(idx); err != nil {
		return err
	}
	return s.withDB(ctx, func(conn *sql.Conn) error {
		msg := fmt.Sprintf("reindex embeddings %s/%d", idx.Model, idx.Dimension)
		return migrateEmbeddings(ctx, conn, idx, true, msg)
	})
}

// PutRecordEmbedding stores the embedding for record id on run's branch
// as a single Dolt commit. The vector's length must match the recorded
// embedding index, or the write fails with a *EmbeddingDimensionError and
// stores nothing. Replaying an identical write is a no-op.
func (s *Store) PutRecordEmbedding(ctx context.Context, run Run, o Origin, id string, vec []float32) (WriteResult, error) {
	var res WriteResult
	err := s.withWrite(ctx, run, func(conn *sql.Conn) error {
		idx, ok, err := readEmbeddingIndex(ctx, conn)
		if err != nil {
			return err
		}
		if !ok {
			return ErrNoEmbeddingIndex
		}
		if len(vec) != idx.Dimension {
			return &EmbeddingDimensionError{Index: idx, Got: len(vec)}
		}
		exists, _, err := recordState(ctx, conn, id)
		if err != nil {
			return err
		}
		if !exists {
			return fmt.Errorf("%w: %s on %s", ErrRecordNotFound, id, run.Branch)
		}
		if _, err := conn.ExecContext(ctx,
			"UPDATE records SET embedding = STRING_TO_VECTOR(?) WHERE id = ?",
			vecJSON(vec), id); err != nil {
			return fmt.Errorf("embedding record %s: %w", id, err)
		}
		msg := fmt.Sprintf("embed record %.12s (thread=%s seq=%d)", id, o.Thread, o.Seq)
		res, err = commitIfChanged(ctx, conn, msg)
		return err
	})
	if err != nil {
		return WriteResult{}, err
	}
	return res, nil
}

// UnembeddedRecords returns the live records on ref that carry no
// embedding, oldest first: the records a keyword-only writer stored, or
// that predate the embedding index, which SearchVector can never surface
// and nothing else can enumerate. Superseded records are excluded, same
// as Records, because retrieval never resurrects them and a vector on one
// would change nothing. Each Record carries the id and the content to
// embed, so the result feeds PutRecordEmbedding directly. A store with no
// embedding index reports ErrNoEmbeddingIndex, as SearchVector does,
// because the question has no answer until EnsureEmbeddingIndex runs.
//
// Draining the set is an explicit pass by whoever holds an embedder
// (init after EnsureEmbeddingIndex, ingest, the re-embed after
// ReindexEmbeddings), on its own run branch like any other write.
// update_memory does not backfill unembedded records it encounters. A
// tool write is one commit on the calling run's branch whose footprint
// is fixed by its own arguments and idempotency key, and a backfill
// riding on it would make that footprint depend on the corpus, charge
// the embedder per call for work the call never asked for, vanish with
// the run on discard, and set two concurrent runs up to race on the same
// cells at merge. Keeping it explicit is also what makes a keyword-only
// degradation honest: a record written bare while the embedder is down
// is found by this query and repaired by the next pass, not by an agent
// choosing to write again.
func (s *Store) UnembeddedRecords(ctx context.Context, ref string) ([]Record, error) {
	var out []Record
	err := s.withRef(ctx, ref, func(conn *sql.Conn) error {
		_, ok, err := readEmbeddingIndex(ctx, conn)
		if err != nil {
			return err
		}
		if !ok {
			return ErrNoEmbeddingIndex
		}
		rows, err := conn.QueryContext(ctx,
			`SELECT id, content, source_thread, source_seq, created_at, superseded_by
			FROM records AS OF 'HEAD'
			WHERE superseded_by IS NULL AND embedding IS NULL
			ORDER BY created_at, id`)
		if err != nil {
			return fmt.Errorf("listing unembedded records on %s: %w", ref, err)
		}
		defer rows.Close()
		for rows.Next() {
			r, err := scanRecord(rows.Scan)
			if err != nil {
				return err
			}
			out = append(out, r)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// SearchKeyword returns the live records on ref whose content matches
// query by FULLTEXT relevance, best first. Superseded records are
// excluded, same as Records. A query matching nothing returns no hits.
func (s *Store) SearchKeyword(ctx context.Context, ref, query string, limit int) ([]KeywordHit, error) {
	var out []KeywordHit
	err := s.withRef(ctx, ref, func(conn *sql.Conn) error {
		var err error
		out, err = searchKeywordOn(ctx, conn, ref, query, limit)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// searchKeywordOn is SearchKeyword on a conn already pinned to ref, for
// callers that hold the store lock.
//
// The search runs in two steps. The MATCH query selects only ids and
// relevance, so a common term never drags every matching row's content
// across the driver, and a second query fetches the full columns for
// just the ranked winners. Both steps read AS OF 'HEAD' on the same
// pinned conn under the store lock, so they see one snapshot and the
// second step cannot resurrect a row the first step excluded.
//
// Deduplication and the limit happen in Go rather than in SQL. A
// multi-term MATCH through the embedded driver returns one row per
// matched term, and the natural fix, GROUP BY with MAX over the
// relevance, trips a data race inside the engine: the parallel GROUP BY
// executor evaluates the shared MatchAgainst expression state from
// several goroutines at once (caught under -race, in the pseudo-index
// TupleBuilder). The duplicate rows are bounded by the term count, so
// collapsing them client-side costs nothing at this scale.
func searchKeywordOn(ctx context.Context, conn *sql.Conn, ref, query string, limit int) ([]KeywordHit, error) {
	if query == "" {
		return nil, fmt.Errorf("keyword query is empty")
	}
	if limit < 1 {
		return nil, fmt.Errorf("search limit must be positive, got %d", limit)
	}
	rows, err := conn.QueryContext(ctx,
		`SELECT id, MATCH(content) AGAINST (?) AS score
		FROM records AS OF 'HEAD'
		WHERE MATCH(content) AGAINST (?) AND superseded_by IS NULL`,
		query, query)
	if err != nil {
		return nil, fmt.Errorf("keyword search on %s: %w", ref, err)
	}
	defer rows.Close()
	var out []KeywordHit
	rank := make(map[string]int)
	for rows.Next() {
		var id string
		var score float64
		if err := rows.Scan(&id, &score); err != nil {
			return nil, err
		}
		if i, ok := rank[id]; ok {
			if score > out[i].Score {
				out[i].Score = score
			}
			continue
		}
		rank[id] = len(out)
		out = append(out, KeywordHit{Record: Record{ID: id}, Score: score})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].ID < out[j].ID
	})
	if len(out) > limit {
		out = out[:limit]
	}
	if len(out) == 0 {
		return nil, nil
	}
	if err := fillHitRecords(ctx, conn, ref, out); err != nil {
		return nil, err
	}
	return out, nil
}

// fillHitRecords fetches the full record columns for the ranked hits in
// one id-list query and fills each hit in place, preserving the ranked
// order the caller established.
func fillHitRecords(ctx context.Context, conn *sql.Conn, ref string, hits []KeywordHit) error {
	at := make(map[string]int, len(hits))
	args := make([]any, len(hits))
	for i, h := range hits {
		at[h.ID] = i
		args[i] = h.ID
	}
	q := `SELECT id, content, source_thread, source_seq, created_at, superseded_by
		FROM records AS OF 'HEAD'
		WHERE id IN (` + placeholders(len(hits)) + `)`
	rows, err := conn.QueryContext(ctx, q, args...)
	if err != nil {
		return fmt.Errorf("fetching keyword hits on %s: %w", ref, err)
	}
	defer rows.Close()
	found := 0
	for rows.Next() {
		r, err := scanRecord(rows.Scan)
		if err != nil {
			return err
		}
		if i, ok := at[r.ID]; ok {
			hits[i].Record = r
			found++
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if found != len(hits) {
		return fmt.Errorf("keyword search on %s: %d of %d ranked hits missing on refetch", ref, len(hits)-found, len(hits))
	}
	return nil
}

// SearchVector returns the live records on ref nearest to queryVec by
// squared L2 distance, closest first. Superseded records and records
// without embeddings are excluded. The caller produces queryVec with the
// same model the embedding index records; its length must match the
// recorded dimension.
func (s *Store) SearchVector(ctx context.Context, ref string, queryVec []float32, limit int) ([]VectorHit, error) {
	var out []VectorHit
	err := s.withRef(ctx, ref, func(conn *sql.Conn) error {
		var err error
		out, err = searchVectorOn(ctx, conn, ref, queryVec, limit)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// searchVectorOn is SearchVector on a conn already pinned to ref, for
// callers that hold the store lock.
func searchVectorOn(ctx context.Context, conn *sql.Conn, ref string, queryVec []float32, limit int) ([]VectorHit, error) {
	if limit < 1 {
		return nil, fmt.Errorf("search limit must be positive, got %d", limit)
	}
	idx, ok, err := readEmbeddingIndex(ctx, conn)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrNoEmbeddingIndex
	}
	if len(queryVec) != idx.Dimension {
		return nil, &EmbeddingDimensionError{Index: idx, Got: len(queryVec)}
	}
	rows, err := conn.QueryContext(ctx,
		`SELECT id, content, source_thread, source_seq, created_at,
			VEC_DISTANCE_L2_SQUARED(embedding, STRING_TO_VECTOR(?)) AS distance
		FROM records AS OF 'HEAD'
		WHERE superseded_by IS NULL AND embedding IS NOT NULL
		ORDER BY distance, id
		LIMIT ?`, vecJSON(queryVec), limit)
	if err != nil {
		return nil, fmt.Errorf("vector search on %s: %w", ref, err)
	}
	defer rows.Close()
	var out []VectorHit
	for rows.Next() {
		var h VectorHit
		if err := scanHit(rows, &h.Record, &h.Distance); err != nil {
			return nil, err
		}
		out = append(out, h)
	}
	return out, rows.Err()
}

// rrfK is the standard reciprocal rank fusion damping constant.
const rrfK = 60

// SearchHybrid combines keyword and vector search by reciprocal rank
// fusion and returns the fused top records. A queryVec with no elements,
// whether nil or an empty slice such as a decoded empty JSON array,
// degrades to keyword-only, for callers without an embedder. Both legs
// run on one pinned connection under one store lock acquisition, reading
// the same committed HEAD, so a write cannot land between them.
func (s *Store) SearchHybrid(ctx context.Context, ref, query string, queryVec []float32, limit int) ([]Record, error) {
	var kw []KeywordHit
	var vec []VectorHit
	err := s.withRef(ctx, ref, func(conn *sql.Conn) error {
		var err error
		kw, err = searchKeywordOn(ctx, conn, ref, query, limit)
		if err != nil {
			return err
		}
		if len(queryVec) == 0 {
			return nil
		}
		vec, err = searchVectorOn(ctx, conn, ref, queryVec, limit)
		return err
	})
	if err != nil {
		return nil, err
	}
	if len(queryVec) == 0 {
		out := make([]Record, len(kw))
		for i, h := range kw {
			out[i] = h.Record
		}
		return out, nil
	}

	type fused struct {
		rec   Record
		score float64
	}
	byID := make(map[string]*fused, len(kw)+len(vec))
	add := func(rank int, rec Record) {
		f, ok := byID[rec.ID]
		if !ok {
			f = &fused{rec: rec}
			byID[rec.ID] = f
		}
		f.score += 1 / float64(rrfK+rank+1)
	}
	for rank, h := range kw {
		add(rank, h.Record)
	}
	for rank, h := range vec {
		add(rank, h.Record)
	}
	all := make([]*fused, 0, len(byID))
	for _, f := range byID {
		all = append(all, f)
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].score != all[j].score {
			return all[i].score > all[j].score
		}
		return all[i].rec.ID < all[j].rec.ID
	})
	if len(all) > limit {
		all = all[:limit]
	}
	out := make([]Record, len(all))
	for i, f := range all {
		out[i] = f.rec
	}
	return out, nil
}

func validateEmbeddingIndex(idx EmbeddingIndex) error {
	if idx.Model == "" {
		return fmt.Errorf("embedding index needs a model name")
	}
	if idx.Dimension < 1 {
		return fmt.Errorf("embedding index needs a positive dimension, got %d", idx.Dimension)
	}
	return nil
}

// readEmbeddingIndex reads the committed identity on whatever branch conn
// is pinned to.
func readEmbeddingIndex(ctx context.Context, conn *sql.Conn) (EmbeddingIndex, bool, error) {
	var idx EmbeddingIndex
	err := conn.QueryRowContext(ctx,
		"SELECT model, dimension FROM embedding_index AS OF 'HEAD' WHERE id = 1").
		Scan(&idx.Model, &idx.Dimension)
	if err == sql.ErrNoRows {
		return EmbeddingIndex{}, false, nil
	}
	if err != nil {
		return EmbeddingIndex{}, false, fmt.Errorf("reading embedding index: %w", err)
	}
	return idx, true, nil
}

// defaultBranch is the branch the database is created with, which every
// group forks from. It holds the authoritative embedding identity that
// EnsureEmbeddingIndex reads first.
const defaultBranch = "main"

// migrateEmbeddings applies the identity and the embedding column to
// every branch, one commit per branch, so groups and run branches forked
// before the vector tier was configured are searchable too. Identical
// per-branch commits were verified to merge cleanly. wipe drops an
// existing column first, discarding stored vectors; without wipe an
// existing column of the right type is left alone, which is what makes
// re-ensuring heal a crashed migration instead of destroying data.
//
// The default branch migrates first, in its own commit. It holds the
// identity EnsureEmbeddingIndex's guard reads, so a crash partway
// through the loop must leave it stamped before any other branch has
// been touched. The next Ensure then either heals the same identity or
// hits the mismatch guard, never a silently adoptable blank.
func migrateEmbeddings(ctx context.Context, conn *sql.Conn, idx EmbeddingIndex, wipe bool, msg string) error {
	branches, err := queryStrings(ctx, conn, "SELECT name FROM dolt_branches ORDER BY name")
	if err != nil {
		return err
	}
	ordered := make([]string, 0, len(branches))
	for _, br := range branches {
		if br == defaultBranch {
			ordered = append(ordered, br)
		}
	}
	for _, br := range branches {
		if br != defaultBranch {
			ordered = append(ordered, br)
		}
	}
	want := fmt.Sprintf("VECTOR(%d)", idx.Dimension)
	for _, br := range ordered {
		if err := useBranch(ctx, conn, br); err != nil {
			return err
		}
		if err := resetHard(ctx, conn, br); err != nil {
			return err
		}
		colType, has, err := embeddingColumn(ctx, conn)
		if err != nil {
			return err
		}
		if has && (wipe || !strings.EqualFold(colType, want)) {
			if _, err := conn.ExecContext(ctx, "ALTER TABLE records DROP COLUMN embedding"); err != nil {
				return fmt.Errorf("dropping embedding column on %s: %w", br, err)
			}
			has = false
		}
		if !has {
			q := fmt.Sprintf("ALTER TABLE records ADD COLUMN embedding vector(%d) NULL", idx.Dimension)
			if _, err := conn.ExecContext(ctx, q); err != nil {
				return fmt.Errorf("adding embedding column on %s: %w", br, err)
			}
		}
		if _, err := conn.ExecContext(ctx,
			"REPLACE INTO embedding_index (id, model, dimension) VALUES (1, ?, ?)",
			idx.Model, idx.Dimension); err != nil {
			return fmt.Errorf("recording embedding index on %s: %w", br, err)
		}
		if _, err := commitIfChanged(ctx, conn, msg); err != nil {
			return fmt.Errorf("committing migration on %s: %w", br, err)
		}
	}
	return nil
}

// rebuildFulltext regenerates the records FULLTEXT index from the rows
// on the branch conn is pinned to, committing only when the rebuild
// changed anything. Merge calls it because Dolt's three-way merge can
// leave the pseudo-index tables stale, per the package findings above: a
// clean merge then reads as keyword silence, which is worse than an
// error. Dropping and re-adding the index regenerates the pseudo tables
// deterministically, so on a merge Dolt handled correctly the diff is
// empty and no commit is added.
//
// Freshness of this index is owned solely by Merge, which today is the
// only path that advances a group's head. A future head-advancing path,
// group-to-group promotion or an external dolt pull for example, would
// silently skip this rebuild and read as keyword silence. If such a path
// appears, move the rebuild into a shared mergeInto helper every
// head-advancing path calls, or verify index freshness on the read path
// instead.
func rebuildFulltext(ctx context.Context, conn *sql.Conn) error {
	if _, err := conn.ExecContext(ctx,
		"ALTER TABLE records DROP INDEX records_content_ft"); err != nil {
		return fmt.Errorf("dropping fulltext index: %w", err)
	}
	if _, err := conn.ExecContext(ctx,
		"ALTER TABLE records ADD FULLTEXT INDEX records_content_ft (content)"); err != nil {
		return fmt.Errorf("recreating fulltext index: %w", err)
	}
	if _, err := commitIfChanged(ctx, conn, "rebuild fulltext index after merge"); err != nil {
		return fmt.Errorf("committing fulltext rebuild: %w", err)
	}
	return nil
}

// embeddingColumn reports the records embedding column's type on the
// current branch, or false when the column does not exist.
func embeddingColumn(ctx context.Context, conn *sql.Conn) (string, bool, error) {
	rows, err := conn.QueryContext(ctx, "SHOW COLUMNS FROM records LIKE 'embedding'")
	if err != nil {
		return "", false, err
	}
	defer rows.Close()
	if !rows.Next() {
		return "", false, rows.Err()
	}
	var field, typ, null, key string
	var def, extra sql.NullString
	if err := rows.Scan(&field, &typ, &null, &key, &def, &extra); err != nil {
		return "", false, err
	}
	return typ, true, rows.Err()
}

// scanHit scans one search row: the record columns in Records order minus
// superseded_by, which the queries filter to NULL, plus the metric.
func scanHit(rows *sql.Rows, r *Record, metric *float64) error {
	var created any
	if err := rows.Scan(&r.ID, &r.Content, &r.Thread, &r.Seq, &created, metric); err != nil {
		return err
	}
	t, err := asTime(created)
	if err != nil {
		return err
	}
	r.CreatedAt = t
	return nil
}

// vecJSON renders a vector as the JSON array STRING_TO_VECTOR parses.
func vecJSON(vec []float32) string {
	var b strings.Builder
	b.WriteByte('[')
	for i, f := range vec {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatFloat(float64(f), 'g', -1, 32))
	}
	b.WriteByte(']')
	return b.String()
}
