package memory

import (
	"context"
	"errors"
	"math"
	"testing"
)

func near(a, b float64) bool {
	return math.Abs(a-b) < 1e-3
}

// Invariant: keyword search returns matching live records with relevance
// scores and a non-matching query returns nothing. The multi-term
// deduplication matters: through the embedded driver a raw MATCH returns
// one row per matched term. Watched failing against a stub returning no
// hits.
func TestSearchKeywordHitAndMiss(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "research", "t1")

	skyID, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 1}, "the sky is blue today")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 2}, "grass is green"); err != nil {
		t.Fatal(err)
	}

	hits, err := s.SearchKeyword(ctx, run.Branch, "blue sky", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 {
		t.Fatalf("want exactly one deduplicated hit, got %+v", hits)
	}
	if hits[0].ID != skyID || hits[0].Content != "the sky is blue today" {
		t.Fatalf("wrong hit: %+v", hits[0])
	}
	if hits[0].Score <= 0 {
		t.Fatalf("hit must carry a positive relevance score, got %f", hits[0].Score)
	}
	if hits[0].Thread != "t1" || hits[0].Seq != 1 || hits[0].CreatedAt.IsZero() {
		t.Fatalf("hit lost record provenance: %+v", hits[0])
	}

	miss, err := s.SearchKeyword(ctx, run.Branch, "purple elephants", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(miss) != 0 {
		t.Fatalf("non-matching query must return nothing, got %+v", miss)
	}

	both, err := s.SearchKeyword(ctx, run.Branch, "blue grass", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(both) != 2 {
		t.Fatalf("want both matching records, got %+v", both)
	}
	limited, err := s.SearchKeyword(ctx, run.Branch, "blue grass", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(limited) != 1 {
		t.Fatalf("limit must cap the hits, got %+v", limited)
	}

	if _, err := s.SearchKeyword(ctx, run.Branch, "", 10); err == nil {
		t.Fatal("empty query must be rejected")
	}
	if _, err := s.SearchKeyword(ctx, run.Branch, "blue", 0); err == nil {
		t.Fatal("non-positive limit must be rejected")
	}
}

// Invariant: keyword search excludes superseded records, same as Records.
// Watched failing against a sabotaged query with the supersession filter
// removed.
func TestSearchKeywordExcludesSuperseded(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "research", "t1")

	oldID, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 1}, "the sky is blue")
	if err != nil {
		t.Fatal(err)
	}
	newID, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 2}, "the sky is azure", oldID)
	if err != nil {
		t.Fatal(err)
	}

	hits, err := s.SearchKeyword(ctx, run.Branch, "blue", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 0 {
		t.Fatalf("superseded record leaked into keyword search: %+v", hits)
	}
	hits, err = s.SearchKeyword(ctx, run.Branch, "sky", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].ID != newID {
		t.Fatalf("want only the live replacement, got %+v", hits)
	}
}

// Invariant: vector search orders live records by distance to the query
// vector. The vectors are hand-built with known squared L2 distances, and
// a record without an embedding stays legal and simply never surfaces.
// Watched failing against a stub returning no hits.
func TestSearchVectorNearestOrdering(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "research", "t1")
	if err := s.EnsureEmbeddingIndex(ctx, EmbeddingIndex{Model: "test-embed", Dimension: 2}); err != nil {
		t.Fatal(err)
	}

	ids := make([]string, 3)
	for i, rec := range []struct {
		content string
		vec     []float32
	}{
		{"unit x", []float32{1, 0}},
		{"unit y", []float32{0, 1}},
		{"diagonal", []float32{0.6, 0.8}},
	} {
		id, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: i + 1}, rec.content)
		if err != nil {
			t.Fatal(err)
		}
		res, err := s.PutRecordEmbedding(ctx, run, Origin{Thread: "t1", Seq: i + 1}, id, rec.vec)
		if err != nil {
			t.Fatal(err)
		}
		if res.NoOp || res.Commit == "" {
			t.Fatalf("embedding write must be a real commit, got %+v", res)
		}
		ids[i] = id
	}
	if _, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 4}, "keyword only, no vector"); err != nil {
		t.Fatal(err)
	}

	// Distances from [0.9, 0.1]: unit x 0.02, diagonal 0.58, unit y 1.62.
	hits, err := s.SearchVector(ctx, run.Branch, []float32{0.9, 0.1}, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 2 {
		t.Fatalf("want the two nearest, got %+v", hits)
	}
	if hits[0].ID != ids[0] || hits[1].ID != ids[2] {
		t.Fatalf("wrong nearest ordering: %+v", hits)
	}
	if !near(hits[0].Distance, 0.02) || !near(hits[1].Distance, 0.58) {
		t.Fatalf("wrong distances: %f, %f", hits[0].Distance, hits[1].Distance)
	}

	all, err := s.SearchVector(ctx, run.Branch, []float32{0.9, 0.1}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 3 {
		t.Fatalf("embedding-less record must not surface and embedded ones all must, got %+v", all)
	}
	if all[2].ID != ids[1] || !near(all[2].Distance, 1.62) {
		t.Fatalf("farthest must come last: %+v", all[2])
	}

	// Replaying an identical embedding write is a no-op, not a commit.
	replay, err := s.PutRecordEmbedding(ctx, run, Origin{Thread: "t1", Seq: 1}, ids[0], []float32{1, 0})
	if err != nil {
		t.Fatal(err)
	}
	if !replay.NoOp || replay.Commit != "" {
		t.Fatalf("embedding replay must no-op, got %+v", replay)
	}
}

// Invariant: vector search excludes superseded records even when the dead
// record is nearest. Watched failing against a sabotaged query with the
// supersession filter removed.
func TestSearchVectorExcludesSuperseded(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "research", "t1")
	if err := s.EnsureEmbeddingIndex(ctx, EmbeddingIndex{Model: "test-embed", Dimension: 2}); err != nil {
		t.Fatal(err)
	}

	oldID, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 1}, "draft belief")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutRecordEmbedding(ctx, run, Origin{Thread: "t1", Seq: 1}, oldID, []float32{1, 0}); err != nil {
		t.Fatal(err)
	}
	newID, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 2}, "refined belief", oldID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutRecordEmbedding(ctx, run, Origin{Thread: "t1", Seq: 2}, newID, []float32{0, 1}); err != nil {
		t.Fatal(err)
	}

	// The superseded record sits at distance zero and must still lose.
	hits, err := s.SearchVector(ctx, run.Branch, []float32{1, 0}, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].ID != newID {
		t.Fatalf("superseded record leaked into vector search: %+v", hits)
	}
}

// Invariant: a vector whose dimension disagrees with the recorded
// embedding index is rejected with a typed error, on write and on search,
// and stores nothing. Watched failing against a sabotaged implementation
// with the dimension check removed, which let the engine error surface
// as an untyped failure on write and returned wrong-dimension search
// errors untyped.
func TestEmbeddingDimensionRejected(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "research", "t1")
	if err := s.EnsureEmbeddingIndex(ctx, EmbeddingIndex{Model: "test-embed", Dimension: 2}); err != nil {
		t.Fatal(err)
	}
	id, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 1}, "a fact")
	if err != nil {
		t.Fatal(err)
	}

	_, err = s.PutRecordEmbedding(ctx, run, Origin{Thread: "t1", Seq: 1}, id, []float32{1, 2, 3})
	var dim *EmbeddingDimensionError
	if !errors.As(err, &dim) {
		t.Fatalf("want *EmbeddingDimensionError, got %v", err)
	}
	if dim.Got != 3 || dim.Index.Dimension != 2 || dim.Index.Model != "test-embed" {
		t.Fatalf("wrong error contents: %+v", dim)
	}

	_, err = s.SearchVector(ctx, run.Branch, []float32{1, 2, 3}, 5)
	if !errors.As(err, &dim) {
		t.Fatalf("want *EmbeddingDimensionError from search, got %v", err)
	}

	// The rejected write stored nothing: the record still has no vector.
	hits, err := s.SearchVector(ctx, run.Branch, []float32{1, 0}, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 0 {
		t.Fatalf("rejected embedding write left a vector behind: %+v", hits)
	}

	// Embedding an unknown record is a typed miss.
	_, err = s.PutRecordEmbedding(ctx, run, Origin{Thread: "t1", Seq: 9}, "no-such-id", []float32{1, 0})
	if !errors.Is(err, ErrRecordNotFound) {
		t.Fatalf("want ErrRecordNotFound, got %v", err)
	}
}

// Invariant: the embedding identity is data, and changing it is an
// explicit re-index rather than a config edit. Ensuring a different
// model or dimension fails typed and changes nothing; ReindexEmbeddings
// performs the change and wipes every stored vector. Watched failing
// against a sabotaged EnsureEmbeddingIndex that adopted the new identity
// in place.
func TestEmbeddingIdentityChangeForcesReindex(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "research", "t1")

	first := EmbeddingIndex{Model: "embed-v1", Dimension: 2}
	if err := s.EnsureEmbeddingIndex(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureEmbeddingIndex(ctx, first); err != nil {
		t.Fatalf("re-ensuring the same identity must be a no-op, got %v", err)
	}
	id, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 1}, "a fact")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutRecordEmbedding(ctx, run, Origin{Thread: "t1", Seq: 1}, id, []float32{1, 0}); err != nil {
		t.Fatal(err)
	}

	second := EmbeddingIndex{Model: "embed-v2", Dimension: 3}
	err = s.EnsureEmbeddingIndex(ctx, second)
	var mismatch *EmbeddingIndexMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("want *EmbeddingIndexMismatchError, got %v", err)
	}
	if mismatch.Stored != first || mismatch.Proposed != second {
		t.Fatalf("wrong error contents: %+v", mismatch)
	}

	// The refused ensure changed nothing.
	got, ok, err := s.GetEmbeddingIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !ok || got != first {
		t.Fatalf("identity must be unchanged, got %+v ok=%v", got, ok)
	}
	hits, err := s.SearchVector(ctx, run.Branch, []float32{1, 0}, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 {
		t.Fatalf("stored vectors must survive a refused ensure, got %+v", hits)
	}

	// The explicit re-index adopts the identity and wipes the vectors.
	if err := s.ReindexEmbeddings(ctx, second); err != nil {
		t.Fatal(err)
	}
	got, ok, err = s.GetEmbeddingIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !ok || got != second {
		t.Fatalf("re-index must adopt the new identity, got %+v ok=%v", got, ok)
	}
	hits, err = s.SearchVector(ctx, run.Branch, []float32{0, 0, 1}, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 0 {
		t.Fatalf("old vectors must be wiped by re-index, got %+v", hits)
	}
	var dim *EmbeddingDimensionError
	if _, err := s.PutRecordEmbedding(ctx, run, Origin{Thread: "t1", Seq: 1}, id, []float32{1, 0}); !errors.As(err, &dim) {
		t.Fatalf("old dimension must be rejected after re-index, got %v", err)
	}
	if _, err := s.PutRecordEmbedding(ctx, run, Origin{Thread: "t1", Seq: 1}, id, []float32{0, 0, 1}); err != nil {
		t.Fatalf("new dimension must be accepted after re-index: %v", err)
	}
	hits, err = s.SearchVector(ctx, run.Branch, []float32{0, 0, 1}, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].ID != id {
		t.Fatalf("re-embedded record must surface, got %+v", hits)
	}
	if !near(hits[0].Distance, 0) {
		t.Fatalf("re-embedded distance wrong: %f", hits[0].Distance)
	}
}

// Invariant: a group merge bringing a run's records leaves both search
// paths working on the group, through fast-forward and real three-way
// merges, and configuring embeddings after branches exist migrates those
// branches too. Watched failing against a stub whose searches returned
// nothing everywhere.
func TestSearchAfterMerge(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	runA := testRun(t, s, "g", "ta")

	// The record exists before the vector tier is configured, so the
	// migration must reach the already-forked branches.
	idA, _, err := s.PutRecord(ctx, runA, Origin{Thread: "ta", Seq: 1}, "the sky is blue")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureEmbeddingIndex(ctx, EmbeddingIndex{Model: "test-embed", Dimension: 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutRecordEmbedding(ctx, runA, Origin{Thread: "ta", Seq: 1}, idA, []float32{1, 0}); err != nil {
		t.Fatal(err)
	}
	if err := s.Merge(ctx, runA); err != nil {
		t.Fatal(err)
	}

	hits, err := s.SearchKeyword(ctx, "g", "blue sky", 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].ID != idA {
		t.Fatalf("keyword search must work on the group after merge, got %+v", hits)
	}
	vhits, err := s.SearchVector(ctx, "g", []float32{1, 0}, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(vhits) != 1 || vhits[0].ID != idA {
		t.Fatalf("vector search must work on the group after merge, got %+v", vhits)
	}

	// Two concurrent runs, so the second merge is a real three-way.
	runB, err := s.Fork(ctx, "g", "tb")
	if err != nil {
		t.Fatal(err)
	}
	runC, err := s.Fork(ctx, "g", "tc")
	if err != nil {
		t.Fatal(err)
	}
	idB, _, err := s.PutRecord(ctx, runB, Origin{Thread: "tb", Seq: 1}, "grass is green")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutRecordEmbedding(ctx, runB, Origin{Thread: "tb", Seq: 1}, idB, []float32{0, 1}); err != nil {
		t.Fatal(err)
	}
	idC, _, err := s.PutRecord(ctx, runC, Origin{Thread: "tc", Seq: 1}, "snow is white")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutRecordEmbedding(ctx, runC, Origin{Thread: "tc", Seq: 1}, idC, []float32{0.6, 0.8}); err != nil {
		t.Fatal(err)
	}
	if err := s.Merge(ctx, runB); err != nil {
		t.Fatal(err)
	}
	if err := s.Merge(ctx, runC); err != nil {
		t.Fatal(err)
	}

	hits, err = s.SearchKeyword(ctx, "g", "green grass", 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].ID != idB {
		t.Fatalf("keyword search must see the three-way merged record, got %+v", hits)
	}
	vhits, err = s.SearchVector(ctx, "g", []float32{0.9, 0.1}, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(vhits) != 3 || vhits[0].ID != idA || vhits[1].ID != idC || vhits[2].ID != idB {
		t.Fatalf("vector ordering must span all merged records, got %+v", vhits)
	}
}

// A store without a configured embedding index still does keyword search,
// and vector search reports the missing index typed instead of failing
// on SQL.
func TestSearchVectorUnconfigured(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "g", "t1")

	if _, ok, err := s.GetEmbeddingIndex(ctx); err != nil || ok {
		t.Fatalf("fresh store must have no embedding index, ok=%v err=%v", ok, err)
	}
	id, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 1}, "keyword only fact")
	if err != nil {
		t.Fatal(err)
	}
	hits, err := s.SearchKeyword(ctx, run.Branch, "keyword fact", 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].ID != id {
		t.Fatalf("keyword search must work without a vector tier, got %+v", hits)
	}
	if _, err := s.SearchVector(ctx, run.Branch, []float32{1, 0}, 5); !errors.Is(err, ErrNoEmbeddingIndex) {
		t.Fatalf("want ErrNoEmbeddingIndex, got %v", err)
	}
	if _, err := s.PutRecordEmbedding(ctx, run, Origin{Thread: "t1", Seq: 1}, id, []float32{1, 0}); !errors.Is(err, ErrNoEmbeddingIndex) {
		t.Fatalf("want ErrNoEmbeddingIndex on write, got %v", err)
	}
}

// Invariant: the identity mismatch guard holds even after a crash that
// died between stamping a branch and stamping the default branch. The
// old migration stamped branches in name order, so a crash could leave a
// group stamped while main still read as unconfigured, and vectors could
// then be written through the stamped group's forks. A later ensure with
// a different identity must refuse with the typed mismatch instead of
// silently dropping the embedding column and every stored vector, and
// re-ensuring the stamped identity must still heal. Watched failing on
// the unfixed code, where the second ensure returned nil and wiped the
// stored vector.
func TestEnsureEmbeddingCrashWindowGuard(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	if err := s.CreateGroup(ctx, "g"); err != nil {
		t.Fatal(err)
	}

	// Reconstruct the crash state directly: stamp the group exactly as
	// one loop iteration of the migration would, leaving main untouched.
	first := EmbeddingIndex{Model: "embed-v1", Dimension: 2}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := useBranch(ctx, conn, "g"); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"ALTER TABLE records ADD COLUMN embedding vector(2) NULL",
		"REPLACE INTO embedding_index (id, model, dimension) VALUES (1, 'embed-v1', 2)",
	} {
		if _, err := conn.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := commitIfChanged(ctx, conn, "embedding index embed-v1/2"); err != nil {
		t.Fatal(err)
	}
	conn.Close()
	if _, ok, err := s.GetEmbeddingIndex(ctx); err != nil || ok {
		t.Fatalf("main must still read as unconfigured, ok=%v err=%v", ok, err)
	}

	// A run forked off the stamped group inherits the identity, so
	// embedding writes succeed while main is unstamped.
	run, err := s.Fork(ctx, "g", "t1")
	if err != nil {
		t.Fatal(err)
	}
	id, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 1}, "a fact")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutRecordEmbedding(ctx, run, Origin{Thread: "t1", Seq: 1}, id, []float32{1, 0}); err != nil {
		t.Fatal(err)
	}
	hits, err := s.SearchVector(ctx, run.Branch, []float32{1, 0}, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 {
		t.Fatalf("the stored vector must be searchable before the second ensure, got %+v", hits)
	}

	// The crash window: ensuring a changed identity reads main as
	// unconfigured, and without the branch scan it would remigrate and
	// wipe the group's vectors without an error.
	second := EmbeddingIndex{Model: "embed-v2", Dimension: 3}
	err = s.EnsureEmbeddingIndex(ctx, second)
	var mismatch *EmbeddingIndexMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("ensure across the crash window must refuse typed, got %v", err)
	}
	if mismatch.Stored != first || mismatch.Proposed != second {
		t.Fatalf("wrong mismatch contents: %+v", mismatch)
	}
	hits, err = s.SearchVector(ctx, run.Branch, []float32{1, 0}, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].ID != id {
		t.Fatalf("the refused ensure wiped stored vectors: %+v", hits)
	}

	// Re-ensuring the stamped identity is the heal path: it must still
	// finish the migration and leave the vector intact.
	if err := s.EnsureEmbeddingIndex(ctx, first); err != nil {
		t.Fatalf("re-ensuring the stamped identity must heal, got %v", err)
	}
	got, ok, err := s.GetEmbeddingIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !ok || got != first {
		t.Fatalf("heal must stamp main with the stamped identity, got %+v ok=%v", got, ok)
	}
	hits, err = s.SearchVector(ctx, run.Branch, []float32{1, 0}, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].ID != id {
		t.Fatalf("heal wiped stored vectors: %+v", hits)
	}
}

// Invariant: an empty query vector degrades hybrid search to
// keyword-only exactly like a nil one. Callers that decode an empty JSON
// array get a non-nil zero-length slice, which must not be treated as a
// zero-dimensional vector. Watched failing on the unfixed code, where
// both empty spellings returned an *EmbeddingDimensionError with Got=0.
func TestSearchHybridEmptyVectorDegrades(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "g", "t1")
	if err := s.EnsureEmbeddingIndex(ctx, EmbeddingIndex{Model: "test-embed", Dimension: 2}); err != nil {
		t.Fatal(err)
	}
	id, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 1}, "the sky is blue")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutRecordEmbedding(ctx, run, Origin{Thread: "t1", Seq: 1}, id, []float32{0, 1}); err != nil {
		t.Fatal(err)
	}

	for name, vec := range map[string][]float32{
		"nil":   nil,
		"make":  make([]float32, 0),
		"empty": {},
	} {
		recs, err := s.SearchHybrid(ctx, run.Branch, "blue sky", vec, 5)
		if err != nil {
			t.Fatalf("%s vector must degrade to keyword-only, got error %v", name, err)
		}
		if len(recs) != 1 || recs[0].ID != id {
			t.Fatalf("%s vector degraded wrong: %+v", name, recs)
		}
	}
}

// The two-step keyword path, ids and relevance first and full rows for
// the winners second, must be observationally identical to the single
// query it replaced: same multi-term deduplication, same score ordering
// with the id tie-break, same full record contents, and a small limit
// returning a prefix of the unlimited ranking. Written before the
// restructure and watched passing against the single-query code, then
// kept unchanged.
func TestSearchKeywordTwoStepEquivalence(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "research", "t1")

	contents := []string{
		"alpha beta gamma delta",
		"alpha beta gamma",
		"alpha beta",
		"alpha only here",
		"nothing relevant at all",
	}
	byID := make(map[string]string, len(contents))
	for i, c := range contents {
		id, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: i + 1}, c)
		if err != nil {
			t.Fatal(err)
		}
		byID[id] = c
	}
	staleID, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 10}, "alpha beta gamma stale")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 11}, "replacement without those words", staleID); err != nil {
		t.Fatal(err)
	}

	all, err := s.SearchKeyword(ctx, run.Branch, "alpha beta gamma", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 4 {
		t.Fatalf("want the four live matching records deduplicated, got %+v", all)
	}
	seen := make(map[string]bool)
	for i, h := range all {
		if h.ID == staleID {
			t.Fatalf("superseded record leaked into the ranking: %+v", all)
		}
		if seen[h.ID] {
			t.Fatalf("duplicate hit %s: %+v", h.ID, all)
		}
		seen[h.ID] = true
		if want, ok := byID[h.ID]; !ok || h.Content != want {
			t.Fatalf("hit %s carries wrong content %q", h.ID, h.Content)
		}
		if h.Score <= 0 {
			t.Fatalf("hit %s lost its relevance score: %+v", h.ID, h)
		}
		if h.Thread != "t1" || h.Seq < 1 || h.CreatedAt.IsZero() {
			t.Fatalf("hit %s lost provenance: %+v", h.ID, h)
		}
		if i > 0 {
			prev := all[i-1]
			if h.Score > prev.Score || (h.Score == prev.Score && h.ID < prev.ID) {
				t.Fatalf("ranking order broken at %d: %+v", i, all)
			}
		}
	}

	top, err := s.SearchKeyword(ctx, run.Branch, "alpha beta gamma", 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(top) != 2 {
		t.Fatalf("limit must cap the hits, got %+v", top)
	}
	for i, h := range top {
		if h.ID != all[i].ID || h.Score != all[i].Score || h.Content != all[i].Content {
			t.Fatalf("limited result must be a prefix of the full ranking: %+v vs %+v", top, all)
		}
	}
}

// Hybrid search fuses both paths and degrades to keyword-only without a
// query vector.
func TestSearchHybrid(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "g", "t1")
	if err := s.EnsureEmbeddingIndex(ctx, EmbeddingIndex{Model: "test-embed", Dimension: 2}); err != nil {
		t.Fatal(err)
	}

	kwID, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 1}, "the sky is blue")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutRecordEmbedding(ctx, run, Origin{Thread: "t1", Seq: 1}, kwID, []float32{0, 1}); err != nil {
		t.Fatal(err)
	}
	vecID, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 2}, "quarterly report deadline")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutRecordEmbedding(ctx, run, Origin{Thread: "t1", Seq: 2}, vecID, []float32{1, 0}); err != nil {
		t.Fatal(err)
	}

	// Keyword favors one record, the vector favors the other: fusion
	// must surface both.
	recs, err := s.SearchHybrid(ctx, run.Branch, "blue sky", []float32{1, 0}, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 {
		t.Fatalf("fusion must surface both records, got %+v", recs)
	}
	seen := map[string]bool{recs[0].ID: true, recs[1].ID: true}
	if !seen[kwID] || !seen[vecID] {
		t.Fatalf("fusion lost a record: %+v", recs)
	}

	only, err := s.SearchHybrid(ctx, run.Branch, "blue sky", nil, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(only) != 1 || only[0].ID != kwID {
		t.Fatalf("nil vector must degrade to keyword-only, got %+v", only)
	}

	one, err := s.SearchHybrid(ctx, run.Branch, "blue sky", []float32{1, 0}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(one) != 1 {
		t.Fatalf("limit must cap fused results, got %+v", one)
	}
}

// Invariant: a record written before the vector tier existed, or by a
// keyword-only writer after it, is enumerable as unembedded even though
// SearchVector can never surface it. The lifecycle is the ordinary one
// from agentworker-78h, no crash needed: one run writes with no embedding
// index, the index is established, a second run writes with an embedder.
// The group then holds two records and vector search sees one. Watched
// failing against a sabotaged implementation without the embedding
// filter, which returned both records.
func TestUnembeddedRecordsAfterIndexEstablished(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)

	// Run one: no embedding index exists yet, so the write is keyword-only.
	runA := testRun(t, s, "g", "ta")
	bareID, _, err := s.PutRecord(ctx, runA, Origin{Thread: "ta", Seq: 1}, "written before the vector tier")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Merge(ctx, runA); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UnembeddedRecords(ctx, "g"); !errors.Is(err, ErrNoEmbeddingIndex) {
		t.Fatalf("want ErrNoEmbeddingIndex before the index exists, got %v", err)
	}

	// The index is established over a group that already holds a record.
	if err := s.EnsureEmbeddingIndex(ctx, EmbeddingIndex{Model: "test-embed", Dimension: 2}); err != nil {
		t.Fatal(err)
	}

	// Run two: written with an embedder.
	runB, err := s.Fork(ctx, "g", "tb")
	if err != nil {
		t.Fatal(err)
	}
	embeddedID, _, err := s.PutRecord(ctx, runB, Origin{Thread: "tb", Seq: 1}, "written with an embedder")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutRecordEmbedding(ctx, runB, Origin{Thread: "tb", Seq: 1}, embeddedID, []float32{1, 0}); err != nil {
		t.Fatal(err)
	}
	if err := s.Merge(ctx, runB); err != nil {
		t.Fatal(err)
	}

	recs, err := s.Records(ctx, "g")
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 {
		t.Fatalf("group must hold both records, got %+v", recs)
	}
	hits, err := s.SearchVector(ctx, "g", []float32{1, 0}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].ID != embeddedID {
		t.Fatalf("vector search must see only the embedded record, got %+v", hits)
	}
	bare, err := s.UnembeddedRecords(ctx, "g")
	if err != nil {
		t.Fatal(err)
	}
	if len(bare) != 1 || bare[0].ID != bareID || bare[0].Content != "written before the vector tier" {
		t.Fatalf("want exactly the one unembedded record with its content, got %+v", bare)
	}

	// The enumeration is what makes a backfill possible: a pass embeds
	// what it found on its own run branch and merges, after which nothing
	// is left unembedded and vector search sees both.
	runC, err := s.Fork(ctx, "g", "tc")
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range bare {
		if _, err := s.PutRecordEmbedding(ctx, runC, Origin{Thread: "tc"}, r.ID, []float32{0, 1}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Merge(ctx, runC); err != nil {
		t.Fatal(err)
	}
	bare, err = s.UnembeddedRecords(ctx, "g")
	if err != nil {
		t.Fatal(err)
	}
	if len(bare) != 0 {
		t.Fatalf("backfilled group must have no unembedded records, got %+v", bare)
	}
	hits, err = s.SearchVector(ctx, "g", []float32{1, 0}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 2 {
		t.Fatalf("vector search must see both records after backfill, got %+v", hits)
	}
}

// Invariant: UnembeddedRecords enumerates live records only. A superseded
// record never surfaces in retrieval, so a vector on it changes nothing,
// and a backfill that re-embedded dead records would spend embedder calls
// on beliefs the group has already retired.
func TestUnembeddedRecordsExcludesSuperseded(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "g", "t1")
	if err := s.EnsureEmbeddingIndex(ctx, EmbeddingIndex{Model: "test-embed", Dimension: 2}); err != nil {
		t.Fatal(err)
	}
	oldID, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 1}, "draft belief")
	if err != nil {
		t.Fatal(err)
	}
	newID, _, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: 2}, "refined belief", oldID)
	if err != nil {
		t.Fatal(err)
	}
	bare, err := s.UnembeddedRecords(ctx, run.Branch)
	if err != nil {
		t.Fatal(err)
	}
	if len(bare) != 1 || bare[0].ID != newID {
		t.Fatalf("want only the live unembedded record, got %+v", bare)
	}
}
