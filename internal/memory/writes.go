package memory

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"time"
	"unicode/utf8"
)

// Origin says which act of which run produced a write: the engine thread
// and the span seq of the tool call. Together with the written content it
// forms the write's idempotency key, and it is stamped into the commit
// message so every belief links back to the trace that produced it.
type Origin struct {
	Thread string
	Seq    int
}

// WriteResult reports what one write did. A replayed write that changed
// nothing sets NoOp and produced no commit.
type WriteResult struct {
	Commit string
	NoOp   bool
}

// PutBlock writes one intro/ block on run's branch as a single Dolt
// commit. A write whose content exceeds the label's character limit fails
// with a *BlockLimitError and stores nothing: a block is never silently
// truncated. Replaying a write that leaves the block unchanged is a no-op
// rather than a duplicate commit.
func (s *Store) PutBlock(ctx context.Context, run Run, o Origin, label, content string) (WriteResult, error) {
	if err := validateLabel(label); err != nil {
		return WriteResult{}, err
	}
	limit := s.blockLimit(label)
	if size := utf8.RuneCountInString(content); size > limit {
		return WriteResult{}, &BlockLimitError{Label: label, Size: size, Limit: limit}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return WriteResult{}, err
	}
	defer conn.Close()
	if err := beginWrite(ctx, conn, run); err != nil {
		return WriteResult{}, err
	}
	if _, err := conn.ExecContext(ctx,
		"REPLACE INTO blocks (label, content) VALUES (?, ?)", label, content); err != nil {
		return WriteResult{}, fmt.Errorf("writing block %s: %w", label, err)
	}
	msg := fmt.Sprintf("put block %s (thread=%s seq=%d)", label, o.Thread, o.Seq)
	return commitIfChanged(ctx, conn, msg)
}

// PutRecord upserts one archival record on run's branch as a single Dolt
// commit and returns its id. The id is derived from the idempotency key
// (thread, seq, content), so replaying an identical write finds its row
// already present and no-ops without committing. A replay still applies
// its supersedes list, so a write whose row landed without its edges
// completes rather than silently dropping them.
//
// Each id in supersedes must name an existing record that is either live
// or already superseded by this same record, which is a replay landing
// its edge again. An unknown target fails wrapping ErrRecordNotFound. A
// target superseded by a different record fails with an
// *AlreadySupersededError. Valid targets are marked superseded by the new
// record in the same commit. They are never deleted: supersession is the
// only way a record dies, and the edge keeps every consolidation
// auditable and reversible.
//
// Re-asserting content whose own record has been superseded revives that
// record: superseded_by is cleared in a real commit marked re-assert, so
// the belief returns to retrieval under its stable id and the reversal
// stays auditable in history.
func (s *Store) PutRecord(ctx context.Context, run Run, o Origin, content string, supersedes ...string) (string, WriteResult, error) {
	if content == "" {
		return "", WriteResult{}, fmt.Errorf("record content is empty")
	}
	id := recordID(o, content)

	s.mu.Lock()
	defer s.mu.Unlock()

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return "", WriteResult{}, err
	}
	defer conn.Close()
	if err := beginWrite(ctx, conn, run); err != nil {
		return "", WriteResult{}, err
	}

	exists, deadBy, err := recordState(ctx, conn, id)
	if err != nil {
		return "", WriteResult{}, err
	}

	seen := make(map[string]bool, len(supersedes))
	for _, old := range supersedes {
		if old == id {
			return "", WriteResult{}, fmt.Errorf("record cannot supersede itself")
		}
		if seen[old] {
			return "", WriteResult{}, fmt.Errorf("duplicate supersede target %s", old)
		}
		seen[old] = true
		oldExists, by, err := recordState(ctx, conn, old)
		if err != nil {
			return "", WriteResult{}, err
		}
		if !oldExists {
			return "", WriteResult{}, fmt.Errorf("%w: superseding %s on %s", ErrRecordNotFound, old, run.Branch)
		}
		if by != "" && by != id {
			return "", WriteResult{}, &AlreadySupersededError{ID: old, By: by}
		}
	}

	msg := fmt.Sprintf("put record %.12s (thread=%s seq=%d)", id, o.Thread, o.Seq)
	switch {
	case !exists:
		created := time.Now().UTC().Format("2006-01-02 15:04:05.000000")
		if _, err := conn.ExecContext(ctx,
			`INSERT INTO records (id, content, source_thread, source_seq, created_at, superseded_by)
			 VALUES (?, ?, ?, ?, ?, NULL)`,
			id, content, o.Thread, o.Seq, created); err != nil {
			return "", WriteResult{}, fmt.Errorf("writing record: %w", err)
		}
	case deadBy != "":
		if _, err := conn.ExecContext(ctx,
			"UPDATE records SET superseded_by = NULL WHERE id = ?", id); err != nil {
			return "", WriteResult{}, fmt.Errorf("re-asserting record %s: %w", id, err)
		}
		msg = fmt.Sprintf("re-assert record %.12s (thread=%s seq=%d)", id, o.Thread, o.Seq)
	}
	// Setting an edge already in place changes nothing, so a complete
	// replay falls through to commitIfChanged's no-op.
	for _, old := range supersedes {
		if _, err := conn.ExecContext(ctx,
			"UPDATE records SET superseded_by = ? WHERE id = ?", id, old); err != nil {
			return "", WriteResult{}, fmt.Errorf("superseding %s: %w", old, err)
		}
	}

	res, err := commitIfChanged(ctx, conn, msg)
	if err != nil {
		return "", WriteResult{}, err
	}
	return id, res, nil
}

// recordState probes the record with id on conn's selected branch. exists
// reports whether the row is present. by names the record superseding it
// and is empty while it is live.
func recordState(ctx context.Context, conn *sql.Conn, id string) (exists bool, by string, err error) {
	var ns sql.NullString
	err = conn.QueryRowContext(ctx,
		"SELECT superseded_by FROM records WHERE id = ?", id).Scan(&ns)
	if err == sql.ErrNoRows {
		return false, "", nil
	}
	if err != nil {
		return false, "", err
	}
	return true, ns.String, nil
}

// beginWrite pins conn to run's branch and resets its working set, so a
// crashed earlier write's uncommitted leftovers are discarded instead of
// riding along in this write's commit.
func beginWrite(ctx context.Context, conn *sql.Conn, run Run) error {
	if err := useBranch(ctx, conn, run.Branch); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, "CALL DOLT_RESET('--hard')"); err != nil {
		return fmt.Errorf("resetting %s: %w", run.Branch, err)
	}
	return nil
}

// commitIfChanged commits the working set as one Dolt commit, or reports
// a no-op when the write changed nothing. Dolt refuses to commit an empty
// diff outright, so the status check is what turns an identical replay
// into a no-op instead of an error.
func commitIfChanged(ctx context.Context, conn *sql.Conn, msg string) (WriteResult, error) {
	var pending int
	if err := conn.QueryRowContext(ctx, "SELECT count(*) FROM dolt_status").Scan(&pending); err != nil {
		return WriteResult{}, err
	}
	if pending == 0 {
		return WriteResult{NoOp: true}, nil
	}
	var hash string
	if err := conn.QueryRowContext(ctx, "CALL DOLT_COMMIT('-A', '-m', ?)", msg).Scan(&hash); err != nil {
		return WriteResult{}, fmt.Errorf("committing: %w", err)
	}
	return WriteResult{Commit: hash}, nil
}

// recordID hashes the idempotency key into the record's primary key. The
// fields are length-framed so no two keys can collide by concatenation.
func recordID(o Origin, content string) string {
	h := sha256.New()
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(len(o.Thread)))
	h.Write(buf[:])
	h.Write([]byte(o.Thread))
	binary.BigEndian.PutUint64(buf[:], uint64(o.Seq))
	h.Write(buf[:])
	h.Write([]byte(content))
	return hex.EncodeToString(h.Sum(nil))
}
