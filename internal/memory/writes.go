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

// PutRecord appends one archival record on run's branch as a single Dolt
// commit and returns its id. The id is derived from the idempotency key
// (thread, seq, content), so replaying an identical write finds its row
// already present and no-ops without committing.
//
// Each id in supersedes must name an existing live record. Those records
// are marked superseded by the new one in the same commit. They are never
// deleted: supersession is the only way a record dies, and the edge keeps
// every consolidation auditable and reversible.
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

	// The replay check comes before validating supersedes: on a replay the
	// targets are already superseded by this very record, which the
	// validation below would reject.
	var n int
	if err := conn.QueryRowContext(ctx,
		"SELECT count(*) FROM records WHERE id = ?", id).Scan(&n); err != nil {
		return "", WriteResult{}, err
	}
	if n > 0 {
		return id, WriteResult{NoOp: true}, nil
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
		var by sql.NullString
		err := conn.QueryRowContext(ctx,
			"SELECT superseded_by FROM records WHERE id = ?", old).Scan(&by)
		if err == sql.ErrNoRows {
			return "", WriteResult{}, fmt.Errorf("superseding unknown record %s", old)
		}
		if err != nil {
			return "", WriteResult{}, err
		}
		if by.Valid {
			return "", WriteResult{}, fmt.Errorf("record %s is already superseded by %s", old, by.String)
		}
	}

	created := time.Now().UTC().Format("2006-01-02 15:04:05.000000")
	if _, err := conn.ExecContext(ctx,
		`INSERT INTO records (id, content, source_thread, source_seq, created_at, superseded_by)
		 VALUES (?, ?, ?, ?, ?, NULL)`,
		id, content, o.Thread, o.Seq, created); err != nil {
		return "", WriteResult{}, fmt.Errorf("writing record: %w", err)
	}
	for _, old := range supersedes {
		if _, err := conn.ExecContext(ctx,
			"UPDATE records SET superseded_by = ? WHERE id = ?", id, old); err != nil {
			return "", WriteResult{}, fmt.Errorf("superseding %s: %w", old, err)
		}
	}

	msg := fmt.Sprintf("put record %.12s (thread=%s seq=%d)", id, o.Thread, o.Seq)
	res, err := commitIfChanged(ctx, conn, msg)
	if err != nil {
		return "", WriteResult{}, err
	}
	return id, res, nil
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
