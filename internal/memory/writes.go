package memory

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strings"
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

	var res WriteResult
	err := s.withWrite(ctx, run, func(conn *sql.Conn) error {
		if _, err := conn.ExecContext(ctx,
			"REPLACE INTO blocks (label, content) VALUES (?, ?)", label, content); err != nil {
			return fmt.Errorf("writing block %s: %w", label, err)
		}
		msg := fmt.Sprintf("put block %s (thread=%s seq=%d)", label, o.Thread, o.Seq)
		var err error
		res, err = commitIfChanged(ctx, conn, msg)
		return err
	})
	if err != nil {
		return WriteResult{}, err
	}
	return res, nil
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
		return "", WriteResult{}, &BadWriteError{Reason: "record content is empty"}
	}
	id := recordID(o, content)

	var res WriteResult
	err := s.withWrite(ctx, run, func(conn *sql.Conn) error {
		exists, deadBy, err := recordState(ctx, conn, id)
		if err != nil {
			return err
		}
		if err := checkSupersedes(ctx, conn, run, id, supersedes); err != nil {
			return err
		}

		msg := fmt.Sprintf("put record %.12s (thread=%s seq=%d)", id, o.Thread, o.Seq)
		switch {
		case !exists:
			created := time.Now().UTC().Format("2006-01-02 15:04:05.000000")
			if _, err := conn.ExecContext(ctx,
				`INSERT INTO records (id, content, source_thread, source_seq, created_at, superseded_by)
				 VALUES (?, ?, ?, ?, ?, NULL)`,
				id, content, o.Thread, o.Seq, created); err != nil {
				return fmt.Errorf("writing record: %w", err)
			}
		case deadBy != "":
			if _, err := conn.ExecContext(ctx,
				"UPDATE records SET superseded_by = NULL WHERE id = ?", id); err != nil {
				return fmt.Errorf("re-asserting record %s: %w", id, err)
			}
			msg = fmt.Sprintf("re-assert record %.12s (thread=%s seq=%d)", id, o.Thread, o.Seq)
		}
		// Setting an edge already in place changes nothing, so a complete
		// replay falls through to commitIfChanged's no-op.
		if len(supersedes) > 0 {
			args := make([]any, 0, len(supersedes)+1)
			args = append(args, id)
			for _, old := range supersedes {
				args = append(args, old)
			}
			if _, err := conn.ExecContext(ctx,
				"UPDATE records SET superseded_by = ? WHERE id IN ("+placeholders(len(supersedes))+")",
				args...); err != nil {
				return fmt.Errorf("superseding %s: %w", strings.Join(supersedes, ", "), err)
			}
		}

		res, err = commitIfChanged(ctx, conn, msg)
		return err
	})
	if err != nil {
		return "", WriteResult{}, err
	}
	return id, res, nil
}

// checkSupersedes validates every supersede target for a write of id:
// no target is id itself or repeated, every target exists, and none is
// dead by another record's hand. The existence probe is one IN-clause
// SELECT rather than a query per target, and the checks run per target
// in the caller's order, so which target fails first does not vary with
// map iteration. An unknown target fails wrapping ErrRecordNotFound and
// a target superseded by a different record fails with an
// *AlreadySupersededError, exactly as the per-target probes this
// replaces did.
func checkSupersedes(ctx context.Context, conn *sql.Conn, run Run, id string, supersedes []string) error {
	if len(supersedes) == 0 {
		return nil
	}
	args := make([]any, len(supersedes))
	for i, old := range supersedes {
		args[i] = old
	}
	rows, err := conn.QueryContext(ctx,
		"SELECT id, superseded_by FROM records WHERE id IN ("+placeholders(len(supersedes))+")",
		args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	state := make(map[string]string, len(supersedes))
	for rows.Next() {
		var old string
		var by sql.NullString
		if err := rows.Scan(&old, &by); err != nil {
			return err
		}
		state[old] = by.String
	}
	if err := rows.Err(); err != nil {
		return err
	}
	seen := make(map[string]bool, len(supersedes))
	for _, old := range supersedes {
		if old == id {
			return &BadWriteError{Reason: "record cannot supersede itself"}
		}
		if seen[old] {
			return &BadWriteError{Reason: "duplicate supersede target " + old}
		}
		seen[old] = true
		by, ok := state[old]
		if !ok {
			return fmt.Errorf("%w: superseding %s on %s", ErrRecordNotFound, old, run.Branch)
		}
		if by != "" && by != id {
			return &AlreadySupersededError{ID: old, By: by}
		}
	}
	return nil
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

// withWrite runs fn on a connection pinned to run's branch after
// beginWrite's crash hygiene. It is the chokepoint for every write on a
// run branch, as withDB and withRef are for branch-set work and
// single-ref reads.
func (s *Store) withWrite(ctx context.Context, run Run, fn func(conn *sql.Conn) error) error {
	return s.withConn(ctx, func(conn *sql.Conn) error {
		if err := beginWrite(ctx, conn, run); err != nil {
			return err
		}
		return fn(conn)
	})
}

// beginWrite pins conn to run's branch and discards its uncommitted
// working set, so every write starts from the branch's committed head.
func beginWrite(ctx context.Context, conn *sql.Conn, run Run) error {
	if err := useBranch(ctx, conn, run.Branch); err != nil {
		return err
	}
	return resetHard(ctx, conn, run.Branch)
}

// resetHard discards the uncommitted working set of the branch conn is
// pinned to, named again by ref only for the error message. This is the
// crash-hygiene step every mutating path runs right after pinning its
// branch: anything a crashed earlier process left staged is dropped here
// rather than silently riding along in the next commit.
func resetHard(ctx context.Context, conn *sql.Conn, ref string) error {
	if _, err := conn.ExecContext(ctx, "CALL DOLT_RESET('--hard')"); err != nil {
		return fmt.Errorf("resetting %s: %w", ref, err)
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
