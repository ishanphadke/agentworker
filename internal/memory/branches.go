package memory

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
)

// Run is a handle on one run branch. It is a plain value so it can be
// rebuilt after a restart by calling Fork again with the same group and
// thread, which reuses the existing branch.
type Run struct {
	Group  string
	Thread string
	Branch string
}

// CreateGroup creates the long-lived branch that is the memory group
// named group. It forks from the default branch, which holds only the
// schema. Creating a group that already exists is a no-op, so callers can
// ensure their configured groups exist at startup.
func (s *Store) CreateGroup(ctx context.Context, group string) error {
	if err := validateGroup(group); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := useDB(ctx, conn); err != nil {
		return err
	}
	exists, err := branchExists(ctx, conn, group)
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	if _, err := conn.ExecContext(ctx, "CALL DOLT_BRANCH(?, 'main')", group); err != nil {
		return fmt.Errorf("creating group %s: %w", group, err)
	}
	return nil
}

// Fork creates the run branch for thread off group's current head and
// returns its handle. If the branch already exists, for example when a
// crashed run is rerun, Fork reuses it as is so the run's earlier commits
// survive and replayed writes can no-op against them.
func (s *Store) Fork(ctx context.Context, group, thread string) (Run, error) {
	if err := validateGroup(group); err != nil {
		return Run{}, err
	}
	if thread == "" {
		return Run{}, fmt.Errorf("fork needs a thread id")
	}
	run := Run{Group: group, Thread: thread, Branch: runBranchName(group, thread)}

	s.mu.Lock()
	defer s.mu.Unlock()

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return Run{}, err
	}
	defer conn.Close()
	if err := useDB(ctx, conn); err != nil {
		return Run{}, err
	}
	groupExists, err := branchExists(ctx, conn, group)
	if err != nil {
		return Run{}, err
	}
	if !groupExists {
		return Run{}, fmt.Errorf("unknown memory group %q", group)
	}
	exists, err := branchExists(ctx, conn, run.Branch)
	if err != nil {
		return Run{}, err
	}
	if exists {
		return run, nil
	}
	if _, err := conn.ExecContext(ctx, "CALL DOLT_BRANCH(?, ?)", run.Branch, group); err != nil {
		return Run{}, fmt.Errorf("forking %s off %s: %w", run.Branch, group, err)
	}
	return run, nil
}

// Merge carries run's commits back into its group, fast-forwarding when
// the group has not moved and three-way merging when it has. The run's
// individual commits survive in the group's history, and the run branch
// is deleted afterwards. A collision with what the group accumulated
// since the fork returns a *MergeConflictError naming the conflicting
// keys, with the group untouched and the run branch kept for a retry or
// Discard.
func (s *Store) Merge(ctx context.Context, run Run) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := useBranch(ctx, conn, run.Group); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, "CALL DOLT_RESET('--hard')"); err != nil {
		return fmt.Errorf("resetting group %s: %w", run.Group, err)
	}

	conflicts, err := mergeOnce(ctx, conn, run.Branch)
	if err != nil {
		return fmt.Errorf("merging %s into %s: %w", run.Branch, run.Group, err)
	}
	if conflicts > 0 {
		return harvestConflicts(ctx, conn, run)
	}
	if err := rebuildFulltext(ctx, conn); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, "CALL DOLT_BRANCH('-d', ?)", run.Branch); err != nil {
		return fmt.Errorf("deleting merged branch %s: %w", run.Branch, err)
	}
	return nil
}

// mergeOnce runs DOLT_MERGE and reports how many tables conflicted. Under
// autocommit a conflicted merge is rolled back by the engine before it
// returns, so a nonzero count means the branch state is already clean and
// the conflict details must be re-derived by harvestConflicts.
func mergeOnce(ctx context.Context, conn *sql.Conn, branch string) (int, error) {
	rows, err := conn.QueryContext(ctx, "CALL DOLT_MERGE(?)", branch)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var hash, message string
	var fastForward, conflicts int
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return 0, err
		}
		return 0, fmt.Errorf("merge returned no result")
	}
	if err := rows.Scan(&hash, &fastForward, &conflicts, &message); err != nil {
		return 0, err
	}
	rows.Close()
	if conflicts > 0 {
		return conflicts, nil
	}
	return 0, rows.Err()
}

// harvestConflicts reruns the conflicted merge with autocommit off so the
// conflict tables stay readable, collects the colliding keys, and rolls
// the merge back. The store mutex is held, so nothing can move the group
// between the two merges.
func harvestConflicts(ctx context.Context, conn *sql.Conn, run Run) error {
	if _, err := conn.ExecContext(ctx, "SET @@autocommit = 0"); err != nil {
		return err
	}
	rows, err := conn.QueryContext(ctx, "CALL DOLT_MERGE(?)", run.Branch)
	if err != nil {
		return fmt.Errorf("reproducing conflicted merge of %s: %w", run.Branch, err)
	}
	rows.Close()

	tables, err := queryStrings(ctx, conn, "SELECT `table` FROM dolt_conflicts ORDER BY `table`")
	if err != nil {
		return err
	}
	mc := &MergeConflictError{Group: run.Group, Branch: run.Branch}
	for _, table := range tables {
		var q string
		switch table {
		case "blocks":
			q = "SELECT coalesce(our_label, their_label, base_label) FROM dolt_conflicts_blocks"
		case "records":
			q = "SELECT coalesce(our_id, their_id, base_id) FROM dolt_conflicts_records"
		default:
			mc.Keys = append(mc.Keys, ConflictKey{Table: table})
			continue
		}
		keys, err := queryStrings(ctx, conn, q)
		if err != nil {
			return err
		}
		for _, k := range keys {
			mc.Keys = append(mc.Keys, ConflictKey{Table: table, Key: k})
		}
	}
	if _, err := conn.ExecContext(ctx, "ROLLBACK"); err != nil {
		return err
	}
	sort.Slice(mc.Keys, func(i, j int) bool {
		if mc.Keys[i].Table != mc.Keys[j].Table {
			return mc.Keys[i].Table < mc.Keys[j].Table
		}
		return mc.Keys[i].Key < mc.Keys[j].Key
	})
	return mc
}

// Discard deletes run's branch and everything it committed, which is how
// a failed or abandoned run's beliefs vanish. Discarding a run whose
// branch is already gone is a no-op.
func (s *Store) Discard(ctx context.Context, run Run) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := useDB(ctx, conn); err != nil {
		return err
	}
	exists, err := branchExists(ctx, conn, run.Branch)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	if _, err := conn.ExecContext(ctx, "CALL DOLT_BRANCH('-D', ?)", run.Branch); err != nil {
		return fmt.Errorf("discarding %s: %w", run.Branch, err)
	}
	return nil
}

// runBranchName derives the branch for a thread's run deterministically,
// so a rerun lands on the same branch. The thread id is free-form, so the
// component leads with a hash of the full id and keeps a sanitized slug
// only for human readability.
func runBranchName(group, thread string) string {
	sum := sha256.Sum256([]byte(thread))
	name := "runs/" + group + "/" + hex.EncodeToString(sum[:8])
	slug := sanitizeSlug(thread)
	if slug != "" {
		name += "-" + slug
	}
	return name
}

func sanitizeSlug(thread string) string {
	var b strings.Builder
	for _, r := range thread {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			b.WriteRune(r)
		case r == '.' || r == '_' || r == '-':
			b.WriteRune(r)
		}
		if b.Len() >= 32 {
			break
		}
	}
	return b.String()
}

func branchExists(ctx context.Context, conn *sql.Conn, name string) (bool, error) {
	var n int
	if err := conn.QueryRowContext(ctx,
		"SELECT count(*) FROM dolt_branches WHERE name = ?", name).Scan(&n); err != nil {
		return false, fmt.Errorf("checking branch %s: %w", name, err)
	}
	return n > 0, nil
}

func queryStrings(ctx context.Context, conn *sql.Conn, q string) ([]string, error) {
	rows, err := conn.QueryContext(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}
