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
// rebuilt after a restart: Fork with the same group and thread reuses the
// existing branch, and Merge and Discard derive the branch name from the
// group and thread when Branch is empty, so a hand-built Run{Group,
// Thread} names the same branch Fork created.
type Run struct {
	Group  string
	Thread string
	Branch string
}

// resolveRunBranch names the branch run refers to, deriving it when the
// handle was rebuilt without one. runBranchName is deterministic, so the
// derived name is exactly what Fork created for that group and thread.
func resolveRunBranch(run Run) (string, error) {
	if run.Branch != "" {
		return run.Branch, nil
	}
	if run.Group == "" || run.Thread == "" {
		return "", fmt.Errorf("run handle needs a branch, or a group and thread to derive it")
	}
	return runBranchName(run.Group, run.Thread), nil
}

// CreateGroup creates the long-lived branch that is the memory group
// named group. It forks from the default branch, which holds only the
// schema. Creating a group that already exists is a no-op, so callers can
// ensure their configured groups exist at startup.
func (s *Store) CreateGroup(ctx context.Context, group string) error {
	if err := validateGroup(group); err != nil {
		return err
	}
	return s.withDB(ctx, func(conn *sql.Conn) error {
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
	})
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

	err := s.withDB(ctx, func(conn *sql.Conn) error {
		groupExists, err := branchExists(ctx, conn, group)
		if err != nil {
			return err
		}
		if !groupExists {
			return fmt.Errorf("unknown memory group %q", group)
		}
		exists, err := branchExists(ctx, conn, run.Branch)
		if err != nil {
			return err
		}
		if exists {
			return nil
		}
		if _, err := conn.ExecContext(ctx, "CALL DOLT_BRANCH(?, ?)", run.Branch, group); err != nil {
			return fmt.Errorf("forking %s off %s: %w", run.Branch, group, err)
		}
		return nil
	})
	if err != nil {
		return Run{}, err
	}
	return run, nil
}

// Merge carries run's commits back into its group, fast-forwarding when
// the group has not moved and three-way merging when it has. The run's
// individual commits survive in the group's history, and the run branch
// is deleted afterwards. A collision with what the group accumulated
// since the fork returns a *MergeConflictError naming the conflicting
// keys, with the group untouched and the run branch kept for a retry or
// Discard. Merging a run whose branch is already gone is a no-op.
func (s *Store) Merge(ctx context.Context, run Run) error {
	if run.Group == "" {
		return fmt.Errorf("merge needs the run's group")
	}
	branch, err := resolveRunBranch(run)
	if err != nil {
		return err
	}
	run.Branch = branch

	return s.withDB(ctx, func(conn *sql.Conn) error {
		// The merge commit, the index rebuild, and the branch delete below are
		// separate statements, so a crash can land between them and a
		// completion root then replays the whole Merge. An absent run branch
		// means the run was merged already or never forked, and either way
		// there is nothing left to carry, so the replay no-ops here exactly
		// like Discard does for the same state.
		exists, err := branchExists(ctx, conn, branch)
		if err != nil {
			return err
		}
		if !exists {
			return nil
		}
		if err := useBranch(ctx, conn, run.Group); err != nil {
			return err
		}
		if err := resetHard(ctx, conn, run.Group); err != nil {
			return err
		}

		fastForward, conflicts, err := mergeOnce(ctx, conn, branch)
		if err != nil {
			return fmt.Errorf("merging %s into %s: %w", branch, run.Group, err)
		}
		if conflicts > 0 {
			return harvestConflicts(ctx, conn, run)
		}
		// A fast-forward adopts the run's root wholesale, fulltext pseudo
		// tables included, and the run's own DML kept those current since the
		// fork, so there is nothing stale to rebuild. That shortcut is safe
		// only because three-way merges always rebuild below, which is what
		// keeps every group's index clean at the moment a run forks from it.
		if !fastForward {
			if err := rebuildFulltext(ctx, conn); err != nil {
				return err
			}
		}
		if _, err := conn.ExecContext(ctx, "CALL DOLT_BRANCH('-d', ?)", branch); err != nil {
			return fmt.Errorf("deleting merged branch %s: %w", branch, err)
		}
		return nil
	})
}

// mergeOnce runs DOLT_MERGE and reports whether it fast-forwarded and how
// many tables conflicted. Under autocommit a conflicted merge is rolled
// back by the engine before it returns, so a nonzero count means the
// branch state is already clean and the conflict details must be
// re-derived by harvestConflicts.
//
// The hand-rolled rows loop is deliberate. QueryRowContext is not usable
// here even though it works for other CALL results: Row.Scan returns the
// statement-completion error from its internal Close, and a conflicted
// merge reports its autocommit rollback there (Error 1105) after the row
// has already delivered the conflict count. This loop reads the row and
// ignores Close exactly so that a conflicted merge reports a count
// instead of that error.
func mergeOnce(ctx context.Context, conn *sql.Conn, branch string) (bool, int, error) {
	rows, err := conn.QueryContext(ctx, "CALL DOLT_MERGE(?)", branch)
	if err != nil {
		return false, 0, err
	}
	defer rows.Close()
	var hash, message string
	var fastForward, conflicts int
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return false, 0, err
		}
		return false, 0, fmt.Errorf("merge returned no result")
	}
	if err := rows.Scan(&hash, &fastForward, &conflicts, &message); err != nil {
		return false, 0, err
	}
	rows.Close()
	if conflicts > 0 {
		return false, conflicts, nil
	}
	return fastForward == 1, 0, rows.Err()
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
		// A key is derived rather than stored, so deriving it can fail: a
		// column renamed on one side is absent from the conflict table, and
		// the generated query then names a column that is not there. Losing a
		// key must not cost the caller the typed error or the other tables'
		// keys, so the table degrades to the keyless form. The reason rides
		// along in KeyErrors rather than being dropped, so a keyless table
		// can still say whether it has no primary key or whether deriving
		// one failed.
		keys, err := conflictKeys(ctx, conn, table)
		if err != nil {
			mc.Keys = append(mc.Keys, ConflictKey{Table: table})
			mc.noteKeyError(table, err)
			continue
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

// conflictKeys reads the colliding rows out of table's conflict table and
// renders each one's primary key. The key columns are derived from the
// table itself rather than listed per table here, so a table added to the
// schema later reports a usable key without an edit in this file.
//
// Dolt gives every base column three copies in dolt_conflicts_<table>,
// prefixed our_, their_, and base_, and a row added on one side only
// leaves the other copies NULL, hence the coalesce. Each key column is
// selected as its own result column and the parts are joined in Go, so
// the join can escape its own delimiter.
//
// The result is a non-empty slice or an error. A table with no primary
// key, a key that cannot be read, and a conflict table that lists no rows
// all come back as errors, which leaves the caller one thing to test and
// always a reason to report for a missing key.
func conflictKeys(ctx context.Context, conn *sql.Conn, table string) ([]string, error) {
	cols, err := primaryKeyColumns(ctx, conn, table)
	if err != nil {
		return nil, fmt.Errorf("reading key columns of %s: %w", table, err)
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("deriving a key for %s: %w", table, ErrNoPrimaryKey)
	}
	parts := make([]string, len(cols))
	for i, col := range cols {
		parts[i] = conflictKeyExpr(col)
	}
	q := "SELECT " + strings.Join(parts, ", ") +
		" FROM `dolt_conflicts_" + table + "`"
	rows, err := queryStringRows(ctx, conn, q)
	if err != nil {
		return nil, fmt.Errorf("reading conflicts on %s: %w", table, err)
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("dolt_conflicts_%s reports a conflict but holds no rows", table)
	}
	keys := make([]string, len(rows))
	for i, row := range rows {
		keys[i] = renderConflictKey(row)
	}
	return keys, nil
}

// conflictKeyExpr renders one key column of a conflict table as text,
// preferring our copy, then theirs, then the base.
//
// A binary column is hexed rather than cast. On this engine
// cast(x'00ff10' AS char) is NULL, so casting a key that holds non-UTF-8
// bytes would leave every coalesce arm NULL and collapse every row of the
// table onto the same empty key. hex() also keeps a binary(N) column's
// NUL padding visible instead of trailing it invisibly onto the key.
func conflictKeyExpr(col keyColumn) string {
	arm := func(prefix string) string {
		ref := "`" + prefix + "_" + col.name + "`"
		if binaryKeyType(col.typ) {
			return "hex(" + ref + ")"
		}
		return "cast(" + ref + " AS char)"
	}
	return "coalesce(" + arm("our") + ", " + arm("their") + ", " + arm("base") + ", '')"
}

// binaryKeyType reports whether an information_schema data type holds raw
// bytes, which a cast to char cannot render.
func binaryKeyType(typ string) bool {
	switch strings.ToLower(typ) {
	case "binary", "varbinary", "bit",
		"blob", "tinyblob", "mediumblob", "longblob":
		return true
	}
	return false
}

// conflictKeyEscaper disambiguates a composite key's parts. Without it
// ("x,y","z") and ("x","y,z") both join to "x,y,z", so two rows that
// conflicted separately would carry one key and the caller could not tell
// them apart.
var conflictKeyEscaper = strings.NewReplacer(`\`, `\\`, ",", `\,`)

// renderConflictKey joins one conflicted row's key parts with a comma.
// A single-part key is its part verbatim, which is what keeps every key
// in the store's own schema exactly the value its column holds. Only a
// composite key escapes, because only a composite key has a delimiter to
// be ambiguous about.
func renderConflictKey(parts []string) string {
	if len(parts) == 1 {
		return parts[0]
	}
	escaped := make([]string, len(parts))
	for i, p := range parts {
		escaped[i] = conflictKeyEscaper.Replace(p)
	}
	return strings.Join(escaped, ",")
}

// keyColumn is one primary key column of a conflicted table: its name and
// the data type that decides how conflictKeyExpr renders it.
type keyColumn struct {
	name string
	typ  string
}

// primaryKeyColumns names table's primary key columns in key order on the
// branch conn is pinned to, each with the data type it renders from.
// DATABASE() is the revision-qualified name of that branch, so this reads
// the schema the merge actually conflicted on.
//
// The join onto columns is a LEFT JOIN so that the key columns are still
// whatever statistics reports even if a type does not come back. A column
// with no type renders by the plain cast, which is what it did before
// types were consulted at all, so a gap in columns costs at worst the
// binary rendering and never a whole key component.
func primaryKeyColumns(ctx context.Context, conn *sql.Conn, table string) ([]keyColumn, error) {
	rows, err := queryStringRows(ctx, conn,
		"SELECT s.column_name, c.data_type"+
			" FROM information_schema.statistics s"+
			" LEFT JOIN information_schema.columns c"+
			" ON c.table_schema = s.table_schema AND c.table_name = s.table_name"+
			" AND c.column_name = s.column_name"+
			" WHERE s.table_schema = DATABASE() AND s.table_name = ?"+
			" AND s.index_name = 'PRIMARY'"+
			" ORDER BY s.seq_in_index", table)
	if err != nil {
		return nil, err
	}
	cols := make([]keyColumn, len(rows))
	for i, row := range rows {
		cols[i] = keyColumn{name: row[0], typ: row[1]}
	}
	return cols, nil
}

// Discard deletes run's branch and everything it committed, which is how
// a failed or abandoned run's beliefs vanish. Discarding a run whose
// branch is already gone is a no-op.
func (s *Store) Discard(ctx context.Context, run Run) error {
	branch, err := resolveRunBranch(run)
	if err != nil {
		return err
	}

	return s.withDB(ctx, func(conn *sql.Conn) error {
		exists, err := branchExists(ctx, conn, branch)
		if err != nil {
			return err
		}
		if !exists {
			return nil
		}
		if _, err := conn.ExecContext(ctx, "CALL DOLT_BRANCH('-D', ?)", branch); err != nil {
			return fmt.Errorf("discarding %s: %w", branch, err)
		}
		return nil
	})
}

// RunsForThread lists thread's live run branches across all groups, which
// is the sweep a completion root needs: exactly the branches write-time
// forked for the thread, gone once merged or discarded. A branch name
// encodes the thread only as a hash prefix plus a lossy slug, so the raw
// id is not recoverable from the name. Matching therefore recomputes the
// hash for the given thread, and the returned Runs carry the caller's
// thread. The group and branch are read back from the name exactly.
func (s *Store) RunsForThread(ctx context.Context, thread string) ([]Run, error) {
	if thread == "" {
		return nil, fmt.Errorf("listing runs needs a thread id")
	}
	return s.listRuns(ctx, thread)
}

// Runs lists every live run branch in the store, ordered by branch name.
// The thread id is not recoverable from a branch name, so Thread is left
// empty here; the handles still work with Merge and Discard because
// Branch is set. RunsForThread fills Thread for a known thread.
func (s *Store) Runs(ctx context.Context) ([]Run, error) {
	return s.listRuns(ctx, "")
}

// listRuns reads dolt_branches under runs/ and reconstructs Run values.
// With a thread it keeps only that thread's branches and stamps them with
// it. With "" it keeps every run branch and leaves Thread empty.
func (s *Store) listRuns(ctx context.Context, thread string) ([]Run, error) {
	var names []string
	err := s.withDB(ctx, func(conn *sql.Conn) error {
		var err error
		names, err = queryStrings(ctx, conn,
			"SELECT name FROM dolt_branches WHERE name LIKE 'runs/%' ORDER BY name")
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("listing run branches: %w", err)
	}
	var want string
	if thread != "" {
		want = threadHash(thread)
	}
	var runs []Run
	for _, name := range names {
		group, hash, ok := parseRunBranch(name)
		if !ok {
			continue
		}
		if want != "" && hash != want {
			continue
		}
		runs = append(runs, Run{Group: group, Thread: thread, Branch: name})
	}
	return runs, nil
}

// parseRunBranch splits a run branch name into the group and thread hash
// runBranchName embedded, reporting false for a branch under runs/ the
// store did not name.
func parseRunBranch(name string) (group, hash string, ok bool) {
	rest, found := strings.CutPrefix(name, "runs/")
	if !found {
		return "", "", false
	}
	group, leaf, found := strings.Cut(rest, "/")
	if !found || group == "" || strings.Contains(leaf, "/") {
		return "", "", false
	}
	if len(leaf) < 16 || (len(leaf) > 16 && leaf[16] != '-') {
		return "", "", false
	}
	return group, leaf[:16], true
}

// runBranchName derives the branch for a thread's run deterministically,
// so a rerun lands on the same branch. The thread id is free-form, so the
// component leads with a hash of the full id and keeps a sanitized slug
// only for human readability.
func runBranchName(group, thread string) string {
	name := "runs/" + group + "/" + threadHash(thread)
	slug := sanitizeSlug(thread)
	if slug != "" {
		name += "-" + slug
	}
	return name
}

// threadHash is the fixed-width component that makes a thread's branch
// name unique and lets RunsForThread find it again.
func threadHash(thread string) string {
	sum := sha256.Sum256([]byte(thread))
	return hex.EncodeToString(sum[:8])
}

// sanitizeSlug reduces a free-form thread id to characters legal anywhere
// in a Dolt branch name. Dolt applies git's ref grammar, which rejects
// "..", "@{", components ending in ".lock", trailing dots, and more, so
// the alphabet here excludes "." entirely rather than tracking those
// rules positionally. The remaining rules cannot fire: the slug sits
// after the hash and a "-", never at a component boundary, and the
// alphabet has no "/", "@", "{", or control characters. Collapsing a
// hostile id to little or nothing loses no identity, because the slug is
// cosmetic and uniqueness comes from the hash prefix.
func sanitizeSlug(thread string) string {
	var b strings.Builder
	for _, r := range thread {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			b.WriteRune(r)
		case r == '_' || r == '-':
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

// queryStringRows runs q and renders every column of every row as a
// string, substituting "" for NULL. It is the multi-column companion to
// queryStrings, and it takes its width from the result set so a caller
// building a query column by column does not have to restate the count.
func queryStringRows(ctx context.Context, conn *sql.Conn, q string, args ...any) ([][]string, error) {
	rows, err := conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out [][]string
	for rows.Next() {
		vals := make([]sql.NullString, len(names))
		dest := make([]any, len(names))
		for i := range vals {
			dest[i] = &vals[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		row := make([]string, len(names))
		for i, v := range vals {
			row[i] = v.String
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func queryStrings(ctx context.Context, conn *sql.Conn, q string, args ...any) ([]string, error) {
	rows, err := conn.QueryContext(ctx, q, args...)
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
