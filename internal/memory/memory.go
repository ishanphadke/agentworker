// Package memory is the cross-run memory store: what an agent knows on
// Monday that it learned on Friday. This is the store core only. The three
// memory tools, search, and the consolidation pass build on it in later
// slices. Issue #68 holds the design this implements.
//
// Memory lives in its own embedded Dolt database, separate from the
// checkpoint and span SQLite stores. Dolt's version-control surface is
// load-bearing: a long-lived branch is a memory group, a run branch forks
// off the group when a run starts using memory, every write is one Dolt
// commit whose message carries the thread and span seq that produced it,
// and a merge carries a run's beliefs back to the group while preserving
// per-write blame and revert. A failed or abandoned run is discarded, so
// memory obeys checkpoint semantics: a discarded run's beliefs vanish.
//
// # Schema
//
// Two tiers, with the columns held to what the invariants need.
//
//   - blocks is the intro/ tier: small character-limited entries (persona,
//     task, index) keyed by label. There are no provenance columns because
//     Dolt itself is the provenance: dolt_history_blocks and each commit
//     message carry who wrote what and when. Character limits are store
//     configuration rather than a column, because a limit is policy, and
//     policy stored as data would merge and conflict across branches.
//   - records is the archival tier: append-only entries whose primary key
//     is the hash of the write's idempotency key (thread, seq, content),
//     so an identical replay is structurally the same row and no-ops
//     instead of duplicating. Provenance is explicit here (source_thread,
//     source_seq, created_at) because a record outlives the run that wrote
//     it. Supersession is structural: superseded_by points at the
//     replacement, retrieval excludes superseded rows by query, and there
//     is no delete API. Superseding is the only way a record dies.
//     records carries a FULLTEXT index on content for keyword search, and
//     embedding_index holds the identity of the vector tier. The embedding
//     column itself is added by EnsureEmbeddingIndex, because its VECTOR
//     type needs the dimension and the dimension is part of that identity.
//     See search.go for both.
//
// superseded_by carries no FOREIGN KEY constraint. PutRecord writes the
// replacement and the edge in one commit, so the edge cannot dangle, and a
// constraint would only add merge-time constraint machinery on top of the
// conflict detection the store already surfaces.
//
// # Concurrency
//
// Embedded Dolt takes an exclusive lock on the directory, so a store is
// one handle per process with application-serialized writes, mirroring the
// discipline internal/sqlitestore documents for SQLite. Open retries
// under lock contention with backoff instead of failing on first contact,
// bounded by its context. The driver additionally discards sessions
// between pool checkouts, so every operation here runs on its own pinned
// connection and re-selects its branch before touching data.
//
// Reads resolve AS OF 'HEAD': only committed state is ever returned.
// Writes begin by resetting their branch's working set, so anything a
// crashed process left uncommitted is discarded rather than silently
// carried into the next commit.
package memory

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/cenkalti/backoff/v4"
	embedded "github.com/dolthub/driver/v2"
)

// DefaultBlockLimit is the character limit applied to a block whose label
// has no override in Options.BlockLimits.
const DefaultBlockLimit = 2000

// dbName is the single Dolt database a store manages inside its directory.
const dbName = "memory"

// holderName is the file a Store writes into its directory naming the
// process that holds the directory's exclusive lock, so the next opener
// can name the holder and fail fast instead of backing off for the whole
// MaxElapsedTime when the lock is held by a live process for its
// lifetime (a "memory serve", or a run mid-flight). It is advisory: the
// Dolt lock is the real one, and a stale file is ignored.
const holderName = ".holder"

// holder is what holderName records: the pid and command line of the
// process that took the lock. The command names the holder to a person
// (a "memory serve" versus an "agent run"); the pid says whether it is
// still alive.
type holder struct {
	PID     int    `json:"pid"`
	Command string `json:"command"`
}

// Options configure a Store. The zero value is usable.
type Options struct {
	// CommitName and CommitEmail are the Dolt commit author. They default
	// to "agentworker" and "agentworker@localhost".
	CommitName  string
	CommitEmail string

	// BlockLimit is the default per-block character limit. Zero means
	// DefaultBlockLimit.
	BlockLimit int

	// BlockLimits overrides the limit for specific block labels.
	BlockLimits map[string]int
}

// Store is a handle on one memory database. Embedded Dolt holds an
// exclusive lock on the directory, so a process opens at most one Store
// per directory and all operations serialize on it.
type Store struct {
	// sem is the store lock: a one-slot channel rather than a mutex so
	// that acquiring it can be selected against a context. A call queued
	// behind another operation then returns on cancellation instead of
	// waiting out its turn, and never runs against a dead context.
	sem  chan struct{}
	db   *sql.DB
	opts Options

	// holderPath is <dir>/.holder, the advisory file this handle wrote
	// when it took the lock and removes when it closes. Empty when the
	// file could not be written, so Close does not remove one it did not
	// place.
	holderPath string

	// release gives back a handle OpenShared handed out, and is nil on
	// one from Open, which Close closes outright.
	release func() error
}

// Open opens or creates the memory store in dir. If another handle still
// holds the directory's lock, Open retries with exponential backoff until
// the lock frees or ctx ends, because contention at open is usually a
// previous handle mid-close rather than a real double-open.
func Open(ctx context.Context, dir string, opts Options) (*Store, error) {
	if opts.CommitName == "" {
		opts.CommitName = "agentworker"
	}
	if opts.CommitEmail == "" {
		opts.CommitEmail = "agentworker@localhost"
	}
	if opts.BlockLimit == 0 {
		opts.BlockLimit = DefaultBlockLimit
	}

	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("resolving %s: %w", dir, err)
	}
	holderPath := filepath.Join(abs, holderName)

	// A live holder is named before the driver's backoff runs, not after,
	// which is the whole point: the backoff exists for a previous handle
	// mid-close, seconds at most, and a store held for a process's
	// lifetime would otherwise be waited on for the full MaxElapsedTime
	// only to fail with Dolt's generic message. When no holder file
	// exists, or it names a dead process or this same one, nothing here
	// changes and the open proceeds exactly as before.
	if h, ok := foreignLiveHolder(holderPath); ok {
		return nil, heldBy("memory store", abs, h, holderPath)
	}

	dsn := fmt.Sprintf("file://%s?commitname=%s&commitemail=%s",
		abs, url.QueryEscape(opts.CommitName), url.QueryEscape(opts.CommitEmail))
	cfg, err := embedded.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("parsing dsn for %s: %w", abs, err)
	}
	bo := backoff.NewExponentialBackOff()
	bo.MaxElapsedTime = 30 * time.Second
	watch := &holderWatch{BackOff: bo, path: holderPath}
	cfg.BackOff = watch
	connector, err := embedded.NewConnector(cfg)
	if err != nil {
		return nil, fmt.Errorf("opening %s: %w", abs, err)
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(1)
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		// The retries stopped on a holder, or ctx ended them before a
		// retry could look and the holder is there now: either way the
		// loser names the winner rather than the driver's lock message.
		if watch.held {
			return nil, heldBy("memory store", abs, watch.seen, holderPath)
		}
		if h, ok := foreignLiveHolder(holderPath); ok {
			return nil, heldBy("memory store", abs, h, holderPath)
		}
		return nil, fmt.Errorf("opening %s: %w", abs, err)
	}

	s := &Store{sem: make(chan struct{}, 1), db: db, opts: opts}
	if err := s.init(ctx); err != nil {
		db.Close()
		return nil, err
	}
	// The lock is held now, so name this handle as the holder for the
	// next opener. It is written after init rather than before the open,
	// so it appears only once there is a lock to describe, and a failure
	// to write it is not a failure to open: the file only makes the next
	// opener's error faster and clearer, and its absence falls back to
	// the backoff that was there before.
	if err := writeHolder(holderPath); err == nil {
		s.holderPath = holderPath
	}
	return s, nil
}

// Hold takes the advisory lock on dir for this process and returns the
// release that gives it back. It is the holder file on its own, without
// a Dolt database under it, for a caller that has its own reason to want
// one process at a time over a directory.
//
// The daemon is that caller. One "agentworker up" per home is the same
// claim a Store makes over its directory and for the same reasons: two
// daemons over one home each run the machine's schedule.yaml against
// one schedule-state.json, each housekeep the same stores, and each
// serve the same token, and nothing but a port collision stops them.
//
// what is the word the refusal uses for dir ("home"), and name is
// the holder file inside it. A store and a daemon over the same
// directory hold different files, since they are different claims: the
// store's file describes the Dolt directory lock, which a daemon does
// not take, and the daemon's describes the daemon.
//
// A holder naming a process that is gone is stale rather than a lock,
// as it is for a Store: the crash that left it took the claim with it,
// so it is overwritten. A holder that cannot be written is not a
// failure to hold, also as it is for a Store, since the file makes the
// next process's refusal fast and clear and is not itself the lock: the
// release is then a no-op.
func Hold(what, dir, name string) (release func(), err error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("resolving %s: %w", dir, err)
	}
	path := filepath.Join(abs, name)
	if h, ok := foreignLiveHolder(path); ok {
		return nil, heldBy(what, abs, h, path)
	}
	if err := writeHolder(path); err != nil {
		return func() {}, nil
	}
	return func() { os.Remove(path) }, nil
}

// holderWatch is the backoff Open hands the driver, wrapped so that every
// retry re-reads the holder file first. The file is read once before the
// backoff too, but a holder that took the lock moments ago has not
// written it yet: Open writes it after init, so two processes starting
// together each see no file, and without this the loser would back off
// for the whole MaxElapsedTime and fail with the driver's generic
// message, never naming the winner. A retry that finds a live foreign
// holder keeps it and stops the retries, since a lock held for a
// process's lifetime is not going to free. It is read on the goroutine
// the driver retries on and looked at only once PingContext has
// returned.
type holderWatch struct {
	backoff.BackOff
	path string
	seen holder
	held bool
}

func (w *holderWatch) NextBackOff() time.Duration {
	if h, ok := foreignLiveHolder(w.path); ok {
		w.seen, w.held = h, true
		return backoff.Stop
	}
	return w.BackOff.NextBackOff()
}

func (w *holderWatch) Reset() {
	w.held = false
	w.BackOff.Reset()
}

// heldBy is the error an opener gets for a directory a live process
// holds. what names the thing being held, since the same file guards a
// memory store's Dolt lock and the daemon's home.
//
// It names the holder twice: by the command the file recorded, and by
// what the pid is running now. The two differ when the pid was recycled,
// since a holder that died without removing its file leaves a pid some
// unrelated process may carry today, and signal 0 cannot tell that
// process from the holder. So the first remedy is to check, and to
// remove the file when the pid is not agentworker's; stopping the
// process comes only once it is known to be the holder.
func heldBy(what, dir string, h holder, holderPath string) error {
	return fmt.Errorf("%s %s is held by %s (pid %d, now running %s), which keeps it for its lifetime, so this process cannot take it. Check with \"ps -p %d\" that pid %d is still that agentworker: if it is not, the pid was recycled and %s is stale, so remove the file and retry; if it is, stop that process or point at another %s", what, dir, h.Command, h.PID, commandOf(h.PID), h.PID, h.PID, holderPath, what)
}

// commandOf names what pid is running now, as ps reports it, or
// "unknown" where there is no ps to ask or it cannot say. It is asked
// only for an error message, and bounded so a ps that hangs cannot hold
// an open that has already failed.
func commandOf(pid int) string {
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		return "unknown"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "ps", "-o", "comm=", "-p", strconv.Itoa(pid)).Output()
	name := strings.TrimSpace(string(out))
	if err != nil || name == "" {
		return "unknown"
	}
	return name
}

// foreignLiveHolder reads the holder file and reports the holder when it
// names a live process other than this one. This process's own holder is
// the previous-handle-mid-close case the backoff exists for, and a dead
// holder is a crash that also freed the lock; neither is a holder to
// name.
func foreignLiveHolder(path string) (holder, bool) {
	h, ok := readHolder(path)
	if !ok || h.PID == os.Getpid() || !processAlive(h.PID) {
		return holder{}, false
	}
	return h, true
}

// writeHolder records this process as the directory's lock holder.
func writeHolder(path string) error {
	data, err := json.Marshal(holder{PID: os.Getpid(), Command: strings.Join(os.Args, " ")})
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o600)
}

// readHolder reads the holder file, reporting false when it is absent or
// unreadable. A malformed file, which a crash mid-write can leave, reads
// as no holder rather than as an error: the Dolt lock is the real
// authority, and this file only decides how quickly a doomed open gives
// up.
func readHolder(path string) (holder, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return holder{}, false
	}
	var h holder
	if err := json.Unmarshal(data, &h); err != nil || h.PID <= 0 {
		return holder{}, false
	}
	return h, true
}

// processAlive reports whether pid names a process this machine still
// runs. Signal 0 delivers nothing but performs the existence and
// permission checks: nil means alive, EPERM means alive but owned by
// another user, and anything else (ESRCH) means gone.
func processAlive(pid int) bool {
	p, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	err = p.Signal(syscall.Signal(0))
	return err == nil || errors.Is(err, syscall.EPERM)
}

// init creates the database and schema if missing and commits them on the
// default branch, which every group forks from. A reopen after a crash
// mid-init finds the tables staged but uncommitted and heals by
// committing them here.
func (s *Store) init(ctx context.Context) error {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	stmts := []string{
		"CREATE DATABASE IF NOT EXISTS `" + dbName + "`",
		"USE `" + dbName + "`",
		`CREATE TABLE IF NOT EXISTS blocks (
			label varchar(128) NOT NULL,
			content text NOT NULL,
			PRIMARY KEY (label)
		)`,
		`CREATE TABLE IF NOT EXISTS records (
			id varchar(64) NOT NULL,
			content text NOT NULL,
			source_thread text NOT NULL,
			source_seq int NOT NULL,
			created_at datetime(6) NOT NULL,
			superseded_by varchar(64),
			PRIMARY KEY (id),
			FULLTEXT KEY records_content_ft (content)
		)`,
		`CREATE TABLE IF NOT EXISTS embedding_index (
			id tinyint NOT NULL,
			model varchar(255) NOT NULL,
			dimension int NOT NULL,
			PRIMARY KEY (id)
		)`,
	}
	for _, q := range stmts {
		if _, err := conn.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("initializing schema: %w", err)
		}
	}

	if _, err := commitIfChanged(ctx, conn, "memory schema"); err != nil {
		return fmt.Errorf("committing schema: %w", err)
	}
	return nil
}

// Close releases the store and the directory's lock once any operation
// in flight has finished. On a handle from OpenShared it releases that
// handle, and the store closes with the last of them.
func (s *Store) Close() error {
	if s.release != nil {
		return s.release()
	}
	s.sem <- struct{}{}
	defer func() { <-s.sem }()
	// The holder file is removed before the lock frees, so a fast opener
	// that beats the OS to the freed lock does not read a stale file and
	// name a process that has just let go. A remove that fails leaves an
	// advisory file whose pid is about to die, which the next opener
	// treats as stale anyway.
	if s.holderPath != "" {
		os.Remove(s.holderPath)
	}
	return s.db.Close()
}

// useDB selects the memory database on conn at its default branch.
func useDB(ctx context.Context, conn *sql.Conn) error {
	_, err := conn.ExecContext(ctx, "USE `"+dbName+"`")
	return err
}

// useBranch selects the memory database on conn pinned to ref, which is a
// group name or a run branch. ref is validated before it is spliced into
// the identifier.
func useBranch(ctx context.Context, conn *sql.Conn, ref string) error {
	if err := validateRef(ref); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, "USE `"+dbName+"/"+ref+"`"); err != nil {
		return fmt.Errorf("selecting branch %s: %w", ref, err)
	}
	return nil
}

// withConn runs fn with the store lock held on a connection checked out
// for just this operation. The lock is taken against ctx: a call whose
// context ends while it is queued returns ctx.Err() without ever holding
// the lock, so a cancelled memory tool does not keep its place in line
// and run later against a context that is already dead.
//
// It is the plumbing under withDB, withRef, and withWrite, and nothing
// else calls it: the driver discards sessions between pool checkouts, so
// a fresh connection has no database selected, and an operation built
// directly on withConn could forget the re-select and silently read
// whatever branch the pool last had. The wrappers each re-select before
// fn runs, which is what makes them the safe entry points.
func (s *Store) withConn(ctx context.Context, fn func(conn *sql.Conn) error) error {
	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	case <-ctx.Done():
		return ctx.Err()
	}

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return fn(conn)
}

// withDB runs fn on a connection with the memory database selected at
// its default branch. It serves the branch-set and identity-wide
// operations: creating, forking, merging, discarding, and listing
// branches, and reading or migrating the embedding identity. Single-ref
// data access uses withRef instead. The split is intent, not plumbing:
// which helper a method calls records whether it works on the branch set
// or on one ref's data.
func (s *Store) withDB(ctx context.Context, fn func(conn *sql.Conn) error) error {
	return s.withConn(ctx, func(conn *sql.Conn) error {
		if err := useDB(ctx, conn); err != nil {
			return err
		}
		return fn(conn)
	})
}

// withRef runs fn on a connection pinned to ref, which is a group name
// or a run branch. It serves single-ref data access: the reads and
// searches that touch exactly one branch's data. Branch-set and
// identity-wide operations use withDB instead, and writes go through
// withWrite for the reset hygiene every mutation needs.
func (s *Store) withRef(ctx context.Context, ref string, fn func(conn *sql.Conn) error) error {
	return s.withConn(ctx, func(conn *sql.Conn) error {
		if err := useBranch(ctx, conn, ref); err != nil {
			return err
		}
		return fn(conn)
	})
}

// placeholders renders n comma-separated "?" marks for an IN clause.
func placeholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}

var (
	groupRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	labelRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	refRE   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*(/[A-Za-z0-9][A-Za-z0-9._-]*)*$`)
)

func validateGroup(group string) error {
	if !groupRE.MatchString(group) {
		return fmt.Errorf("invalid group name %q", group)
	}
	// A group is a Dolt branch, and Dolt applies git's ref grammar. The
	// charset above already excludes most of what that grammar rejects
	// ("@{", "//", control characters, a leading "-" or ".", a trailing
	// "/"), but it admits dot placements git forbids, so those are checked
	// here.
	if strings.Contains(group, "..") ||
		strings.HasSuffix(group, ".") ||
		strings.HasSuffix(group, ".lock") {
		return fmt.Errorf("invalid group name %q", group)
	}
	if group == "main" || group == "runs" {
		return fmt.Errorf("group name %q is reserved", group)
	}
	return nil
}

func validateLabel(label string) error {
	if !labelRE.MatchString(label) {
		return fmt.Errorf("invalid block label %q", label)
	}
	return nil
}

func validateRef(ref string) error {
	if !refRE.MatchString(ref) {
		return fmt.Errorf("invalid branch ref %q", ref)
	}
	return nil
}

func (s *Store) blockLimit(label string) int {
	if l, ok := s.opts.BlockLimits[label]; ok {
		return l
	}
	return s.opts.BlockLimit
}
