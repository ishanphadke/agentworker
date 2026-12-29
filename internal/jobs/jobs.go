// Package jobs is the daemon's saved work queue: every run, resume and
// scheduled pass the daemon is asked for is a row here before it starts,
// so what was waiting when the process stopped is still waiting when it
// starts again. README.md holds the design; cmd/agentworker runs the jobs.
//
// The package stores and orders jobs and knows nothing of what one does.
// A job's payload is the caller's own JSON, never read here.
package jobs

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/ishanphadke/agentworker/internal/sqlitestore"
)

// Status is where a job stands.
type Status string

const (
	// Waiting is saved and not started, or put back to be continued.
	Waiting Status = "waiting"

	// Running is started. A row still saying so when the daemon starts
	// is a job the last one never finished.
	Running Status = "running"

	// Done, Failed and Parked are the three ways a run ends. Parked is a
	// run that stopped to ask a person: this job is over, and the answer
	// arrives as a new one.
	Done   Status = "done"
	Failed Status = "failed"
	Parked Status = "parked"

	// Cancelled is a job the daemon's own stop reached while it ran.
	Cancelled Status = "cancelled"

	// Interrupted is a job that stopped where repeating it could repeat
	// something that already happened. It waits for a person to say.
	Interrupted Status = "interrupted"

	// Abandoned is an interrupted job a person decided against.
	Abandoned Status = "abandoned"
)

// Statuses is every status, in the order a job can reach them.
var Statuses = []Status{Waiting, Running, Done, Failed, Parked, Cancelled, Interrupted, Abandoned}

// Over reports whether nothing further happens to the job by itself. An
// interrupted job counts, since only a person moves it.
func (s Status) Over() bool { return s != Waiting && s != Running }

// Priority orders waiting jobs: the lowest number runs first, and jobs of
// one priority run in the order they were saved.
type Priority int

const (
	// Chat is work a person asked for just now.
	Chat Priority = iota
	// Approved is a run continuing on a person's answer.
	Approved
	// Scheduled is what schedule.yaml fires, and the hourly sweep.
	Scheduled
	// Tidy is memory consolidation, which can always wait.
	Tidy
)

func (p Priority) String() string {
	switch p {
	case Chat:
		return "chat"
	case Approved:
		return "approved"
	case Scheduled:
		return "scheduled"
	case Tidy:
		return "tidy"
	default:
		return fmt.Sprintf("Priority(%d)", int(p))
	}
}

// Spec is a job to save.
type Spec struct {
	// Thread is the run the job drives, or empty for one with none. Only
	// one unfinished job may hold a thread.
	Thread string

	// Kind says how to run the payload. It is the caller's vocabulary.
	Kind string

	// Source names the schedule that fired the job, or is empty. A
	// schedule with a job still waiting or running is not given another.
	Source string

	Priority   Priority
	Definition string
	Payload    json.RawMessage
}

// Job is one saved job.
type Job struct {
	ID int64
	Spec
	Status Status

	// Attempts counts the times it was started. More than one means an
	// earlier start never finished.
	Attempts int

	Created, Started, Finished time.Time

	// Exit, Stdout and Stderr are what the command would have answered,
	// and mean nothing until the job is over.
	Exit           int
	Stdout, Stderr string

	// Reason says why a job is interrupted.
	Reason string
}

// Result is how a job ended.
type Result struct {
	Status         Status
	Exit           int
	Stdout, Stderr string
}

// Note is a tool call about to be made, saved before the call so that a
// process that dies during it leaves a trace. Step is the checkpoint the
// call's super-step will write: a note is settled once the thread has a
// checkpoint at or past it, since that is what holds the call's result.
type Note struct {
	Thread, Node, Tool, Surface string
	Step                        int
	Time                        time.Time
}

// Action is a person's answer to an interrupted job.
type Action string

const (
	Continue Action = "continue"
	Abandon  Action = "abandon"
)

var (
	// ErrNotFound is returned for a job id the store does not hold.
	ErrNotFound = errors.New("no such job")

	// ErrBusy is returned by Submit when the thread or the schedule
	// already has an unfinished job.
	ErrBusy = errors.New("already has an unfinished job")

	// ErrNotInterrupted is returned by Answer for a job asking nothing.
	ErrNotInterrupted = errors.New("the job is not interrupted")
)

// Store is the queue on disk.
type Store struct {
	db *sql.DB

	mu      sync.Mutex
	changed chan struct{}
}

// One unfinished job per thread is an index rather than a check, so two
// requests arriving together cannot both get through.
const schemaSQL = `
CREATE TABLE IF NOT EXISTS jobs (
	id          INTEGER PRIMARY KEY AUTOINCREMENT,
	thread      TEXT    NOT NULL,
	kind        TEXT    NOT NULL,
	source      TEXT    NOT NULL,
	priority    INTEGER NOT NULL,
	definition  TEXT    NOT NULL,
	payload     TEXT    NOT NULL,
	status      TEXT    NOT NULL,
	attempts    INTEGER NOT NULL DEFAULT 0,
	created_at  INTEGER NOT NULL,
	started_at  INTEGER NOT NULL DEFAULT 0,
	finished_at INTEGER NOT NULL DEFAULT 0,
	exit        INTEGER NOT NULL DEFAULT 0,
	stdout      TEXT    NOT NULL DEFAULT '',
	stderr      TEXT    NOT NULL DEFAULT '',
	reason      TEXT    NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS jobs_order ON jobs(status, priority, id);
CREATE UNIQUE INDEX IF NOT EXISTS jobs_unfinished_thread ON jobs(thread)
	WHERE thread <> '' AND status IN ('waiting', 'running', 'interrupted');

CREATE TABLE IF NOT EXISTS tool_notes (
	id         INTEGER PRIMARY KEY AUTOINCREMENT,
	thread     TEXT    NOT NULL,
	step       INTEGER NOT NULL,
	node       TEXT    NOT NULL,
	tool       TEXT    NOT NULL,
	surface    TEXT    NOT NULL,
	created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS tool_notes_thread ON tool_notes(thread, step);
`

// Open opens or creates the queue at path.
//
// Every commit reaches the disk before it returns, which the other stores
// here do not ask for. A note is only worth writing if it is still there
// after the power went out during the call it warns about.
func Open(path string) (*Store, error) {
	db, err := sqlitestore.Open(path)
	if err != nil {
		return nil, err
	}
	for _, q := range []string{"PRAGMA synchronous = FULL", "PRAGMA fullfsync = ON", schemaSQL} {
		if _, err := db.Exec(q); err != nil {
			db.Close()
			return nil, fmt.Errorf("preparing the job queue: %w", err)
		}
	}
	return &Store{db: db, changed: make(chan struct{})}, nil
}

// Close releases the database.
func (s *Store) Close() error { return s.db.Close() }

// Changed returns a channel closed at this handle's next change. Another
// process's change does not close it, so a reader that has to notice one
// looks again on a timer as well.
func (s *Store) Changed() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.changed
}

func (s *Store) announce() {
	s.mu.Lock()
	defer s.mu.Unlock()
	close(s.changed)
	s.changed = make(chan struct{})
}

const columns = `id, thread, kind, source, priority, definition, payload, status, attempts,
	created_at, started_at, finished_at, exit, stdout, stderr, reason`

type scanner interface{ Scan(...any) error }

func scanJob(row scanner) (Job, error) {
	var (
		j                          Job
		payload                    string
		created, started, finished int64
	)
	err := row.Scan(&j.ID, &j.Thread, &j.Kind, &j.Source, &j.Priority, &j.Definition, &payload, &j.Status, &j.Attempts,
		&created, &started, &finished, &j.Exit, &j.Stdout, &j.Stderr, &j.Reason)
	if err != nil {
		return Job{}, err
	}
	j.Payload = json.RawMessage(payload)
	j.Created, j.Started, j.Finished = fromNanos(created), fromNanos(started), fromNanos(finished)
	return j, nil
}

func fromNanos(n int64) time.Time {
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n)
}

// Submit saves a job to be run, and returns it once it is on disk.
func (s *Store) Submit(ctx context.Context, spec Spec) (Job, error) {
	if spec.Kind == "" {
		return Job{}, errors.New("a job needs a kind")
	}
	j, err := scanJob(s.db.QueryRowContext(ctx, `
		INSERT INTO jobs (thread, kind, source, priority, definition, payload, status, created_at)
		SELECT ?1, ?2, ?3, ?4, ?5, ?6, 'waiting', ?7
		WHERE NOT EXISTS (SELECT 1 FROM jobs WHERE
			(?1 <> '' AND thread = ?1 AND status IN ('waiting', 'running', 'interrupted')) OR
			(?3 <> '' AND source = ?3 AND status IN ('waiting', 'running')))
		RETURNING `+columns,
		spec.Thread, spec.Kind, spec.Source, spec.Priority, spec.Definition, string(spec.Payload), time.Now().UnixNano()))
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, s.busy(ctx, spec)
	}
	if err != nil {
		return Job{}, fmt.Errorf("saving a job: %w", err)
	}
	s.announce()
	return j, nil
}

// busy names the job that is in the way of spec.
func (s *Store) busy(ctx context.Context, spec Spec) error {
	what := "thread " + spec.Thread
	var (
		id     int64
		status Status
		thread string
	)
	err := s.db.QueryRowContext(ctx, `
		SELECT id, status, thread FROM jobs WHERE
			(?1 <> '' AND thread = ?1 AND status IN ('waiting', 'running', 'interrupted')) OR
			(?2 <> '' AND source = ?2 AND status IN ('waiting', 'running'))
		ORDER BY id LIMIT 1`, spec.Thread, spec.Source).Scan(&id, &status, &thread)
	if err != nil {
		return fmt.Errorf("%s %w", what, ErrBusy)
	}
	if spec.Thread == "" || thread != spec.Thread {
		what = "schedule " + spec.Source
	}
	return fmt.Errorf("%s %w: job %d is %s", what, ErrBusy, id, status)
}

// Claim starts the next waiting job of the given priorities, or of any when
// none is given, and returns it, or false when nothing waits. The row says
// running before the caller does anything, and it is one statement, so two
// workers claiming together get different jobs.
func (s *Store) Claim(ctx context.Context, of ...Priority) (Job, bool, error) {
	waiting, args := "status = 'waiting'", []any{time.Now().UnixNano()}
	if len(of) > 0 {
		waiting += " AND priority IN (?" + strings.Repeat(", ?", len(of)-1) + ")"
		for _, p := range of {
			args = append(args, p)
		}
	}
	j, err := scanJob(s.db.QueryRowContext(ctx, `
		UPDATE jobs SET status = 'running', attempts = attempts + 1, started_at = ?, reason = ''
		WHERE id = (SELECT id FROM jobs WHERE `+waiting+` ORDER BY priority, id LIMIT 1)
		RETURNING `+columns, args...))
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, false, nil
	}
	if err != nil {
		return Job{}, false, fmt.Errorf("starting the next job: %w", err)
	}
	return j, true, nil
}

// Finish records how a running job ended and drops its thread's notes,
// which have nothing left to warn about.
func (s *Store) Finish(ctx context.Context, id int64, r Result) error {
	return s.leave(ctx, id, Running, `status = ?, finished_at = ?, exit = ?, stdout = ?, stderr = ?`, true,
		r.Status, time.Now().UnixNano(), r.Exit, clip(r.Stdout), clip(r.Stderr))
}

// Requeue puts a job an earlier process left running back in line.
func (s *Store) Requeue(ctx context.Context, id int64) error {
	return s.leave(ctx, id, Running, `status = 'waiting'`, true)
}

// Interrupt stops a job an earlier process left running until a person
// answers it. Its notes stay, since they are what it is asking about.
func (s *Store) Interrupt(ctx context.Context, id int64, reason string) error {
	return s.leave(ctx, id, Running, `status = 'interrupted', reason = ?`, false, reason)
}

// Answer settles an interrupted job. Continue puts it back in line,
// counted as started once, so whoever claims it knows to continue the
// thread rather than begin it. Abandon ends it.
func (s *Store) Answer(ctx context.Context, id int64, a Action) (Job, error) {
	var err error
	switch a {
	case Continue:
		err = s.leave(ctx, id, Interrupted, `status = 'waiting', attempts = 1, reason = '', priority = min(priority, ?)`, true, Approved)
	case Abandon:
		err = s.leave(ctx, id, Interrupted, `status = 'abandoned', exit = 1, finished_at = ?`, true, time.Now().UnixNano())
	default:
		return Job{}, fmt.Errorf("unknown answer %q, want %q or %q", a, Continue, Abandon)
	}
	if err != nil {
		return Job{}, err
	}
	return s.Get(ctx, id)
}

// leave moves job id out of status from, and drops its thread's notes in
// the same transaction when dropNotes is set.
func (s *Store) leave(ctx context.Context, id int64, from Status, set string, dropNotes bool, args ...any) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("job %d: %w", id, err)
	}
	defer tx.Rollback()

	var thread string
	err = tx.QueryRowContext(ctx, `UPDATE jobs SET `+set+` WHERE id = ? AND status = ? RETURNING thread`,
		append(args, id, from)...).Scan(&thread)
	if errors.Is(err, sql.ErrNoRows) {
		var is Status
		switch err := tx.QueryRowContext(ctx, `SELECT status FROM jobs WHERE id = ?`, id).Scan(&is); {
		case errors.Is(err, sql.ErrNoRows):
			return fmt.Errorf("job %d: %w", id, ErrNotFound)
		case err != nil:
			return fmt.Errorf("job %d: %w", id, err)
		case from == Interrupted:
			return fmt.Errorf("job %d: %w: it is %s", id, ErrNotInterrupted, is)
		default:
			return fmt.Errorf("job %d is %s, not %s", id, is, from)
		}
	}
	if err != nil {
		return fmt.Errorf("job %d: %w", id, err)
	}
	if dropNotes && thread != "" {
		if _, err := tx.ExecContext(ctx, `DELETE FROM tool_notes WHERE thread = ?`, thread); err != nil {
			return fmt.Errorf("job %d: %w", id, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("job %d: %w", id, err)
	}
	s.announce()
	return nil
}

// Get returns one job.
func (s *Store) Get(ctx context.Context, id int64) (Job, error) {
	j, err := scanJob(s.db.QueryRowContext(ctx, `SELECT `+columns+` FROM jobs WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, fmt.Errorf("job %d: %w", id, ErrNotFound)
	}
	if err != nil {
		return Job{}, fmt.Errorf("reading job %d: %w", id, err)
	}
	return j, nil
}

// Filter narrows List. A zero field does not.
type Filter struct {
	Statuses []Status
	Thread   string
	Limit    int
}

// List returns jobs newest first.
func (s *Store) List(ctx context.Context, f Filter) ([]Job, error) {
	where, args := []string{"1 = 1"}, []any{}
	if len(f.Statuses) > 0 {
		where = append(where, "status IN (?"+strings.Repeat(", ?", len(f.Statuses)-1)+")")
		for _, st := range f.Statuses {
			args = append(args, st)
		}
	}
	if f.Thread != "" {
		where = append(where, "thread = ?")
		args = append(args, f.Thread)
	}
	limit := f.Limit
	if limit <= 0 {
		limit = -1
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+columns+` FROM jobs WHERE `+strings.Join(where, " AND ")+` ORDER BY id DESC LIMIT ?`, append(args, limit)...)
	if err != nil {
		return nil, fmt.Errorf("listing jobs: %w", err)
	}
	defer rows.Close()
	var out []Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, fmt.Errorf("listing jobs: %w", err)
		}
		out = append(out, j)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("listing jobs: %w", err)
	}
	return out, nil
}

// Wait returns the job once it is over. When ctx ends first it returns the
// job as it stands along with ctx's error.
func (s *Store) Wait(ctx context.Context, id int64) (Job, error) {
	for {
		// Taken before the read, so a change between the two is not missed.
		changed := s.Changed()
		j, err := s.Get(context.WithoutCancel(ctx), id)
		if err != nil || j.Status.Over() {
			return j, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return j, ctx.Err()
		}
	}
}

// Expire deletes the jobs that ended before the cutoff and returns how
// many. An interrupted job has not ended, so it is kept however old.
func (s *Store) Expire(ctx context.Context, before time.Time) (int, error) {
	res, err := s.db.ExecContext(ctx, `DELETE FROM jobs WHERE finished_at > 0 AND finished_at < ?
		AND status NOT IN ('waiting', 'running', 'interrupted')`, before.UnixNano())
	if err != nil {
		return 0, fmt.Errorf("expiring jobs: %w", err)
	}
	n, err := res.RowsAffected()
	return int(n), err
}

// SaveNote records a tool call about to be made.
func (s *Store) SaveNote(ctx context.Context, n Note) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO tool_notes (thread, step, node, tool, surface, created_at) VALUES (?, ?, ?, ?, ?, ?)`,
		n.Thread, n.Step, n.Node, n.Tool, n.Surface, time.Now().UnixNano())
	if err != nil {
		return fmt.Errorf("noting the call to %s: %w", n.Tool, err)
	}
	return nil
}

// Unsettled returns the thread's notes for steps after seq, its newest
// checkpoint: the calls that may have happened with nothing to show it.
func (s *Store) Unsettled(ctx context.Context, thread string, seq int) ([]Note, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT thread, step, node, tool, surface, created_at FROM tool_notes
		WHERE thread = ? AND step > ? ORDER BY id`, thread, seq)
	if err != nil {
		return nil, fmt.Errorf("reading thread %s's notes: %w", thread, err)
	}
	defer rows.Close()
	var out []Note
	for rows.Next() {
		var (
			n  Note
			at int64
		)
		if err := rows.Scan(&n.Thread, &n.Step, &n.Node, &n.Tool, &n.Surface, &at); err != nil {
			return nil, fmt.Errorf("reading thread %s's notes: %w", thread, err)
		}
		n.Time = fromNanos(at)
		out = append(out, n)
	}
	return out, rows.Err()
}

// maxOutput bounds each stream a job keeps. The run's own state is in the
// checkpoints, whole; this is what it printed.
const maxOutput = 1 << 20

// clip cuts the middle out of output past maxOutput, since a report opens
// with what ran and ends with how it went.
func clip(s string) string {
	if len(s) <= maxOutput {
		return s
	}
	half := maxOutput / 2
	return strings.ToValidUTF8(s[:half], "") +
		fmt.Sprintf("\n[%d bytes left out]\n", len(s)-2*half) +
		strings.ToValidUTF8(s[len(s)-half:], "")
}
