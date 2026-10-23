package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// ErrNoCheckpoint is returned when a thread has nothing saved, which is
// how a caller tells a fresh run from a resumable one.
var ErrNoCheckpoint = errors.New("no checkpoint for thread")

// RunStatus is where a run stands. Every terminal status other than
// Succeeded keeps its checkpoints, because a failure is when someone wants
// to rewind and look.
type RunStatus int

const (
	StatusRunning RunStatus = iota
	StatusAwaitingApproval
	StatusSucceeded
	StatusFailed
	StatusCancelled
	StatusBudgetExhausted
	StatusApprovalAbandoned
)

func (s RunStatus) String() string {
	switch s {
	case StatusRunning:
		return "running"
	case StatusAwaitingApproval:
		return "awaiting_approval"
	case StatusSucceeded:
		return "succeeded"
	case StatusFailed:
		return "failed"
	case StatusCancelled:
		return "cancelled"
	case StatusBudgetExhausted:
		return "budget_exhausted"
	case StatusApprovalAbandoned:
		return "approval_abandoned"
	default:
		return fmt.Sprintf("RunStatus(%d)", int(s))
	}
}

// Terminal reports whether the run has stopped for good.
func (s RunStatus) Terminal() bool {
	switch s {
	case StatusSucceeded, StatusFailed, StatusCancelled, StatusBudgetExhausted, StatusApprovalAbandoned:
		return true
	}
	return false
}

// Failure reports whether retention should treat the run as a failure.
// Cancelled counts, because cancelling usually means something looked
// wrong and forking from an earlier step is the point. Budget exhaustion
// counts, because it often means a loop worth fixing. An abandoned
// approval counts once its expiry passes.
func (s RunStatus) Failure() bool {
	switch s {
	case StatusFailed, StatusCancelled, StatusBudgetExhausted, StatusApprovalAbandoned:
		return true
	}
	return false
}

// Checkpoint is the state of one run at one step, plus what it takes to
// resume from there.
//
// Node and Depth exist because agent nodes checkpoint every step. A five
// node graph containing one long agent produces a hundred checkpoints, and
// without knowing which node owns each one, the dashboard cannot collapse
// them and rewind cannot address a graph step by name. Depth is 0 for a
// step of the graph itself and 1 inside an agent loop.
type Checkpoint struct {
	ThreadID string
	Seq      int
	Node     string
	Depth    int
	Status   RunStatus

	State *State

	// Next names the nodes to activate when the run resumes. Empty on a
	// terminal checkpoint.
	Next []string

	// Attempts counts the failed runs of each node in this thread. It
	// lives here rather than in State because the retry ceiling is scoped
	// to the run, and an error route leading back to a node must not reset
	// it. Successful runs cost nothing, so a node an agent loop or a cycle
	// visits repeatedly does not exhaust a budget meant for failures.
	Attempts map[string]int

	// Entries names, for a node in Next that is partway through an entry,
	// the Step at which that entry began (see engine.Entry). A node is
	// partway through when it continues an agent loop with Result.More, or
	// when a park will rerun its super-step on resume. Every other node in
	// Next is entered by the step that runs it and has no entry here.
	// Fork and Rewind drop it, since it holds seqs of the history they
	// copy from, and a terminal checkpoint holds none, having no Next.
	Entries map[string]int

	// Failures records, for each node whose most recent outcome in this
	// history was a failure, which attempt failed and with what. A node's
	// entry is set when an attempt at it fails, whether a retry follows in
	// the same entry or the node takes its error route, and removed when an
	// attempt at it next succeeds, a later try in the same step included.
	// So an entry here means exactly that the node's last attempt failed,
	// and it is what engine.PreviousAttempt reports to the attempt that
	// follows, in this process or a later one.
	//
	// It travels with Attempts: a park keeps the step's, and a rewind
	// restores the target's along with its count. A fork clears it, since
	// the fork has a budget and a span session of its own.
	Failures map[string]Failure

	// Settled tracks arrivals at a wait-mode join still in progress. For
	// each such node it names the predecessors that have arrived, meaning
	// their own route named the join as a target. The node joins Next
	// once every predecessor its join names is here.
	Settled map[string][]string

	// Fired names the any-mode join nodes that have already run once in
	// this run, so a later arrival from a slower sibling branch is
	// absorbed instead of running the node again.
	Fired map[string]bool

	// Abandoned names the wait-mode join nodes that can no longer fire in
	// this run, because a predecessor they name resolved to a route that
	// goes elsewhere. A wait list is an AND, so one predecessor declining
	// is final, and Run must not mistake an abandoned join for a stuck
	// one once every other node has finished.
	Abandoned map[string]bool

	// Answer is a person's resolution of the node named Node, waiting to be
	// delivered to that node's Runner when the super-step that discovered
	// this checkpoint's AwaitingApproval status is retried. Approve sets it
	// for a parked node that is not KindHuman (see the Answer doc). step
	// consumes it for the one node it names and never carries it into the
	// checkpoint that follows, whatever that step's outcome.
	Answer *Answer

	// ParkPayload is what the Runner of the node named Node asked to have
	// handed back when its park resumes (see Result.ParkPayload). It is
	// stored and returned verbatim, and the engine never decodes it: this
	// is the only reason a Runner needs no memory of a call that a person
	// may not answer until a later process.
	ParkPayload json.RawMessage

	// ParkSurface is what the parked call would do, as the Runner of the
	// node named Node described it when it parked (see Result.ParkSurface).
	// It is carried for a person to read, since a payload only its Runner
	// can decode is no use to an inbox, and the engine never interprets
	// it. Empty for a human node, which has a prompt instead.
	ParkSurface string

	// GraphName is the Name of the graph the executor was running when it
	// wrote this checkpoint, so a thread can say which agent it belongs to
	// without a store per agent. It is recorded as it stands rather than
	// hashed into Fingerprint, so renaming an agent does not strand the
	// runs parked under its old name.
	GraphName string

	// Fingerprint is Graph.Fingerprint of that same graph: what its nodes
	// do and how control flows between them, and nothing else. Approve and
	// the step that delivers an answer compare it against the live graph,
	// so an answer is refused once the definition has changed under the
	// park (see checkDefinition). A checkpoint written before the field
	// existed reads back empty, which means unknown and never changed.
	Fingerprint string

	// Error is what failed the run, on a StatusFailed checkpoint, and
	// empty on every other. It is the same error Run returned alongside
	// that checkpoint, kept because the caller that printed it may be long
	// gone by the time someone opens the thread to ask why it stopped.
	// A node failure lists every attempt's message, each cut to
	// textlimit.MaxBytes, so the field is bounded by the retry
	// budget rather than by what a server chose to send. It is untrusted
	// text all the same, and anything handing it to a model has to treat
	// it that way.
	Error string

	CreatedAt time.Time
}

// Clone returns a copy safe to hand out, so a caller holding a checkpoint
// cannot reach into a store's internals.
//
// The copy always carries state, empty if there was none. A graph need not
// declare any channels, and the executor dereferences State on every step,
// so a checkpoint that came back without one would take the run down on
// resume rather than at the step that produced it.
func (c *Checkpoint) Clone() *Checkpoint {
	out := *c
	if c.State != nil {
		out.State = c.State.Clone()
	} else {
		out.State = NewState(nil)
	}
	if c.Next != nil {
		out.Next = append([]string(nil), c.Next...)
	}
	if c.Attempts != nil {
		out.Attempts = make(map[string]int, len(c.Attempts))
		for k, v := range c.Attempts {
			out.Attempts[k] = v
		}
	}
	if c.Entries != nil {
		out.Entries = make(map[string]int, len(c.Entries))
		for k, v := range c.Entries {
			out.Entries[k] = v
		}
	}
	if c.Failures != nil {
		out.Failures = make(map[string]Failure, len(c.Failures))
		for k, v := range c.Failures {
			out.Failures[k] = v
		}
	}
	if c.Settled != nil {
		out.Settled = make(map[string][]string, len(c.Settled))
		for k, v := range c.Settled {
			out.Settled[k] = append([]string(nil), v...)
		}
	}
	if c.Fired != nil {
		out.Fired = make(map[string]bool, len(c.Fired))
		for k, v := range c.Fired {
			out.Fired[k] = v
		}
	}
	if c.Abandoned != nil {
		out.Abandoned = make(map[string]bool, len(c.Abandoned))
		for k, v := range c.Abandoned {
			out.Abandoned[k] = v
		}
	}
	if c.Answer != nil {
		a := *c.Answer
		if c.Answer.Writes != nil {
			w := make(Writes, len(c.Answer.Writes))
			for k, v := range c.Answer.Writes {
				w[k] = v
			}
			a.Writes = w
		}
		if c.Answer.Payload != nil {
			a.Payload = append(json.RawMessage(nil), c.Answer.Payload...)
		}
		out.Answer = &a
	}
	if c.ParkPayload != nil {
		out.ParkPayload = append(json.RawMessage(nil), c.ParkPayload...)
	}
	return &out
}

// Failure is one failed attempt at a node, as Checkpoint.Failures records
// it: the attempt's number and entry, which name it within the thread the
// way engine.Attempt and engine.Entry did while it ran, and the error it
// failed with, cut by textlimit.Truncate. The error is often a server's
// text and is untrusted.
type Failure struct {
	Attempt int    `json:"attempt"`
	Entry   int    `json:"entry"`
	Error   string `json:"error"`
}

// Checkpointer stores run state so a crash resumes at the last step rather
// than the start.
//
// Implementations must be safe for concurrent use. The daemon runs
// scheduled jobs while the server reads sessions for the dashboard.
type Checkpointer interface {
	// Save writes a checkpoint. Seq is assigned by the store and returned
	// on the checkpoint, so callers never invent one and two writers
	// cannot collide on the same number.
	Save(ctx context.Context, c *Checkpoint) (*Checkpoint, error)

	// Latest returns the newest checkpoint for a thread, which is where a
	// resume starts. It returns ErrNoCheckpoint when the thread is unknown.
	Latest(ctx context.Context, threadID string) (*Checkpoint, error)

	// List returns every checkpoint for a thread, oldest first. Rewind and
	// fork read this.
	List(ctx context.Context, threadID string) ([]*Checkpoint, error)

	// Get returns one checkpoint by sequence number, which is what forking
	// from a specific step needs.
	Get(ctx context.Context, threadID string, seq int) (*Checkpoint, error)

	// Prune deletes checkpoints for a thread, keeping the ones whose
	// sequence numbers are listed. Retention calls this on success to drop
	// intermediate steps while keeping the last, so a finished thread can
	// still be continued or forked.
	Prune(ctx context.Context, threadID string, keep []int) (deleted int, err error)

	// Threads returns the ids the store knows about, which retention
	// sweeps and the dashboard both need.
	Threads(ctx context.Context) ([]string, error)
}

// MemoryCheckpointer keeps checkpoints in memory. It exists so the
// executor can be tested with no database, and it is the reference the
// SQLite implementation is checked against.
type MemoryCheckpointer struct {
	mu      sync.RWMutex
	threads map[string][]*Checkpoint
}

// NewMemoryCheckpointer returns an empty in-memory store.
func NewMemoryCheckpointer() *MemoryCheckpointer {
	return &MemoryCheckpointer{threads: map[string][]*Checkpoint{}}
}

var _ Checkpointer = (*MemoryCheckpointer)(nil)

func (m *MemoryCheckpointer) Save(ctx context.Context, c *Checkpoint) (*Checkpoint, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.ThreadID == "" {
		return nil, errors.New("checkpoint has no thread id")
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	stored := c.Clone()
	// One past the highest sequence in use, rather than the count. After
	// retention prunes a thread down to its last checkpoint, a count would
	// hand out a number that step already holds, and Latest would start
	// returning something other than the newest.
	stored.Seq = 0
	for _, existing := range m.threads[c.ThreadID] {
		if existing.Seq >= stored.Seq {
			stored.Seq = existing.Seq + 1
		}
	}
	if stored.CreatedAt.IsZero() {
		stored.CreatedAt = nowFunc()
	}
	m.threads[c.ThreadID] = append(m.threads[c.ThreadID], stored)

	return stored.Clone(), nil
}

func (m *MemoryCheckpointer) Latest(ctx context.Context, threadID string) (*Checkpoint, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	saved := m.threads[threadID]
	if len(saved) == 0 {
		return nil, fmt.Errorf("%w: %q", ErrNoCheckpoint, threadID)
	}
	return saved[len(saved)-1].Clone(), nil
}

func (m *MemoryCheckpointer) List(ctx context.Context, threadID string) ([]*Checkpoint, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	saved := m.threads[threadID]
	out := make([]*Checkpoint, 0, len(saved))
	for _, c := range saved {
		out = append(out, c.Clone())
	}
	return out, nil
}

func (m *MemoryCheckpointer) Get(ctx context.Context, threadID string, seq int) (*Checkpoint, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	for _, c := range m.threads[threadID] {
		if c.Seq == seq {
			return c.Clone(), nil
		}
	}
	return nil, fmt.Errorf("%w: %q step %d", ErrNoCheckpoint, threadID, seq)
}

func (m *MemoryCheckpointer) Prune(ctx context.Context, threadID string, keep []int) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	keeping := make(map[int]bool, len(keep))
	for _, s := range keep {
		keeping[s] = true
	}

	saved := m.threads[threadID]
	kept := make([]*Checkpoint, 0, len(keeping))
	for _, c := range saved {
		if keeping[c.Seq] {
			kept = append(kept, c)
		}
	}
	// Sequence numbers are preserved rather than renumbered, so a
	// reference held elsewhere still points at the same step. A thread
	// with nothing kept is dropped rather than left as an empty entry,
	// since the SQLite store knows a thread only by its rows and Threads
	// must not list one here that it would not list there.
	if len(kept) == 0 {
		delete(m.threads, threadID)
	} else {
		m.threads[threadID] = kept
	}
	return len(saved) - len(kept), nil
}

func (m *MemoryCheckpointer) Threads(ctx context.Context) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	out := make([]string, 0, len(m.threads))
	for id := range m.threads {
		out = append(out, id)
	}
	sort.Strings(out)
	return out, nil
}

// nowFunc is the clock the stores use, replaceable in tests.
var nowFunc = time.Now

// timeFromUnixNano converts a stored timestamp back to a Time, mapping zero
// to the zero Time rather than to the epoch.
func timeFromUnixNano(n int64) time.Time {
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n)
}
