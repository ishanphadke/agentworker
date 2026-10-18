package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/ishanphadke/agentworker/internal/textlimit"
)

// DefaultMaxSteps bounds how many super-steps one run may take. A cycle
// with a counter is how the format expresses a loop, so a graph whose
// counter never advances would otherwise spin forever without spending
// tokens, which no budget catches.
const DefaultMaxSteps = 1000

// Runner executes one node. Implementations live outside the engine, which
// is what lets the executor be tested with stubs and no model calls.
//
// A Runner receives the state as it stood at the start of the super-step
// and returns what the node wrote. It must not mutate the state it is
// given, because every node in a step sees the same input.
//
// A Runner must rebuild everything a call needs from the node and the state
// it is handed, and keep nothing about a call in flight in a field of its
// own. That is a rule rather than an efficiency for a Runner that parks:
// the process that resumes a park may not be the one that raised it, so
// anything remembered in memory is gone by the time a person answers. See
// Resumer, and ParkFor for carrying across the park whatever the node and
// the state cannot supply.
type Runner interface {
	Run(ctx context.Context, n *Node, s *State) (Result, error)
}

// RunnerFunc adapts a function to Runner.
type RunnerFunc func(ctx context.Context, n *Node, s *State) (Result, error)

func (f RunnerFunc) Run(ctx context.Context, n *Node, s *State) (Result, error) {
	return f(ctx, n, s)
}

// Result is what one node produced.
type Result struct {
	// Writes are the channel updates, merged through each channel's
	// reducer once every node in the step has run.
	Writes Writes

	// Route is the label the node emitted. A node with one way out may
	// leave it empty, and the executor takes the sole route.
	Route string

	// More reports that the node has not finished. An agent loop returns
	// it between iterations so the executor checkpoints every step rather
	// than only when the whole loop ends. The node stays active and runs
	// again in the next super-step.
	More bool

	// Park reports that the node cannot finish this call at all and the
	// whole run must stop and wait for a person, the way it would if the
	// node were KindHuman. internal/tools' dispatcher returns it on a
	// permissions Ask verdict, discovered from inside Run rather than by
	// the executor beforehand, which is what parkedOn checks for a human
	// node before a super-step even starts.
	//
	// Park and More are mutually exclusive. More means the node itself
	// will run again to continue its own work. Park means this call
	// produced nothing usable at all, and Writes and Route are ignored
	// when it is set. See Answer for how the node's Runner learns what a
	// person decided once the run resumes.
	Park bool

	// ParkPayload is whatever the Runner needs handed back to it when this
	// park resumes. The engine stores it on the checkpoint, returns it on
	// the Answer, and never looks inside: the Runner owns the encoding.
	//
	// It exists so a Runner can park without keeping anything in memory. A
	// person may answer days later, from a different process, and anything
	// the Runner remembered in a field of its own is gone by then. It is
	// ignored unless Park is set.
	ParkPayload json.RawMessage

	// ParkSurface is what the parked call would do, in the Runner's own
	// words, for a person to judge. The engine stores it on the checkpoint
	// beside ParkPayload and never interprets it: it is a display field
	// for whatever renders the wait, not a decoded payload. internal/tools
	// passes the permission surface here, the one string its rules were
	// matched against. A Runner with nothing to show leaves it empty, as a
	// human node's park does. Ignored unless Park is set.
	ParkSurface string
}

// Executor runs a graph to a terminal state.
type Executor struct {
	Graph        *Graph
	Runner       Runner
	Checkpointer Checkpointer

	// MaxSteps overrides DefaultMaxSteps when set.
	MaxSteps int

	// Enter, when set, is called as the executor begins running a node,
	// naming the node and the route the node before it left by. Nil is
	// every run before anything watched one.
	//
	// It exists so a run in flight can be watched. The checkpoints say
	// where a finished run went and the spans say what it did, and both
	// are read afterwards; a person or a dashboard looking at a run now
	// needs to know which node the output arriving belongs to. That is
	// the whole of what this reports, and nothing in this package reads
	// it back.
	//
	// The route is empty for the first nodes of a run, for the first
	// nodes after a resume, since the transition that reached them
	// happened in another process, and for a wait-mode join, which no
	// single route led to. A node that continues (Result.More) is not
	// entered again: it is one node still running, not a transition.
	//
	// Called on the goroutine running the step, before the node runs, so
	// a consumer that could block belongs behind a channel of its own.
	// It returns nothing: a watcher that has stopped watching is not a
	// failed run.
	Enter func(node, route string)
}

// Run executes a thread until it reaches a terminal state or parks waiting
// for a person, and returns the last checkpoint written.
//
// A thread with no checkpoints starts at the graph's entry node. One with
// checkpoints resumes from the newest, which is what makes a crash cost
// only the step that was in flight. Calling Run on a thread that has
// already finished returns its final checkpoint without doing anything.
//
// Nodes in a super-step all observe the state as it stood at the start of
// that step, and their writes merge together at the end. They run
// sequentially here, since the observable semantics come from that merge
// barrier rather than from real concurrency, and running them in parallel
// later changes nothing a graph can detect.
func (e *Executor) Run(ctx context.Context, threadID string) (*Checkpoint, error) {
	if e.Graph == nil || e.Runner == nil || e.Checkpointer == nil {
		return nil, errors.New("executor needs a graph, a runner, and a checkpointer")
	}
	if threadID == "" {
		return nil, errors.New("run needs a thread id")
	}
	ctx = WithThreadID(ctx, threadID)

	cur, err := e.start(ctx, threadID)
	if err != nil {
		return nil, err
	}
	if cur.Status.Terminal() || cur.Status == StatusAwaitingApproval {
		return cur, nil
	}

	// entered names the nodes about to run and the route that reached
	// each, which step reports to Enter. The frontier this process
	// starts on is entered by no route: it is either the graph's entry
	// or where a resume picked the thread up, and the transition that
	// produced it is not this run's to report.
	entered := make(map[string]string, len(cur.Next))
	for _, id := range cur.Next {
		entered[id] = ""
	}

	maxSteps := e.MaxSteps
	if maxSteps <= 0 {
		maxSteps = DefaultMaxSteps
	}

	for steps := 0; ; steps++ {
		if err := ctx.Err(); err != nil {
			// A cancelled run keeps its checkpoints, because cancelling
			// usually means something looked wrong and forking from an
			// earlier step is the point.
			return e.finish(context.WithoutCancel(ctx), cur, StatusCancelled)
		}
		if len(cur.Next) == 0 {
			return e.finish(ctx, cur, StatusSucceeded)
		}
		if steps >= maxSteps {
			return e.fail(ctx, cur, fmt.Errorf("run exceeded %d super-steps, which usually means a cycle whose counter never advances", maxSteps))
		}

		// A human node parks the run rather than being executed. Both a
		// planned pause and a permission ask land in the same inbox, so
		// this is the only place the executor stops for a person.
		if parked := e.parkedOn(cur.Next); parked != "" {
			cur.Status = StatusAwaitingApproval
			cur.Node = parked
			// Cleared so the store stamps when the run stopped, the same
			// way park does for a Runner that asks. cur still carries the
			// time of the checkpoint written before this one, and a store
			// only fills the field in when it is unset. The two writes are
			// adjacent, so the copied time is only microseconds stale, but
			// that makes it right by coincidence rather than by rule.
			cur.CreatedAt = time.Time{}
			return e.save(ctx, cur)
		}

		next, nextEntered, err := e.step(ctx, cur, entered)
		if err != nil {
			// Cancellation surfaces as a step error, since the store
			// refuses writes on a dead context. It is not a failure of
			// the graph, so it keeps its own status.
			if ctx.Err() != nil {
				return e.finish(context.WithoutCancel(ctx), cur, StatusCancelled)
			}
			return e.fail(ctx, cur, err)
		}
		// A node inside this step returned Result.Park. step already saved
		// the AwaitingApproval checkpoint; the pre-loop check above only
		// catches a human node, which parkedOn finds before step runs
		// anything, so a park discovered mid-step needs its own exit here.
		if next.Status == StatusAwaitingApproval {
			return next, nil
		}
		cur, entered = next, nextEntered
	}
}

// ErrThreadExists is returned by Start for a thread that already has
// checkpoints, so a caller can tell "this id is taken" from a store that
// failed and offer to resume rather than reporting a broken database.
var ErrThreadExists = errors.New("thread already has checkpoints")

// startWriter is the node id Start attributes its initial values to when
// it merges them. Merge keys writes by node so a conflict can name who
// collided, and a run's input has no node behind it: nothing writes
// alongside it, so the name only ever appears in the message a bad value
// produces.
const startWriter = "start"

// Start opens a new thread with initial as its starting channel values and
// saves the first checkpoint, returning it.
//
// This is the door external input comes through. initial is merged into a
// fresh state through the same Merge every super-step ends with, so a
// channel the graph does not declare, or a value a reducer cannot take,
// is refused here exactly as it would be halfway through a run. A caller
// that hand-built the first checkpoint instead would have to know the
// entry node, the starting status and the empty Attempts map, and would
// have skipped that check.
//
// It composes with Run rather than replacing it: Start seeds, Run
// executes, and Run on a thread Start never touched still begins at the
// entry node with every channel at its zero value.
//
// A thread that already has checkpoints is refused with ErrThreadExists,
// because starting one twice would bury the run already there under a
// second first step rather than replacing it, and Latest would then read
// the newer one. That check reads the store and then writes, without a
// transaction between them, so two processes racing on the same id can
// still both get through. It catches the mistake a person makes, not one
// two writers make at the same microsecond.
func (e *Executor) Start(ctx context.Context, threadID string, initial Writes) (*Checkpoint, error) {
	if e.Graph == nil || e.Checkpointer == nil {
		return nil, errors.New("start needs a graph and a checkpointer")
	}
	if threadID == "" {
		return nil, errors.New("start needs a thread id")
	}

	switch _, err := e.Checkpointer.Latest(ctx, threadID); {
	case err == nil:
		return nil, fmt.Errorf("%w: %q", ErrThreadExists, threadID)
	case !errors.Is(err, ErrNoCheckpoint):
		return nil, err
	}

	seed, err := e.seed(threadID, initial)
	if err != nil {
		return nil, err
	}
	return e.save(ctx, seed)
}

// start returns the checkpoint a run continues from, creating the first one
// when the thread is new.
func (e *Executor) start(ctx context.Context, threadID string) (*Checkpoint, error) {
	latest, err := e.Checkpointer.Latest(ctx, threadID)
	if err == nil {
		return latest, nil
	}
	if !errors.Is(err, ErrNoCheckpoint) {
		return nil, err
	}
	return e.seed(threadID, nil)
}

// seed builds the first checkpoint of a thread: the entry node active, and
// every channel at its zero value with initial merged over the top.
func (e *Executor) seed(threadID string, initial Writes) (*Checkpoint, error) {
	if _, ok := e.Graph.Node(e.Graph.Entry); !ok {
		return nil, fmt.Errorf("entry node %q does not exist", e.Graph.Entry)
	}

	state := NewState(e.Graph.Channels)
	if len(initial) > 0 {
		if err := state.Merge(e.Graph.Channels, map[string]Writes{startWriter: initial}); err != nil {
			return nil, err
		}
	}
	return &Checkpoint{
		ThreadID: threadID,
		Status:   StatusRunning,
		State:    state,
		Next:     []string{e.Graph.Entry},
		Attempts: map[string]int{},
	}, nil
}

// step runs one super-step and saves the checkpoint that results.
//
// A step that fails returns its error wrapped in a *spentAttempts carrying
// the attempts this step counted, so the failed checkpoint fail writes
// can say how many times the node failed. cur.Attempts predates the step,
// and the step's own count is otherwise discarded with everything else it
// computed.
func (e *Executor) step(ctx context.Context, cur *Checkpoint, entered map[string]string) (_ *Checkpoint, _ map[string]string, stepErr error) {
	attempts := cloneAttempts(cur.Attempts)
	step := writesAt(cur)
	entries := make(map[string]int, len(cur.Next))
	for _, id := range cur.Next {
		entry, ok := cur.Entries[id]
		if !ok {
			entry = step
		}
		entries[id] = entry
	}
	defer func() {
		if stepErr != nil {
			stepErr = &spentAttempts{attempts: attempts, err: stepErr}
		}
	}()

	// An answer reaches its Runner one step after Approve accepted it, and
	// nothing pins the definition across that gap either: Approve may run
	// in one process and the step that delivers the answer in another,
	// later, with the YAML edited between them. Same check, same refusal,
	// made before any node runs so an error route the edit may also have
	// changed cannot absorb it.
	if cur.Answer != nil {
		if err := checkDefinition(cur, e.Graph); err != nil {
			return nil, nil, &nodeError{node: cur.Answer.Node, err: err}
		}
	}

	state := cur.State.Clone()

	writes := map[string]Writes{}
	routes := map[string]string{}
	continuing := map[string]bool{}

	for _, id := range cur.Next {
		n, ok := e.Graph.Node(id)
		if !ok {
			return nil, nil, &nodeError{node: id, err: fmt.Errorf("node %q does not exist", id)}
		}

		var answer *Answer
		if cur.Answer != nil && cur.Answer.Node == id {
			answer = cur.Answer
		}

		// Announced before the node runs, so whatever the node produces
		// reaches a watcher after the event saying which node produced
		// it. A node absent from entered is one continuing from the step
		// before, which is not a transition.
		if e.Enter != nil {
			if route, ok := entered[id]; ok {
				e.Enter(id, route)
			}
		}

		nctx := withEntry(ctx, entries[id], step)
		// A person's answer resumes the attempt that parked rather than
		// starting one, so only a fresh call can be a retry.
		if answer == nil {
			if prev, ok := e.previousFailure(ctx, cur, n, entries[id]); ok {
				nctx = withPrevious(nctx, prev)
			}
		}
		res, err := e.runNodeIsolated(nctx, n, cur.State, attempts, answer)
		if err != nil {
			// The node is out of attempts. Its error route decides what
			// happens next, and a node without one fails the run.
			if !e.hasErrorRoute(id) {
				return nil, nil, &nodeError{node: id, err: fmt.Errorf("node %q failed with no error route: %w", id, err)}
			}
			routes[id] = ErrorRoute
			continue
		}

		if res.Park {
			// Only the Runner that parked can finish the call, so one
			// that cannot resume is refused here rather than stopping the
			// run for a person whose answer nothing could act on.
			if _, ok := e.Runner.(Resumer); !ok {
				return nil, nil, &nodeError{node: id, err: fmt.Errorf("node %q parked, but its runner %T does not implement Resumer, so nothing could finish the call once a person answered", id, e.Runner)}
			}

			// id cannot finish this call and the whole run stops for a
			// person, the same as parking on a human node. Nothing this
			// step has written so far is merged, and cur.Next carries over
			// unchanged: resuming retries the whole step, id included,
			// which is why a tool node needs the same re-run tolerance the
			// engine's DESIGN.md already asks of it for ordinary retries.
			// A sibling earlier in this loop that already ran keeps
			// whatever side effect it had, but its Result is discarded
			// here and it runs again on resume; see internal/tools' README
			// for why that is a known limitation rather than a solved one.
			parked, err := e.park(ctx, cur, id, res.ParkPayload, res.ParkSurface, attempts, entries)
			return parked, nil, err
		}

		if len(res.Writes) > 0 {
			writes[id] = res.Writes
		}
		if res.More {
			continuing[id] = true
			continue
		}
		routes[id] = res.Route
	}

	if err := state.Merge(e.Graph.Channels, writes); err != nil {
		// With one writer in the step there is only one node the conflict
		// can be about, and the failed checkpoint should name it. With
		// several, the message names each offender and the step as a
		// whole is what failed.
		if len(writes) == 1 {
			for id := range writes {
				return nil, nil, &nodeError{node: id, err: err}
			}
		}
		return nil, nil, err
	}

	next, settled, fired, abandoned, nextEntered, err := e.advance(cur, routes, continuing)
	if err != nil {
		return nil, nil, err
	}

	// A node continuing an agent loop is still in the entry it began, so
	// its entry carries to the step that continues it. Every other node in
	// next is entered by the step that runs it.
	var carried map[string]int
	for id := range continuing {
		if carried == nil {
			carried = map[string]int{}
		}
		carried[id] = entries[id]
	}

	out := &Checkpoint{
		ThreadID:  cur.ThreadID,
		Status:    StatusRunning,
		State:     state,
		Next:      next,
		Attempts:  attempts,
		Entries:   carried,
		Settled:   settled,
		Fired:     fired,
		Abandoned: abandoned,
	}
	// Depth marks a checkpoint written inside a node rather than between
	// them, which is what lets the dashboard collapse a long agent loop
	// under its node and lets rewind address graph steps by name.
	if len(cur.Next) == 1 && continuing[cur.Next[0]] {
		out.Node = cur.Next[0]
		out.Depth = 1
	} else if len(cur.Next) == 1 {
		out.Node = cur.Next[0]
	}

	saved, err := e.save(ctx, out)
	return saved, nextEntered, err
}

// writesAt is the Seq of the checkpoint the super-step starting from cur
// will write, which is what engine.Step reports. Run always steps from the
// thread's newest checkpoint, and a store gives the next one the Seq after
// it. The one exception is a thread's first step when nothing seeded it:
// cur is then the unsaved seed, which holds Seq 0 without having been
// written, and the step's checkpoint is the thread's first, at 0. A store
// stamps every checkpoint it saves, so a zero CreatedAt is that seed.
func writesAt(cur *Checkpoint) int {
	if cur.CreatedAt.IsZero() {
		return 0
	}
	return cur.Seq + 1
}

// runNode runs one node, retrying inside the entry until it succeeds or the
// node's run-scoped ceiling is spent.
//
// Only failures draw down the budget. A node that succeeds costs nothing,
// which is what lets an agent iterate and a cycle revisit a node without
// tripping a retry ceiling that exists for failures. The budget is scoped
// to the run rather than the entry, so an error route leading back to the
// node cannot reset it.
func (e *Executor) runNode(ctx context.Context, n *Node, s *State, attempts map[string]int, answer *Answer) (Result, error) {
	ceiling := n.Retry.Attempts()
	if ceiling < 1 {
		ceiling = 1
	}
	perEntry := n.Retry.PerEntry
	if perEntry < 1 {
		perEntry = 1
	}

	// An attempt that fails may already have changed the state it was
	// handed, and a retry given that state would start from something the
	// failure invented rather than from the step's own input. pristine is
	// the state as it stood before the first attempt, and every retry gets
	// its own copy of it.
	//
	// All the way, whatever shape the value has. Clone reaches past the
	// JSON shapes a decoded checkpoint holds, so a channel a Runner
	// filled with a []string or a map[string]string is copied for the
	// retry like any other.
	//
	// The first attempt is handed s itself, which is already the copy
	// runNodeIsolated made for this node. A node that cannot retry would
	// otherwise pay for a copy nothing ever reads.
	var pristine *State
	if perEntry > 1 {
		pristine = s.Clone()
	}

	var failed attemptErrors
	for try := 0; try < perEntry; try++ {
		if attempts[n.ID] >= ceiling {
			if len(failed) == 0 {
				return Result{}, fmt.Errorf("node %q has used all %d failed attempts allowed in this run", n.ID, ceiling)
			}
			return Result{}, failed
		}

		given := s
		if try > 0 {
			given = pristine.Clone()
		}

		attempt := attempts[n.ID] + 1
		actx := withAttempt(ctx, n.ID, attempt)
		if try > 0 {
			// The attempt before this one failed in this call, so its
			// error is still in hand, which a retry across entries cannot
			// say (see Previous).
			entry, _ := Entry(ctx)
			last := failed[len(failed)-1]
			actx = withPrevious(actx, Previous{Attempt: last.attempt, Entry: entry, Err: last.err})
		}
		res, err := e.runAttempt(actx, n, given, answer)
		if err == nil {
			return res, nil
		}
		attempts[n.ID]++
		failed = append(failed, attemptError{attempt: attempt, err: err})
	}
	return Result{}, fmt.Errorf("node %q failed %d times in one entry: %w", n.ID, perEntry, failed)
}

// previousFailure finds the failed attempt that n's next attempt, about to
// start from cur in entry, follows, when that failure happened in an
// earlier step (see PreviousAttempt). runNode supplies it for a retry
// inside one call.
//
// The count in Attempts only grows along a thread's history, by one for
// each failure, and a rewind copies an earlier count rather than adding to
// it. So the step that counted the node's latest failure is the newest
// checkpoint whose count reached the current one, and the checkpoint
// before it is the one that step ran from, which says which entry the
// failing attempt was in: the one it carried, or the step's own. When
// that step counted fewer failures than the tries it gave the node, a
// later try in it succeeded, and nothing is reported.
//
// Walking back to it, a checkpoint that had n in Next under another entry
// means n ran there and did not fail, since the count did not move. The
// attempt about to start then follows a success, not the failure, and
// none is reported. A park's checkpoints carry the entry the rerun
// continues, so they do not count as another run.
//
// Nothing is reported for a node with no failures, one already out of
// attempts, which will not run, or a history the walk cannot read back
// through: a pruned checkpoint, a store error, or the thread's first
// checkpoint reached with the count already set. That is how a fork
// starts, and how a thread run without Start records a failure in its
// first step, and the two cannot be told apart from the checkpoint.
func (e *Executor) previousFailure(ctx context.Context, cur *Checkpoint, n *Node, entry int) (Previous, bool) {
	count := cur.Attempts[n.ID]
	if count == 0 || count >= max(n.Retry.Attempts(), 1) {
		return Previous{}, false
	}
	at := cur
	for at.Seq > 0 && !at.CreatedAt.IsZero() {
		before, err := e.Checkpointer.Get(ctx, cur.ThreadID, at.Seq-1)
		if err != nil {
			return Previous{}, false
		}
		if before.Attempts[n.ID] < count {
			// An entry fails only once every try runNode gives it in a
			// step has failed. Fewer failures than that means a later try
			// in the same step succeeded, which is the attempt this one
			// follows.
			if at.Attempts[n.ID]-before.Attempts[n.ID] < max(n.Retry.PerEntry, 1) {
				return Previous{}, false
			}
			failed, ok := before.Entries[n.ID]
			if !ok {
				failed = at.Seq
			}
			return Previous{Attempt: count, Entry: failed}, true
		}
		if slices.Contains(before.Next, n.ID) {
			ran, ok := before.Entries[n.ID]
			if !ok {
				ran = writesAt(before)
			}
			if ran != entry {
				return Previous{}, false
			}
		}
		at = before
	}
	return Previous{}, false
}

// attemptError is one failed attempt at a node, numbered the way Attempt
// numbers it, so the number in a node's error matches the one on the
// spans its tool calls left.
type attemptError struct {
	attempt int
	err     error
}

// attemptErrors is every failed attempt of one entry into a node, in
// order. Each one is kept because a retry can fail differently from the
// attempt before it. The first error is often the cause and the last a
// consequence of retrying on top of what the first left behind, so
// reporting only the last can hide the one worth reading.
//
// Each attempt's message is cut by textlimit.Truncate, the limit a span's
// error is held to. It is usually text a server wrote, it is what
// Checkpoint.Error stores, and five attempts each failing with a 100 KB
// message would otherwise store half a megabyte on one checkpoint. The
// errors themselves are kept whole.
//
// Unwrap hands back every attempt's error, so errors.As still finds a
// typed error whichever attempt raised it.
type attemptErrors []attemptError

func (a attemptErrors) Error() string {
	parts := make([]string, len(a))
	for i, f := range a {
		parts[i] = fmt.Sprintf("attempt %d: %s", f.attempt, textlimit.Truncate(f.err.Error()))
	}
	return strings.Join(parts, "; ")
}

func (a attemptErrors) Unwrap() []error {
	out := make([]error, len(a))
	for i, f := range a {
		out[i] = f.err
	}
	return out
}

// dispatch hands the node to its Runner, or to Resume when this call is the
// one super-step carrying a person's answer back to a park.
//
// step already refused a park from a Runner that is not a Resumer, so a
// missing Resume here means the wiring changed between the park and the
// answer, which a park outliving its process makes possible. It fails the
// call rather than panicking on the assertion.
func (e *Executor) dispatch(ctx context.Context, n *Node, s *State, answer *Answer) (Result, error) {
	if answer == nil {
		return e.Runner.Run(ctx, n, s)
	}
	r, ok := e.Runner.(Resumer)
	if !ok {
		return Result{}, fmt.Errorf("node %q has an answer waiting, but its runner %T does not implement Resumer", n.ID, e.Runner)
	}
	return r.Resume(ctx, n, s, *answer)
}

// advance computes the nodes active in the next super-step.
//
// A target that declares join does not activate the moment some route
// names it. A wait-mode join needs every predecessor it names to arrive,
// meaning the predecessor's own route names the join as a target, not
// merely that the predecessor has run. The moment a named predecessor
// routes anywhere else, the join can never fire in this run: waiting for
// the rest to weigh in would run it on a partial answer, which is exactly
// what an unequal branch length already breaks. An any-mode join activates
// on the first arrival and absorbs the rest, which would otherwise be
// indistinguishable from a second, unwanted run of the same node.
func (e *Executor) advance(cur *Checkpoint, routes map[string]string, continuing map[string]bool) (next []string, settled map[string][]string, fired map[string]bool, abandoned map[string]bool, entered map[string]string, err error) {
	settled = cloneSettled(cur.Settled)
	fired = cloneFired(cur.Fired)
	abandoned = cloneFired(cur.Abandoned)
	// Which of next is being entered, and by which route, for Enter.
	// A node absent from it is one continuing rather than one arrived
	// at, and a node present with an empty route arrived by no single
	// one: see Executor.Enter.
	entered = map[string]string{}

	seen := map[string]bool{}
	add := func(id, route string) {
		if seen[id] {
			return
		}
		seen[id] = true
		next = append(next, id)
		entered[id] = route
	}

	// abandon records that a named predecessor has resolved without
	// arriving at joinID, which kills it for the rest of this run: a wait
	// list is an AND, and one dissent is final. Idempotent, so calling it
	// more than once for the same join costs nothing.
	abandon := func(joinID string) {
		abandoned[joinID] = true
		delete(settled, joinID)
	}

	for _, id := range cur.Next {
		if continuing[id] {
			// One node still running, not a transition, so it is not
			// entered again.
			add(id, "")
			delete(entered, id)
			continue
		}

		label, ok := routes[id]
		if !ok {
			continue
		}

		edge, hasEdge := e.Graph.Edge(id)
		if !hasEdge {
			// No outgoing edge means this branch of the graph is done, and
			// any join waiting on id has just learned it will never arrive.
			for _, joinID := range joinsAwaiting(e.Graph, id) {
				abandon(joinID)
			}
			continue
		}

		// A node with one way out may leave the label empty rather than
		// naming its only route.
		//
		// The error route is never that way out. It belongs to a node that
		// ran out of attempts, and step names it explicitly when that
		// happens, so a node that succeeded has not taken it. A node whose
		// only edge is the error route ends its branch on success, the same
		// as a node with no edge at all: without this, a rollback wired
		// behind a deploy runs after every deploy that worked.
		if label == "" {
			ways := waysOut(edge)
			if len(ways) == 0 {
				for _, joinID := range joinsAwaiting(e.Graph, id) {
					abandon(joinID)
				}
				continue
			}
			if len(ways) > 1 {
				return nil, nil, nil, nil, nil, fmt.Errorf("node %q emitted no route but has %d to choose from", id, len(ways))
			}
			label = ways[0]
		}

		targets, ok := edge.Targets(label)
		if !ok {
			return nil, nil, nil, nil, nil, fmt.Errorf("node %q emitted route %q, which has no edge", id, label)
		}

		targeted := make(map[string]bool, len(targets))
		for _, t := range targets {
			targeted[t] = true
		}
		for _, joinID := range joinsAwaiting(e.Graph, id) {
			// A join already abandoned by an earlier arrival this same
			// step is done for good. Recording a later arrival here would
			// resurrect it with a partial list that can never complete,
			// since the predecessor that killed it will not run again.
			if abandoned[joinID] {
				continue
			}
			if targeted[joinID] {
				settled[joinID] = addSorted(settled[joinID], id)
			} else {
				abandon(joinID)
			}
		}

		for _, t := range targets {
			n, hasNode := e.Graph.Node(t)
			if !hasNode || n.Join == nil {
				add(t, label)
				continue
			}
			if n.Join.Any {
				if fired[t] {
					continue // absorbed: a slower sibling arrived after the first
				}
				fired[t] = true
				add(t, label)
				continue
			}
			// Wait mode: whether this arrival completes the join is
			// decided below, alongside every other wait-mode join, once
			// every arrival this step is recorded.
		}
	}

	// A wait-mode join fires once its list is complete, whether or not the
	// arrival that completed it is one whose route named it as a target.
	for _, n := range e.Graph.Nodes {
		if n.Join == nil || n.Join.Any || abandoned[n.ID] {
			continue
		}
		if !joinComplete(n.Join, settled[n.ID]) {
			continue
		}
		delete(settled, n.ID)
		// A wait-mode join is reached by every predecessor its list
		// names, so no one route led to it.
		add(n.ID, "")
	}

	sort.Strings(next)

	// Reaching the end of a run with a wait-mode join still incomplete
	// means a predecessor it names never ran at all: not by arriving, and
	// not by visibly resolving elsewhere either. A join that lost a named
	// predecessor to another route is abandoned, not stuck, and does not
	// belong here. This is what is left once that case is excluded: a
	// predecessor the graph promised an arrival from that the run never
	// produced, and reporting success would hide it.
	if len(next) == 0 && len(settled) > 0 {
		return nil, nil, nil, nil, nil, deadlockError(settled)
	}

	return next, settled, fired, abandoned, entered, nil
}

// joinsAwaiting returns the ids of every wait-mode join that names id as
// one of its predecessors.
func joinsAwaiting(g *Graph, id string) []string {
	var out []string
	for _, n := range g.Nodes {
		if n.Join == nil || n.Join.Any {
			continue
		}
		for _, w := range n.Join.Wait {
			if w == id {
				out = append(out, n.ID)
				break
			}
		}
	}
	return out
}

// joinComplete reports whether every predecessor a wait-mode join names
// has arrived.
func joinComplete(j *Join, have []string) bool {
	if len(have) < len(j.Wait) {
		return false
	}
	set := make(map[string]bool, len(have))
	for _, id := range have {
		set[id] = true
	}
	for _, w := range j.Wait {
		if !set[w] {
			return false
		}
	}
	return true
}

// deadlockError names the joins a run stalled on.
func deadlockError(settled map[string][]string) error {
	var stuck []string
	for id := range settled {
		stuck = append(stuck, id)
	}
	sort.Strings(stuck)

	var errs []error
	for _, id := range stuck {
		errs = append(errs, fmt.Errorf("join %q is still waiting on %v", id, settled[id]))
	}
	return &nodeError{node: stuck[0], err: errors.Join(errs...)}
}

func cloneSettled(in map[string][]string) map[string][]string {
	out := make(map[string][]string, len(in))
	for k, v := range in {
		out[k] = append([]string(nil), v...)
	}
	return out
}

func cloneFired(in map[string]bool) map[string]bool {
	out := make(map[string]bool, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// addSorted returns list with id inserted if it was not already present,
// kept sorted so the same set of arrivals produces the same slice
// regardless of the order they resolved in.
func addSorted(list []string, id string) []string {
	for _, existing := range list {
		if existing == id {
			return list
		}
	}
	out := append(append([]string(nil), list...), id)
	sort.Strings(out)
	return out
}

// waysOut returns the labels a node can leave by having succeeded, sorted
// so the error a caller sees does not depend on map iteration order.
func waysOut(e *Edge) []string {
	var out []string
	for label := range e.Routes {
		if label != ErrorRoute {
			out = append(out, label)
		}
	}
	sort.Strings(out)
	return out
}

// parkedOn returns the first human node among the active set, which is
// where the run stops and waits for a person.
func (e *Executor) parkedOn(active []string) string {
	for _, id := range active {
		if n, ok := e.Graph.Node(id); ok && n.Kind == KindHuman {
			return id
		}
	}
	return ""
}

// park saves a checkpoint that stops the run at id and waits for a person,
// mirroring the status and Node a human node produces via parkedOn. Unlike
// that case, cur here is a super-step already partway through: State,
// Next, Settled, Fired, and Abandoned are exactly what cur held
// before this step began (Clone carries them over untouched), because
// nothing this step computed is trustworthy once one of its nodes could
// not finish. Attempts and Entries are the exceptions, and are this
// step's: see the body. Approve is what turns this back into a running
// checkpoint, by attaching an Answer for id and handing the step to Run
// again.
//
// payload is the Runner's own bookkeeping for the parked call, kept here
// so it can be handed back on the Answer (see Result.ParkPayload), and
// surface is what the call would do, kept for whoever renders the wait
// (see Result.ParkSurface).
func (e *Executor) park(ctx context.Context, cur *Checkpoint, id string, payload json.RawMessage, surface string, attempts, entries map[string]int) (*Checkpoint, error) {
	out := cur.Clone()
	// The failures this step
	// already counted stay counted, or resuming would refund them and run
	// the next attempt under a number an earlier attempt already used. And
	// every node the rerun step will run is partway through the entry this
	// step gave it, so the rerun continues that entry rather than starting
	// one.
	out.Attempts = attempts
	out.Entries = entries
	out.Status = StatusAwaitingApproval
	out.Node = id
	out.ParkPayload = payload
	out.ParkSurface = surface
	// Cleared because Clone carries forward the Answer this step already
	// consumed, and a checkpoint waiting on a person must not look like
	// one a person has answered. Approve overwrites it before it could be
	// delivered twice, so this is about what the checkpoint claims rather
	// than about the run taking a wrong turn.
	out.Answer = nil
	// Cleared so the store stamps the moment the run stopped to ask. Clone
	// carries the time of the checkpoint written before this step ran, and
	// a store only fills the field in when it is unset, so keeping it would
	// date the park to before the work that discovered it and report every
	// wait for a person as instant.
	out.CreatedAt = time.Time{}
	return e.save(ctx, out)
}

func (e *Executor) hasErrorRoute(id string) bool {
	edge, ok := e.Graph.Edge(id)
	if !ok {
		return false
	}
	targets, ok := edge.Targets(ErrorRoute)
	return ok && len(targets) > 0
}

// nodeError names the node a step failed in. The failed checkpoint records
// where a run stopped, and without this it would inherit the node from the
// checkpoint before it, which names the last node that worked.
type nodeError struct {
	node string
	err  error
}

func (e *nodeError) Error() string { return e.err.Error() }
func (e *nodeError) Unwrap() error { return e.err }

// spentAttempts carries the retry budget a failed step had counted when
// it failed, which fail records on the failed checkpoint in place of the
// count from before the step.
type spentAttempts struct {
	attempts map[string]int
	err      error
}

func (e *spentAttempts) Error() string { return e.err.Error() }
func (e *spentAttempts) Unwrap() error { return e.err }

// save is the one way the executor writes a checkpoint. It stamps the
// graph's name and fingerprint on every one, not only on a park, so any
// checkpoint can say which definition wrote it: a resume reads the newest
// one, whatever kind it is, and a park that inherited an unstamped
// checkpoint through Clone would otherwise carry nothing.
func (e *Executor) save(ctx context.Context, c *Checkpoint) (*Checkpoint, error) {
	c.GraphName = e.Graph.Name
	c.Fingerprint = e.Graph.Fingerprint()
	return e.Checkpointer.Save(ctx, c)
}

// finish writes the terminal checkpoint for a run.
func (e *Executor) finish(ctx context.Context, cur *Checkpoint, status RunStatus) (*Checkpoint, error) {
	out := cur.Clone()
	out.Status = status
	out.Next = nil
	out.Entries = nil
	// A terminal checkpoint marks the end of the run, not another turn of an
	// agent loop, so it must not be counted as one.
	out.Depth = 0
	return e.save(ctx, out)
}

// fail records a failed run and returns the error alongside the checkpoint,
// so a caller can both see what went wrong and rewind to it.
func (e *Executor) fail(ctx context.Context, cur *Checkpoint, cause error) (*Checkpoint, error) {
	out := cur.Clone()
	out.Status = StatusFailed
	out.Next = nil
	out.Entries = nil
	out.Depth = 0
	out.Error = cause.Error()
	// Cleared so the store stamps when the run failed. cur carries the
	// time of the checkpoint before the failing step, which would date the
	// failure to before the work that failed.
	out.CreatedAt = time.Time{}
	var spent *spentAttempts
	if errors.As(cause, &spent) {
		out.Attempts = spent.attempts
	}

	// A failure inside a node names it. One that belongs to the step as a
	// whole, such as a write conflict between several nodes or a run that
	// never converged, names
	// nothing, and saying it stopped at the last node that succeeded would
	// point at the wrong place.
	var failed *nodeError
	if errors.As(cause, &failed) {
		out.Node = failed.node
	} else {
		out.Node = ""
	}

	saved, err := e.save(ctx, out)
	if err != nil {
		return nil, errors.Join(cause, err)
	}
	return saved, cause
}

// Approve records a person's decision on a parked run and clears the way
// for the next call to Run.
//
// at is the Seq of the checkpoint the question was rendered from, and an
// answer given against any other one is refused (see checkStale). It makes
// (ThreadID, Seq) the correlation key a delivery channel puts in a
// callback payload or a UI control.
//
// route is the label the person chose. A review step that can send work
// back offers more than one, and there is no sensible default between
// "approved" and "rework", so the caller has to say. It may be empty when
// the node has a single way out, which covers a plain acknowledgement. One
// the node does not offer is refused (see checkRoute), as is any answer
// once the definition has changed under the park (see checkDefinition).
//
// writes are any values the person supplied, and may be empty.
//
// A run that is not waiting for anyone is left alone.
//
// What happens next depends on why the run parked. A KindHuman node has no
// Runner at all: the person's route is the node's entire output, so Approve
// resolves it immediately with advance, below. Any other kind reached this
// state through Result.Park (see park), meaning a Runner started the work
// and could not finish it without an answer. That Runner is the only thing
// that knows how to finish, so Approve cannot resolve a route on the
// node's behalf here. Instead it stores route and writes as the
// checkpoint's Answer and hands the checkpoint back with Next unchanged
// and Status running again, so the next call to Run retries the step,
// hands the Answer to that one node's Runner through Resumer, and lets the
// ordinary routing at the end of step decide what comes after. The Answer
// also carries back the Runner's own ParkPayload and how long the person
// took, both read off the durable checkpoints rather than from anything the
// Runner held in memory.
func (e *Executor) Approve(ctx context.Context, threadID string, at int, route string, writes Writes) (*Checkpoint, error) {
	cur, err := e.Checkpointer.Latest(ctx, threadID)
	if err != nil {
		return nil, err
	}
	if err := checkStale(cur, at); err != nil {
		return nil, err
	}
	if cur.Status != StatusAwaitingApproval {
		return nil, fmt.Errorf("thread %q is %s, not waiting for approval", threadID, cur.Status)
	}

	n, ok := e.Graph.Node(cur.Node)
	if !ok {
		return nil, fmt.Errorf("approving thread %q: node %q no longer exists in the graph", threadID, cur.Node)
	}
	if err := checkDefinition(cur, e.Graph); err != nil {
		return nil, err
	}
	if err := e.checkRoute(cur, n, route); err != nil {
		return nil, err
	}

	if n.Kind != KindHuman {
		// One reading of the clock, used both to stamp this checkpoint and
		// to price the wait, so the two cannot disagree about when the
		// person answered.
		now := nowFunc()
		out := cur.Clone()
		out.Status = StatusRunning
		out.CreatedAt = now
		out.Answer = &Answer{
			Node:    cur.Node,
			Route:   route,
			Writes:  writes,
			Payload: cur.ParkPayload,
			Waited:  now.Sub(cur.CreatedAt),
		}
		return e.save(ctx, out)
	}

	state := cur.State.Clone()
	if len(writes) > 0 {
		if err := state.Merge(e.Graph.Channels, map[string]Writes{cur.Node: writes}); err != nil {
			return nil, err
		}
	}

	// The entered map is dropped: Approve writes the frontier and
	// returns, and the Run that picks the thread up next re-seeds it,
	// since the transition that produced it happened before that run and
	// may have happened in another process. See Executor.Enter.
	next, settled, fired, abandoned, _, err := e.advance(cur, map[string]string{cur.Node: route}, nil)
	if err != nil {
		return nil, fmt.Errorf("approving %q on thread %q: %w", cur.Node, threadID, err)
	}

	return e.save(ctx, &Checkpoint{
		ThreadID:  threadID,
		Status:    StatusRunning,
		Node:      cur.Node,
		State:     state,
		Next:      next,
		Attempts:  cloneAttempts(cur.Attempts),
		Settled:   settled,
		Fired:     fired,
		Abandoned: abandoned,
	})
}

// checkStale is the first thing Approve asks about an answer: the
// checkpoint the question was rendered from has to still be the thread's
// latest. Approve applies the route to whatever the thread is parked on
// now, so without this an answer to a question that expired or was
// resolved elsewhere authorizes the next one instead. It comes before
// every other check because a stale answer makes anything read off the
// current node a fact about a checkpoint the person never saw.
func checkStale(cur *Checkpoint, at int) error {
	if cur.Seq == at {
		return nil
	}
	return fmt.Errorf("answer for thread %q is stale: it was given at checkpoint %d and the thread is now at %d",
		cur.ThreadID, at, cur.Seq)
}

// checkDefinition is what Approve asks next, once checkStale has shown the
// answer is to the question the thread is parked on now: the definition
// that question was asked under has to be the one it will be resumed
// under. Approve re-reads the node from the live graph, and a Runner
// re-reads its tool, its arguments and its routes from there too, so a
// node edited in the YAML while the person decided would otherwise run as
// edited under an approval given for what was shown. It comes before
// checkRoute because the routes are read off that same live node, and a
// changed definition makes them choices the person was never offered.
//
// A checkpoint with no fingerprint was written before the field existed.
// That is unknown rather than changed, and it passes: refusing it would
// strand every run parked before the upgrade, about which nothing is known
// to be wrong. The remedy for a refusal is to run the new definition, not
// to approve something the person was not shown.
func checkDefinition(cur *Checkpoint, g *Graph) error {
	if cur.Fingerprint == "" || cur.Fingerprint == g.Fingerprint() {
		return nil
	}
	return fmt.Errorf("answer for thread %q is for node %q of a definition that has changed since the run parked: it would resume against a node the person was not shown, so the run has to be started again under the new definition",
		cur.ThreadID, cur.Node)
}

// checkRoute is what Approve asks last, once checkStale has shown the
// answer is to the question the thread is parked on now and
// checkDefinition that the question still reads as it did: route has to be
// one of the choices that question offered. For a human node those are
// n.Routes. For any other parked kind they are whatever the Runner
// declares through Asker, and a Runner that declares nothing leaves the
// route to its own Resume, which is then the only thing that can judge it.
//
// The choices are read off the current node, which is why this cannot come
// before checkStale: a stale answer makes them choices the person was
// never shown. Refusing here, at the moment of choosing and naming what
// was offered, is what lets a Runner drop its own check at resume, one
// step later and with a worse error.
//
// An empty route stands for the one way out of a node that has at most
// one, the plain acknowledgement Approve allows.
func (e *Executor) checkRoute(cur *Checkpoint, n *Node, route string) error {
	offered := n.Routes
	if n.Kind != KindHuman {
		asker, ok := e.Runner.(Asker)
		if !ok {
			return nil
		}
		if offered = asker.AskRoutes(n); offered == nil {
			return nil
		}
	}
	if route == "" && len(offered) <= 1 {
		return nil
	}
	for _, o := range offered {
		if o == route {
			return nil
		}
	}
	return fmt.Errorf("answer for thread %q chose route %q, which node %q does not offer: the choices are %q",
		cur.ThreadID, route, n.ID, offered)
}

func cloneAttempts(in map[string]int) map[string]int {
	out := make(map[string]int, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
