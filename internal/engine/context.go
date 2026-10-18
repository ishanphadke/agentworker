package engine

import (
	"context"

	"github.com/ishanphadke/agentworker/internal/observability"
)

type ctxKey int

const (
	ctxKeyThreadID ctxKey = iota
	ctxKeyNodeID
	ctxKeyAttempt
	ctxKeyEntry
	ctxKeyStep
)

// ThreadID returns the id of the thread a Runner is executing under. Run
// sets it once, before the super-step loop starts, so it is available to
// every Runner.Run call the thread makes for the rest of that call to Run,
// including calls made while resuming a parked node.
//
// A Runner that has to name the run it is part of (internal/tools' does,
// since every span it records is keyed by session) has nowhere else to get
// the thread id from: Run takes it as a bare string, and Runner.Run is
// never handed the Checkpoint.
func ThreadID(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(ctxKeyThreadID).(string)
	return id, ok
}

// WithThreadID returns ctx carrying id as the thread ThreadID reports.
// Executor.Run is the caller inside this package. The other is a
// composition root that dispatches tool calls with no run in front of them
// (internal/mcp's memory server, one session per client connection): a
// span is keyed by session and a memory write lands on the calling
// thread's branch, and both read the id from here, so a dispatcher that
// cannot set it cannot trace or write.
func WithThreadID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, ctxKeyThreadID, id)
}

// NodeID returns the id of the node whose attempt a Runner is executing.
// The executor sets it on the context it hands the Runner for each attempt,
// so a Runner sees its own node and never a sibling's, and so does anything
// the Runner passes that context on to. An agent loop handing it to
// internal/tools' Dispatch is the case it exists for: a span, a permission
// scope or a transcript marker can say which node a tool call came from
// without the call carrying it.
//
// It is unset outside a node attempt, such as on a composition root that
// dispatches tool calls with no run in front of them (see WithThreadID).
func NodeID(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(ctxKeyNodeID).(string)
	return id, ok
}

// Attempt returns which attempt at its node a Runner is executing, counted
// from 1. It is set alongside NodeID.
//
// It is the retry budget's count (see Checkpoint.Attempts) plus one: the
// failed runs of this node in this thread so far, plus one. That makes it
// stable across a park and a later process, since it is read from the
// checkpoint, and it is the number a node failure's message gives each
// attempt.
//
// It is not an identity. A success costs the budget nothing, so the
// number repeats:
//   - A cycle that enters the node again after it succeeded starts at the
//     same number the successful attempt had. Entry tells the two apart.
//   - A rewind restores the budget, so attempts after it reuse numbers the
//     abandoned history already used. Entry tells those apart too, since a
//     rewind appends and the node is entered again at a newer seq.
//   - A park reruns its whole super-step on resume, so a sibling that had
//     already succeeded in that step runs again under the same entry and
//     the same number. Step tells the two runs apart.
//
// A failed attempt's number is never reused within its entry, since the
// failure is what advances the count. So node, Entry and Attempt name one
// failed attempt, and node, Step and Attempt name one run of any attempt.
func Attempt(ctx context.Context) (int, bool) {
	n, ok := ctx.Value(ctxKeyAttempt).(int)
	return n, ok
}

// Entry returns which entry into its node a Runner's attempt belongs to:
// the Step of the super-step in which the node was entered. It is set
// alongside NodeID.
//
// An entry spans every attempt the node makes before it routes onward,
// including retries, the super-steps an agent loop continues across with
// Result.More, and the super-step a park reruns on resume. A node entered
// again, by a cycle or an error route, gets a new one. Checkpoint seqs only
// grow within a thread, a rewind included, since a rewind appends, so two
// entries of one thread never share a number. The one way two runs share
// an entry without being one history is a rewind onto a checkpoint written
// inside the node, partway through an agent loop: the rewound run carries
// on that entry, and Step tells it apart from the run it replaced.
func Entry(ctx context.Context) (int, bool) {
	n, ok := ctx.Value(ctxKeyEntry).(int)
	return n, ok
}

// Step returns which super-step a Runner's attempt runs in: the Seq of the
// checkpoint that super-step writes, whether that checkpoint is the step's
// result, a park, a failure or a cancellation. It is set alongside NodeID.
//
// It is what tells apart two runs of one attempt. A park discards its
// super-step and reruns it on resume, under a later Step.
func Step(ctx context.Context) (int, bool) {
	n, ok := ctx.Value(ctxKeyStep).(int)
	return n, ok
}

// withEntry returns ctx carrying entry and step as what Entry and Step
// report.
func withEntry(ctx context.Context, entry, step int) context.Context {
	ctx = context.WithValue(ctx, ctxKeyEntry, entry)
	return context.WithValue(ctx, ctxKeyStep, step)
}

// withAttempt returns ctx carrying node and attempt as what NodeID and
// Attempt report.
func withAttempt(ctx context.Context, node string, attempt int) context.Context {
	ctx = context.WithValue(ctx, ctxKeyNodeID, node)
	return context.WithValue(ctx, ctxKeyAttempt, attempt)
}

// LocateSpan returns span stamped with where in the run ctx says it was
// recorded: Node, Attempt, Entry and Step, from NodeID, Attempt, Entry and
// Step. Outside a node attempt ctx carries none of them and span comes back
// unchanged, which is the "set together or not at all" observability.Span
// requires.
//
// Every producer that records a span from inside a Runner calls this
// rather than reading the accessors itself, so no producer can stamp a
// node and forget the entry, and a span recorded inside a node attempt is
// attributed the same way whichever package recorded it.
func LocateSpan(ctx context.Context, span observability.Span) observability.Span {
	node, ok := NodeID(ctx)
	if !ok {
		return span
	}
	span.Node = node
	span.Attempt, _ = Attempt(ctx)
	span.Entry, _ = Entry(ctx)
	span.Step, _ = Step(ctx)
	return span
}
