package engine

import "context"

type ctxKey int

const (
	ctxKeyThreadID ctxKey = iota
	ctxKeyNodeID
	ctxKeyAttempt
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
// The count is the one the retry budget keeps (see Checkpoint.Attempts):
// failed runs of the node in this thread so far, plus one. A node that
// succeeds costs nothing, so a cycle that enters it again after a success
// sees the same number, and an error route leading back to it sees the
// next one, since the budget is scoped to the run and not to the entry.
// That is what keeps the number stable across a park and a later process:
// it is read from the checkpoint rather than from a counter in memory.
func Attempt(ctx context.Context) (int, bool) {
	n, ok := ctx.Value(ctxKeyAttempt).(int)
	return n, ok
}

// withAttempt returns ctx carrying node and attempt as what NodeID and
// Attempt report.
func withAttempt(ctx context.Context, node string, attempt int) context.Context {
	ctx = context.WithValue(ctx, ctxKeyNodeID, node)
	return context.WithValue(ctx, ctxKeyAttempt, attempt)
}
