package engine

import "context"

type ctxKey int

const ctxKeyThreadID ctxKey = iota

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
