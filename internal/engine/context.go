package engine

import "context"

type ctxKey int

const (
	ctxKeyThreadID ctxKey = iota
	ctxKeyAnswer
)

// ThreadID returns the id of the thread a Runner is executing under. Run
// sets it once, before the super-step loop starts, so it is available to
// every Runner.Run call the thread makes for the rest of that call to Run,
// including calls made while resuming a parked node.
//
// A Runner that needs to remember something about a call across a park
// (internal/tools' dispatcher does, to price the latency of an Ask verdict
// once it resolves) has nowhere else to get the thread id from: Run takes
// it as a bare string, and Runner.Run is never handed the Checkpoint.
func ThreadID(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(ctxKeyThreadID).(string)
	return id, ok
}

func withThreadID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, ctxKeyThreadID, id)
}

// Answer carries a person's resolution of a parked non-human node forward
// into the call that resumes it.
//
// Result.Park is how a Runner tells the executor to stop the run and wait
// for a person, the same way a human node does, without being a human node
// itself: internal/tools' dispatcher returns it on a permissions Ask
// verdict, since it discovers the need to park from inside its own Run
// call rather than the executor knowing upfront the way parkedOn does for
// KindHuman.
//
// Approve is how that person's decision comes back in. For a parked node
// that is not KindHuman, Approve cannot resolve a route itself the way it
// does for a human node, because whatever the node was going to produce
// depends on running it, and only its Runner knows how. Approve instead
// stores the decision on the checkpoint as an Answer, and the super-step
// that resumes the node passes it through context to that one node's
// Runner.Run call, keyed so a fork of several nodes parked at different
// times cannot cross-deliver an answer to the wrong one.
//
// Route and Writes are exactly what was passed to Approve. Engine does not
// interpret Route beyond handing it back: a human node treats it as an
// edge label, but nothing requires a Runner using Park to agree, and
// internal/tools defines its own convention for it (see RouteApprove and
// RouteDeny in that package).
type Answer struct {
	Node   string
	Route  string
	Writes Writes
}

// AnswerFromContext returns the Answer set for the node currently running,
// if this call is the one super-step that resumes a park. It is unset on
// every other call, including the first attempt that discovered Ask.
func AnswerFromContext(ctx context.Context) (Answer, bool) {
	a, ok := ctx.Value(ctxKeyAnswer).(Answer)
	return a, ok
}

func withAnswer(ctx context.Context, a Answer) context.Context {
	return context.WithValue(ctx, ctxKeyAnswer, a)
}
