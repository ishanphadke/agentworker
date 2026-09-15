package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"
)

// DefaultApprovalExpiry is how long a permission ask waits before its run
// is treated as abandoned. Without an expiry a parked run never reaches a
// terminal state, so it is never reported on and never pruned, and threads
// holding full checkpoint history accumulate forever.
//
// A human node the author placed deliberately may override this, including
// never, so a weekly review step is not killed by a default meant for
// unattended prompts.
const DefaultApprovalExpiry = 3 * 24 * time.Hour

// DefaultFailureExpiry is how long a failed run's checkpoints are kept
// before ExpireFailures deletes them, the seven days DESIGN.md gives a
// failure to be rewound and looked at. It is the default the sweep's
// caller configures around, and the sweep itself takes the lifetime it
// is given.
const DefaultFailureExpiry = 7 * 24 * time.Hour

// ToolUsage is one tool's activity in a run, split by what the permission
// engine decided. The split is what makes a report useful for tuning rules
// rather than only for reading after the fact.
type ToolUsage struct {
	Tool    string
	Calls   int
	Allowed int
	Asked   int
	Denied  int
}

// Report is the durable record of one run. It is written when a run reaches
// a terminal state and outlives both the checkpoints and the spans it was
// built from, which is what lets a successful run be pruned without losing
// the account of what it did.
type Report struct {
	ThreadID string
	Graph    string
	Status   RunStatus

	Steps    int
	Started  time.Time
	Ended    time.Time
	Duration time.Duration

	// WaitingForHuman is time the run spent parked. It is separated from
	// Duration because a run that sat in the approvals inbox overnight is
	// not a slow run, and folding the two together says it was.
	WaitingForHuman time.Duration

	// FailedNode names where a failed run stopped.
	FailedNode string

	// AgentIterations counts the steps each agent node took. Hitting a
	// budget is a distinct outcome from finishing, and this is what shows
	// which node got there.
	AgentIterations map[string]int

	// Tools and Tokens come from trace spans, which checkpoints do not
	// carry. BuildReport leaves them empty and internal/observability
	// fills them in, since it owns the span store and the permission
	// verdicts recorded on each call.
	Tools  []ToolUsage
	Tokens map[string]int
}

// BuildReport summarizes a finished run from its checkpoints.
//
// Everything here is derivable from the checkpoint history. The fields that
// are not, meaning tool calls with their verdicts and token usage, come
// from spans and are filled in by the observability layer. Keeping the two
// sources separate matters because the two stores are kept on different
// terms. Checkpoints are operational: Retain prunes a successful run's to
// its last step when the run finishes, and ExpireFailures deletes a failed
// run's once they have aged past a lifetime. Spans are analytical: nothing
// in this package touches them, and whether they are ever expired, and
// after how long, is the span store's own affair (see
// internal/observability), decided by whoever runs the sweeps, since they
// feed the permission advisor and it reads nothing else.
func BuildReport(ctx context.Context, cp Checkpointer, threadID, graph string) (*Report, error) {
	saved, err := cp.List(ctx, threadID)
	if err != nil {
		return nil, err
	}
	if len(saved) == 0 {
		return nil, fmt.Errorf("%w: %q", ErrNoCheckpoint, threadID)
	}

	sort.Slice(saved, func(i, j int) bool { return saved[i].Seq < saved[j].Seq })
	first, last := saved[0], saved[len(saved)-1]

	r := &Report{
		ThreadID:        threadID,
		Graph:           graph,
		Status:          last.Status,
		Steps:           len(saved),
		Started:         first.CreatedAt,
		Ended:           last.CreatedAt,
		Duration:        last.CreatedAt.Sub(first.CreatedAt),
		AgentIterations: map[string]int{},
		Tokens:          map[string]int{},
	}

	if last.Status.Failure() {
		r.FailedNode = last.Node
	}

	for i, c := range saved {
		// A checkpoint written inside a node rather than between nodes is
		// an agent iteration.
		if c.Depth > 0 && c.Node != "" {
			r.AgentIterations[c.Node]++
		}
		// Time parked is the gap between a checkpoint that stopped for a
		// person and whatever came next.
		if c.Status == StatusAwaitingApproval && i+1 < len(saved) {
			r.WaitingForHuman += saved[i+1].CreatedAt.Sub(c.CreatedAt)
		}
	}

	return r, nil
}

// Retain applies a graph's retention policy to a finished thread and
// returns how many checkpoints it deleted.
//
// Success prunes the intermediate steps and keeps the last, so a finished
// thread can still be continued or forked. Every other terminal status
// keeps everything, because failure is when someone wants to rewind and
// look, and that includes a run someone cancelled after spotting a problem.
//
// A run that has not finished is left alone. So is one parked for a person,
// where the checkpoint is the pending work.
//
// So is a thread another graph ran, which its newest checkpoint says by
// fingerprint (see ofAnotherGraph). What to keep of a run is the business
// of the graph that ran it, and g's policy says nothing about that graph's
// threads: a pass under g that reached one, as a sweep over Threads would,
// would prune a run under a policy its own definition may not have set,
// the mistake ExpireApprovals refuses to make for a parked thread. g is
// required, where the sweep tolerates none, because the policy comes off
// it: with no graph in hand nothing says what to keep, and taking the
// default would prune a thread whose graph said keep_all.
//
// status is the caller's account of how the run ended, and the thread's
// newest checkpoint has to still agree with it. Rewind is what ordinarily
// makes the two disagree: it appends the step it went back to as a new
// head rather than pruning the tail, so the newest checkpoint becomes the
// resume point of a run that is going again rather than the step the run
// finished on. Pruning to it would delete the checkpoint that recorded the
// outcome, leaving a live thread holding one step and no report able to
// say the run ever finished. Choosing the policy by a status the thread
// has moved past is the same mistake from the other side, and prunes a
// failure someone rewound into under the rule for a success.
//
// A thread that disagrees is left alone rather than pruned on the strength
// of an account that has gone stale. Nothing is lost by waiting: the next
// caller to finish that thread reads its own outcome off it and prunes
// then, and pruning is the one thing here that cannot be taken back.
func Retain(ctx context.Context, cp Checkpointer, g *Graph, threadID string, status RunStatus) (int, error) {
	if g == nil {
		return 0, errors.New("retain needs a graph: its policy says what to keep, and its fingerprint says which threads are its to keep it of")
	}
	if !status.Terminal() {
		return 0, nil
	}

	keep := g.Retention.OnSuccess
	if status.Failure() {
		keep = g.Retention.OnFailure
	}
	if keep == RetainKeepAll {
		return 0, nil
	}

	head, err := cp.Latest(ctx, threadID)
	if err != nil {
		if errors.Is(err, ErrNoCheckpoint) {
			return 0, nil
		}
		return 0, err
	}
	if head.Status != status || ofAnotherGraph(head, g.Fingerprint()) {
		return 0, nil
	}
	return cp.Prune(ctx, threadID, []int{head.Seq})
}

// ExpireApprovals sweeps the threads g parked for a person and marks the
// ones that have waited too long, returning the thread ids it changed.
//
// The limit is DefaultApprovalExpiry unless the human node the run stopped
// on overrides it. A node set to never is skipped, which is how a standing
// review step survives a sweep meant for unattended prompts.
//
// A thread another graph parked is left alone entirely, override or
// default: its checkpoint says which graph wrote it, by fingerprint, and
// g's nodes say nothing about that graph's limits. A node of g's by the
// same name is a different node, and the default is no better a guess,
// since the other graph may have said never. That graph's own sweep is the
// one that knows. Until the sweep runs from something that holds every
// graph, a thread whose graph is never run again is left waiting, which
// is the honest cost of not guessing.
//
// now is passed in so the sweep is testable without waiting three days.
func ExpireApprovals(ctx context.Context, cp Checkpointer, g *Graph, now time.Time) ([]string, error) {
	threads, err := cp.Threads(ctx)
	if err != nil {
		return nil, err
	}

	var fp string
	if g != nil {
		fp = g.Fingerprint()
	}

	var expired []string
	for _, id := range threads {
		latest, err := cp.Latest(ctx, id)
		if err != nil {
			return nil, err
		}
		if latest.Status != StatusAwaitingApproval || ofAnotherGraph(latest, fp) {
			continue
		}

		limit, skip := approvalLimit(g, latest.Node)
		if skip {
			continue
		}
		if now.Sub(latest.CreatedAt) < limit {
			continue
		}

		abandoned := latest.Clone()
		abandoned.Status = StatusApprovalAbandoned
		abandoned.Next = nil
		// Stamped with the sweep, not the moment the run parked. A store
		// only fills this in when it is unset, so the clone would otherwise
		// carry the parked checkpoint's time and the report would say the
		// run ended the instant it stopped to ask.
		abandoned.CreatedAt = now
		if _, err := cp.Save(ctx, abandoned); err != nil {
			return nil, err
		}
		expired = append(expired, id)
	}
	return expired, nil
}

// ExpireFailures sweeps the threads whose runs failed and deletes every
// checkpoint of the ones that have sat for longer than ttl, returning the
// thread ids it emptied.
//
// Failure is what keeps a run's checkpoints (see Retain), because failure
// is when someone wants to rewind and look, and nobody rewinds into a
// failure from months ago. The checkpoints of a run that failed, was
// cancelled, exhausted its budget or was abandoned waiting for a person
// hold whatever passed through its channels, in full, and are the bulk of
// a store that otherwise only grows. ttl is the age at which looking is
// over, measured from the thread's newest checkpoint, which for every
// failure is the one that recorded it: an abandoned approval is stamped
// with the time it was swept, so its lifetime starts when it was given up
// on rather than when it parked.
//
// Nothing else is touched, and each exclusion is deliberate. A run that
// succeeded keeps what Retain left it however old it is: that last
// checkpoint is the record that the run happened and what it produced,
// and the report that would outlive it does not exist yet. A run parked
// for a person is ExpireApprovals' to judge, by the limit its own graph
// sets, including never, which an age alone would override. A run whose
// newest checkpoint says running is left alone too, whatever its age: the
// store cannot tell a run in flight in another process from one whose
// process died mid-step, and a thread an executor may still append to is
// not the sweep's to empty.
//
// The graph's retention policy is not consulted, since it says what to
// keep of a run and never for how long, and neither is the thread's
// fingerprint: age is a fact about the store, and whoever runs the store
// is who sets ttl. A ttl of zero or less is refused rather than read as
// now, since that would empty every failure on the first sweep.
//
// now is passed in so the sweep is testable without waiting a week.
func ExpireFailures(ctx context.Context, cp Checkpointer, now time.Time, ttl time.Duration) ([]string, error) {
	if ttl <= 0 {
		return nil, fmt.Errorf("expiring failed runs needs a positive lifetime, not %v", ttl)
	}

	threads, err := cp.Threads(ctx)
	if err != nil {
		return nil, err
	}

	var expired []string
	for _, id := range threads {
		latest, err := cp.Latest(ctx, id)
		if err != nil {
			return nil, err
		}
		if !latest.Status.Failure() || now.Sub(latest.CreatedAt) < ttl {
			continue
		}
		if _, err := cp.Prune(ctx, id, nil); err != nil {
			return nil, err
		}
		expired = append(expired, id)
	}
	return expired, nil
}

// PendingAsk is one thread waiting on a person, described the way an inbox
// renders it: which question (ThreadID and Seq, the correlation key
// Approve takes), what it is about (Node, Kind, Prompt, Surface), what may
// be said to it (Routes), and how long it has waited and may still wait
// (Since, Expires). Every delivery channel, a CLI listing, a chat bot, a
// UI, is built on this one shape rather than reading checkpoints itself.
type PendingAsk struct {
	ThreadID string
	Seq      int
	Node     string
	Kind     NodeKind

	// Graph is the Name of the graph that parked the thread, as its
	// checkpoint recorded it, and empty for one parked before that was
	// recorded. It is how an inbox over a store several agents share says
	// which one each thread belongs to.
	Graph string

	// Prompt is what the author wrote on a human node. Empty for a
	// permission ask, which has a Surface instead.
	Prompt string

	// Surface is what the parked call would do, in the parking Runner's
	// words (see Checkpoint.ParkSurface). Empty for a human node.
	Surface string

	// Routes are the answers the person may give: n.Routes for a human
	// node, and whatever the Runner that parked any other kind declares
	// through Asker. Nil when nothing declares any, which is the same
	// silence checkRoute reads as "the Runner's own Resume judges it".
	Routes []string

	// Payload is the parking Runner's own bookkeeping, still opaque and
	// still its own, for a channel that wants more than the surface says.
	Payload json.RawMessage

	Since time.Time

	// Expires is when the sweep will abandon the ask, and zero for a human
	// node set to never or for a thread another graph parked, whose limit
	// only that graph's definition can say.
	Expires time.Time

	// Note says what this description leaves out and why, for a renderer
	// to show beside the thread, and is empty when everything above was
	// resolved. It is set for a thread another graph parked, which the
	// checkpoint says by fingerprint: that graph's definition, not the one
	// in hand, holds the node's kind, prompt, routes and expiry, so those
	// are left unset and the thread is listed with what the checkpoint
	// alone knows. A node by the same name in the graph in hand is a
	// different node, and reading the thread through it would offer
	// choices the run was never given.
	Note string
}

// Pending sweeps the store for threads parked for a person and describes
// each one the way a renderer needs it, in thread id order.
//
// It mirrors ExpireApprovals: a scan of Threads with Latest per thread,
// filtered on StatusAwaitingApproval. That is O(threads) with no index,
// which is correct today and is revisited only against a real polling
// number, not up front.
//
// g supplies what a checkpoint does not record: a human node's prompt and
// routes, and the expiry override that decides Expires. r is the Runner
// that parked any other kind, usually a Registry, and its Asker says what
// choices that kind offers. A node g no longer has is still listed, with
// what the checkpoint alone knows, since the thread is still waiting and
// hiding it would be worse than describing it thinly. So is a thread
// another graph parked, which the checkpoint says by fingerprint: it is
// waiting on a person whatever graph is in hand, but only that graph can
// say what it asks and when it expires, so it carries its Graph and a
// Note in place of what g cannot resolve (see ofAnotherGraph).
//
// now decides what is still pending. An ask past the limit approvalLimit
// gives it is left out: ExpireApprovals abandons it on its next sweep, and
// an inbox that showed it would invite an answer to a question the run is
// about to be given up on. It is left out rather than abandoned here
// because reading the inbox must not write to the store. Another graph's
// thread is never left out for its age, since the sweep under g leaves it
// alone and g cannot say what its limit is.
func Pending(ctx context.Context, cp Checkpointer, g *Graph, r Runner, now time.Time) ([]PendingAsk, error) {
	threads, err := cp.Threads(ctx)
	if err != nil {
		return nil, err
	}

	var fp string
	if g != nil {
		fp = g.Fingerprint()
	}

	var out []PendingAsk
	for _, id := range threads {
		latest, err := cp.Latest(ctx, id)
		if err != nil {
			return nil, err
		}
		if latest.Status != StatusAwaitingApproval {
			continue
		}

		ask := PendingAsk{
			ThreadID: id,
			Seq:      latest.Seq,
			Node:     latest.Node,
			Graph:    latest.GraphName,
			Surface:  latest.ParkSurface,
			Payload:  latest.ParkPayload,
			Since:    latest.CreatedAt,
		}
		if ofAnotherGraph(latest, fp) {
			ask.Note = fmt.Sprintf("parked by graph %q, not the given definition, so only what the checkpoint recorded is shown", latest.GraphName)
			out = append(out, ask)
			continue
		}
		if limit, never := approvalLimit(g, latest.Node); !never {
			if now.Sub(latest.CreatedAt) >= limit {
				continue
			}
			ask.Expires = latest.CreatedAt.Add(limit)
		}
		if g != nil {
			if n, ok := g.Node(latest.Node); ok {
				ask.Kind = n.Kind
				ask.Prompt, ask.Routes = askChoices(n, r)
			}
		}
		out = append(out, ask)
	}
	return out, nil
}

// askChoices returns what a person reads and what they may answer on the
// node a run parked on: the prompt and routes the author wrote on a human
// node, or no prompt and the Asker's routes for a kind that parked from
// inside its Runner.
func askChoices(n *Node, r Runner) (prompt string, routes []string) {
	if n.Kind == KindHuman {
		if n.Human != nil {
			prompt = n.Human.Prompt
		}
		return prompt, append([]string(nil), n.Routes...)
	}
	asker, ok := r.(Asker)
	if !ok {
		return "", nil
	}
	return "", asker.AskRoutes(n)
}

// ofAnotherGraph reports whether a checkpoint was written by a graph other
// than the one with the given fingerprint, which makes its thread that
// graph's to judge, describe or prune rather than this one's.
//
// A checkpoint with no fingerprint was written before the field existed.
// That is unknown rather than another's, the reading checkDefinition gives
// the same field, and it is taken as this graph's and read by node name,
// as every sweep and inbox did until the field existed. Taking only the
// default for it would have the first run after the upgrade abandon a
// standing review parked before it, the very harm a graph-aware sweep is
// for, and the executor stamps every checkpoint now, so the unknowns are
// the parks from before the upgrade and nothing newer. With no graph in
// hand at all, the fingerprint is empty and every stamped checkpoint reads
// as another's.
func ofAnotherGraph(c *Checkpoint, fingerprint string) bool {
	return c.Fingerprint != "" && c.Fingerprint != fingerprint
}

// approvalLimit returns how long the run parked on a node may wait, and
// whether it should be left alone entirely.
func approvalLimit(g *Graph, node string) (limit time.Duration, never bool) {
	if g == nil || node == "" {
		return DefaultApprovalExpiry, false
	}
	n, ok := g.Node(node)
	if !ok || n.Kind != KindHuman || n.Human == nil {
		// A permission ask parks on whatever node made the call, so
		// anything that is not an authored review step takes the global
		// default.
		return DefaultApprovalExpiry, false
	}
	if n.Human.Expiry.Never {
		return 0, true
	}
	if n.Human.Expiry.Default() {
		return DefaultApprovalExpiry, false
	}
	return n.Human.Expiry.After, false
}
