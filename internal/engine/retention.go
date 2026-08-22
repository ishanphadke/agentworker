package engine

import (
	"context"
	"encoding/json"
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
// sources separate matters: checkpoints are pruned when a run succeeds,
// while spans live under their own TTL and feed the permission advisor.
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
func Retain(ctx context.Context, cp Checkpointer, threadID string, policy Retention, status RunStatus) (int, error) {
	if !status.Terminal() {
		return 0, nil
	}

	keep := policy.OnSuccess
	if status.Failure() {
		keep = policy.OnFailure
	}
	if keep == RetainKeepAll {
		return 0, nil
	}

	saved, err := cp.List(ctx, threadID)
	if err != nil {
		return 0, err
	}
	if len(saved) == 0 {
		return 0, nil
	}

	last := saved[0].Seq
	for _, c := range saved {
		if c.Seq > last {
			last = c.Seq
		}
	}
	return cp.Prune(ctx, threadID, []int{last})
}

// ExpireApprovals sweeps threads parked for a person and marks the ones
// that have waited too long, returning the thread ids it changed.
//
// The limit is DefaultApprovalExpiry unless the human node the run stopped
// on overrides it. A node set to never is skipped, which is how a standing
// review step survives a sweep meant for unattended prompts.
//
// now is passed in so the sweep is testable without waiting three days.
func ExpireApprovals(ctx context.Context, cp Checkpointer, g *Graph, now time.Time) ([]string, error) {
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
		if latest.Status != StatusAwaitingApproval {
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
	// node set to never.
	Expires time.Time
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
// hiding it would be worse than describing it thinly.
//
// now decides what is still pending. An ask past the limit approvalLimit
// gives it is left out: ExpireApprovals abandons it on its next sweep, and
// an inbox that showed it would invite an answer to a question the run is
// about to be given up on. It is left out rather than abandoned here
// because reading the inbox must not write to the store.
func Pending(ctx context.Context, cp Checkpointer, g *Graph, r Runner, now time.Time) ([]PendingAsk, error) {
	threads, err := cp.Threads(ctx)
	if err != nil {
		return nil, err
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
			Surface:  latest.ParkSurface,
			Payload:  latest.ParkPayload,
			Since:    latest.CreatedAt,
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
