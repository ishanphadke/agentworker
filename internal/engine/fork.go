package engine

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Fork continues a run a second time from a step it already took, by
// copying the checkpoint at seq into a thread of its own and returning the
// checkpoint written there.
//
// into is the caller's to choose rather than the engine's to invent. Start,
// Run and Approve all name the thread they act on, nothing in this package
// generates an id, and a fork under an id the caller could not predict is
// one nothing can be asked about afterwards. A thread that already has
// checkpoints is refused with ErrThreadExists for the reason Start gives:
// a second first step would bury the run already there rather than replace
// it, and Latest would then read the newer one.
//
// The source thread is not touched. It is read through Get and never
// written, so the same step can be forked again and again, which is what
// retention already assumes when it keeps the last checkpoint of a
// successful run so the thread can still be continued or forked.
//
// The copy is verbatim apart from its thread id, its retry budget and,
// unless it is parked, its timestamp, so a fork of a parked thread is
// parked too, on the same node, carrying the same ParkPayload and
// ParkSurface. That is not a courtesy. A Runner is required to keep
// nothing about a call in flight in memory, so the payload on the
// checkpoint is the only thing that can finish that call (see Runner and
// Answer.Payload), and a fork that dropped it would be an ask Pending
// lists and Approve cannot resolve. From there the two threads are
// separate questions, since checkStale keys an answer by ThreadID and Seq
// and the store numbers the fork from its own thread.
//
// That holds for a question still open, which is a park that is the
// thread's latest checkpoint, and for no other park. One the thread has
// moved past was ruled on, and a fork of it would put the same question,
// payload and all, back in the inbox under a thread carrying no record of
// the ruling. branchPoint refuses it and says why. The fork of an open
// question keeps the source's timestamp where a fork of a running step
// takes a fresh one: it is the same question asked of a second thread, so
// it is as old as the source and expires with it, and a fork that reset
// the clock would be a way to defer any ask for as long as someone kept
// forking it.
//
// A fork of a terminal checkpoint is terminal too. Next is empty on one,
// and neither the checkpoint nor the graph says which node a finished run
// would take up again, so picking one would be the engine inventing a
// resume point rather than continuing a run. What the fork carries is the
// state the run ended with, under an id of its own.
//
// The retry budget starts over, which is where the copy stops being
// verbatim. Attempts counts the failed runs of each node in one run, and
// a fork is a run of its own: its own thread, its own sequence numbers,
// its own report, and its own retention decision at the end of it. The
// step a fork is taken from is usually one the source could not get past,
// so a fork that inherited the spent budget could not run the node it was
// taken to retry, which is what continuing a run a second time is for.
// Rewind is the other way round and says why on itself.
//
// Settled, Fired and Abandoned are carried, because they say where the
// run stands rather than what it spent getting there: which predecessors
// of a wait-mode join have arrived, which any-mode joins have already
// fired, and which joins can no longer fire at all. Dropping those would
// run a join twice or hold the fork waiting on a branch that has already
// gone elsewhere, which is a different run from the one being forked.
func (e *Executor) Fork(ctx context.Context, threadID string, at int, into string) (*Checkpoint, error) {
	if e.Graph == nil || e.Checkpointer == nil {
		return nil, errors.New("fork needs a graph and a checkpointer")
	}
	if threadID == "" || into == "" {
		return nil, errors.New("fork needs a thread id to read and one to write")
	}
	if into == threadID {
		return nil, fmt.Errorf("cannot fork thread %q into itself: that appends to the run the fork was meant to leave alone, which is what Rewind does", threadID)
	}

	// Start's check, for Start's reason, against the thread being written
	// rather than the one being read. It reads the store and then writes
	// without a transaction across the two, so it catches the mistake a
	// person makes and not one two writers make at the same microsecond.
	// The outcome of losing that race is worse here than in Start. Forks
	// racing into one destination can each pass the check and each write,
	// and the thread then holds checkpoints copied from several branch
	// points, which List, BuildReport and Retain read as one run's history.
	// Start's race yields two first steps of one run. This one yields a
	// history no run took.
	switch _, err := e.Checkpointer.Latest(ctx, into); {
	case err == nil:
		return nil, fmt.Errorf("%w: %q", ErrThreadExists, into)
	case !errors.Is(err, ErrNoCheckpoint):
		return nil, err
	}

	from, err := e.branchPoint(ctx, threadID, at, "fork")
	if err != nil {
		return nil, err
	}

	out := from.Clone()
	out.ThreadID = into
	// A budget of its own, for the reason above. Empty rather than nil,
	// which is what seed hands a run starting from the entry node.
	out.Attempts = map[string]int{}
	// No entry in progress either. Entries are the source thread's seqs,
	// and the fork numbers its checkpoints afresh, so a carried entry
	// would be later than the steps in it and every span the node
	// recorded would be refused. The fork's attempts are a new span
	// session anyway, so a node continuing on it starts a new entry at
	// its first step.
	out.Entries = nil
	// No failure to remember either. The records name attempts the source
	// thread's budget counted and its span session holds, and the fork has
	// neither, so a retry on it would be pointed at calls it cannot look up.
	out.Failures = nil
	// Cleared so the store stamps when the fork was taken. A store only
	// fills this in when it is unset, so carrying the source's time would
	// date the new thread's first step to whenever the step it copied ran.
	// A park is the exception and keeps its stamp, for the reason above:
	// ExpireApprovals and Pending count an ask's age from this field, and
	// the fork is the same ask.
	if from.Status != StatusAwaitingApproval {
		out.CreatedAt = time.Time{}
	}
	return e.save(ctx, out)
}

// Rewind takes a thread back to an earlier step, by writing the state at
// seq back as the thread's newest checkpoint and returning it. The next
// call to Run carries on from there.
//
// The steps after seq are kept rather than pruned. Retention keeps every
// checkpoint of a run that failed, was cancelled or ran out of budget
// exactly because that is when someone wants to rewind and look, and a
// rewind that deleted the tail would destroy the record on its way to
// reading it. Prune is retention's, which is the thing that decides what a
// finished run is worth keeping, and both stores are built to survive it:
// each assigns the next sequence from the highest already in use rather
// than from a count, and Prune keeps the numbers of what it spares so a
// reference held elsewhere still points at the same step. So a rewind
// appends, and the thread reads as what it did, followed by where it went
// back to. BuildReport counts the abandoned steps, which is honest, since
// the run did take them.
//
// Rewinding to a terminal checkpoint writes a terminal one, for the reason
// Fork gives. Rewinding to a step that is not the thread's newest is the
// ordinary case, and rewinding to the newest is allowed and writes a copy
// of it.
//
// A parked step is refused, newest or not. The new head is dated when it
// is written, so a rewind onto the thread's own open ask would restart
// that ask's expiry and, since checkStale keys an answer by Seq, refuse
// the answer the person already holds a link for, and nothing would stop
// either being done again the next day. A rewind onto a park the thread
// has moved past, or onto the abandoned checkpoint the sweep wrote after
// one, would put a question the approval machinery has ruled on back in
// the inbox under a fresh clock, which branchPoint refuses for a fork too.
// Rewinding past the ask to a step before it stays allowed: the run asks
// again when it gets there, as a new question with a new clock and a new
// link. The remedy for the open ask is the one checkDefinition gives: have
// it answered or abandoned first, then rewind.
//
// The retry budget comes with it, where a fork's starts over. A rewind
// stays in the thread: the steps it leaves behind are kept, BuildReport
// counts them, and the run's account of itself therefore includes the
// failures it has already paid for. Attempts is that same account, and
// the ceiling it enforces is documented as surviving an error route
// leading back to a node, which a rewind is the manual form of. A rewind
// that reset it would let one run spend an unbounded number of attempts
// while its report still said the ceiling held.
//
// The cost is that a rewind past a node whose budget is spent does not
// give that node another go: the run fails on it again, having called
// nothing. Someone who wants a clean budget wants a fork, which gives the
// branch a thread and a report of its own to go with it.
func (e *Executor) Rewind(ctx context.Context, threadID string, at int) (*Checkpoint, error) {
	if e.Graph == nil || e.Checkpointer == nil {
		return nil, errors.New("rewind needs a graph and a checkpointer")
	}
	if threadID == "" {
		return nil, errors.New("rewind needs a thread id")
	}

	from, err := e.branchPoint(ctx, threadID, at, "rewind")
	if err != nil {
		return nil, err
	}
	// branchPoint has already refused a park the thread moved past, so the
	// one that reaches here is the open ask, and the reason is above.
	if from.Status == StatusAwaitingApproval {
		return nil, fmt.Errorf("cannot rewind thread %q onto checkpoint %d, the question it is parked on now: the new head would be dated today, deferring the ask's expiry and refusing the answer the person holds a link for, with nothing to stop it being done again. Have the question answered or abandoned first, or rewind to a step before it and let the run ask again",
			threadID, at)
	}

	out := from.Clone()
	// Cleared for the reason Fork clears it, and for park's: the new head
	// is written now, not when the step it copies ran, and a store only
	// stamps the field when it is unset.
	out.CreatedAt = time.Time{}
	// A rewind appends, and so does the entry a continuing node is in. The
	// copied checkpoint's entries name the history the rewind abandons,
	// and the rewound run carries the budget from before it too, so
	// keeping them would give a failed attempt of the new history the same
	// node, entry and attempt as one of the old. The rewound run starts a
	// new entry at its first step instead.
	out.Entries = nil
	// Failures stays as the target recorded it, unlike Entries. It names
	// a finished attempt at or before the target, in history the rewound
	// run shares and in the same span session, and it goes with the
	// budget the rewind restores: the count says which attempt runs next,
	// and the record says whether the one before it failed. Clearing it
	// would send a retry of that failure in blind, and keeping the
	// abandoned head's would describe an attempt the rewound run never
	// followed.
	return e.save(ctx, out)
}

// branchPoint reads the checkpoint a fork or a rewind carries on from, and
// refuses one a different definition wrote, or one holding a question the
// approval machinery has already ruled on.
//
// Both land on a stored checkpoint and then run it, which is the hazard
// checkDefinition guards on the approval path. The nodes come from the
// graph in hand, so a checkpoint another definition wrote would resume
// against nodes its run was never given, and a node of the same name here
// is a different node. The reading of the field is ofAnotherGraph's, the
// one ExpireApprovals and Pending already use and the one checkDefinition
// applies, so an empty fingerprint is unknown rather than another's and
// passes here as it does everywhere else. Only the wording differs, since
// there is no answer and no person to name.
//
// The remedy is the remedy checkDefinition names. Run the branch under the
// definition that wrote the checkpoint, or start a new run under this one.
//
// A question that has been ruled on is refused for the same shape of
// reason. An abandoned checkpoint holds an ask the sweep gave up on, and a
// parked checkpoint the thread has moved past holds one that was answered,
// abandoned or withdrawn by whatever came after it. checkStale is the one
// thing that keeps a question from being answered twice, and it is scoped
// to a thread and a Seq, so a branch from either would land the same
// question, payload and all, where checkStale has never heard of it and
// nothing records the ruling: a second authorization of a call already
// made, an authorization of one that was denied, or a fresh clock on an
// ask nobody answered in time. The checkpoint Approve writes is refused
// too. It is running rather than parked, but it carries the answer for
// the next step to deliver, and a branch from it delivers that answer
// again to a call nobody was asked about a second time. The one park a
// branch may start from is the thread's latest, where the question is
// still open, and Fork and Rewind each say what they do with it. The
// remedy for the rest is to pick a step before the ask, from which the
// run asks again on its own.
func (e *Executor) branchPoint(ctx context.Context, threadID string, at int, act string) (*Checkpoint, error) {
	c, err := e.Checkpointer.Get(ctx, threadID, at)
	if err != nil {
		return nil, err
	}
	// An unstamped checkpoint is refused rather than allowed, which is
	// where this parts company with checkDefinition over the same field.
	//
	// checkDefinition guards a resume: that thread was already going to run
	// under the graph in hand, a person is waiting on it, and letting an
	// unknown fingerprint pass is a concession to runs in flight across the
	// upgrade that stamped them. None of that holds here. The caller of a
	// fork or a rewind chooses the checkpoint and the graph both, nobody is
	// waiting, and the remedy costs nothing: run the thread once under the
	// definition that wrote it, which stamps it, then branch from it.
	//
	// The asymmetry that decides it is what happens on the way out. save
	// stamps the branch with this graph's name and fingerprint, so allowing
	// an unknown one would not merely run it here, it would convert "nobody
	// knows what wrote this" into a positive claim that this graph did, and
	// a rewind writing in place would lock the graph that really wrote it
	// out of its own thread. That is a door that only opens one way, and no
	// resume ever opens it.
	if c.Fingerprint == "" {
		return nil, fmt.Errorf("cannot %s thread %q at checkpoint %d: it was written before a checkpoint recorded which graph wrote it, so nothing here can say whether %q is that definition, and branching would record that it is. Run the thread under the definition that wrote it first, which stamps it, then %s it",
			act, threadID, at, e.Graph.Name, act)
	}
	if ofAnotherGraph(c, e.Graph.Fingerprint()) {
		return nil, fmt.Errorf("cannot %s thread %q at checkpoint %d, which graph %q wrote under a definition other than the one in hand: continuing it here would run it against nodes the run was never given, so run it under the definition that wrote it or start a new run under this one",
			act, threadID, at, c.GraphName)
	}
	// The one checkpoint that carries an answer is the one Approve wrote:
	// step never copies an answer onto its output, and park clears the
	// one it consumed. Its status is running, so the switch below would
	// let it through.
	if c.Answer != nil {
		return nil, fmt.Errorf("cannot %s thread %q at checkpoint %d: it carries the answer to the question the thread was parked on, which the next step delivers to the node that asked, so branching from it would run that call again on an authorization nobody gave twice. Pick a step before the ask and let the run ask again",
			act, threadID, at)
	}
	switch c.Status {
	case StatusApprovalAbandoned:
		return nil, fmt.Errorf("cannot %s thread %q at checkpoint %d: the question it is parked on was abandoned, and branching from it would put that question back in the inbox under a fresh clock. Pick a step before the ask and let the run ask again",
			act, threadID, at)
	case StatusAwaitingApproval:
		head, err := e.Checkpointer.Latest(ctx, threadID)
		if err != nil {
			return nil, err
		}
		if head.Seq != c.Seq {
			return nil, fmt.Errorf("cannot %s thread %q at checkpoint %d: it is parked on a question the thread has since moved past, to checkpoint %d, so that question is no longer open, and branching from it would ask it again with no record of how it was decided. Pick a step before the ask and let the run ask again",
				act, threadID, at, head.Seq)
		}
	}
	return c, nil
}
