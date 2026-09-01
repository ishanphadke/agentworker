package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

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
// that resumes the node hands it to that one node's Resumer, keyed so a
// fork of several nodes parked at different times cannot cross-deliver an
// answer to the wrong one.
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

	// Payload is the Result.ParkPayload the Runner handed back when it
	// parked, returned verbatim. It is how a Runner gets its own
	// bookkeeping for this call across the park without keeping any in
	// memory, which is what makes an answer survive a process restart
	// rather than only a pause. The engine never looks inside it, and
	// ParkFor and AnswerPayload are the two ends of the codec a Runner
	// would otherwise write itself.
	//
	// It is omitted when empty rather than encoded as null, because a
	// store that read null back would hand the Runner a payload holding
	// the four bytes "null" where there was none, and a Runner is entitled
	// to treat a missing payload as the bug it is.
	Payload json.RawMessage `json:",omitempty"`

	// Waited is how long the run sat parked between the ask being raised
	// and the person answering. It is measured from the durable timestamps
	// of the two checkpoints involved, so it is correct even when the
	// process that raised the ask is not the one that resumes it. It is
	// not how long the resume itself took to be scheduled, which is the
	// gap between Approve and the next call to Run.
	Waited time.Duration
}

// Resumer is a Runner that can be handed a person's answer to a park it
// previously returned. A Runner that returns Result.Park must implement it.
//
// Resume is a method rather than an answer smuggled into Run's context so
// the two paths are type-distinct. A Runner that gains a park has to write
// the code that finishes it, instead of a resume arriving at a Run that
// never looks for one and silently retries the work from the top.
//
// Resume is handed the node and the start-of-step state, not the ones from
// the call that parked, and must rebuild from those and the payload alone.
// See Runner for why.
//
// The check that a parking Runner implements Resumer happens where the park
// appears rather than at Registry.Register, because parking is a property
// of a call and not of a type: a runner that never parks needs no Resume,
// so Register cannot demand one the way it demands a non-nil backend. Park
// time is still before any person is asked, so the cost of catching it
// there is one wasted call rather than one wasted human.
type Resumer interface {
	Resume(ctx context.Context, n *Node, s *State, a Answer) (Result, error)
}

// Asker is a Runner that can park for a person's decision, and says which
// choices that person is being offered. Declared rather than discovered at
// park time, so Approve can validate an answer and an inbox can render the
// choices without waiting for a park to have recorded them.
//
// It is optional and checked by type assertion, the way Resumer and
// Contract are. Registry implements it by delegating to the backend
// registered for the node's kind, which is why AskRoutes takes a *Node
// rather than being a property of the type. A nil result says the Runner
// declares nothing, and Approve then leaves the route to Resume.
//
// The vocabulary is per Runner rather than per park, so it cannot vary
// with the question. That is right for internal/tools, which always
// offers approve or deny. A Runner that needs "one of these three" would
// have to carry the choices with the question instead, and nothing here
// precludes adding that.
type Asker interface {
	AskRoutes(n *Node) []string
}

// ParkFor returns the Result a Runner hands back to stop the run and wait
// for a person, carrying question as the ParkPayload the engine keeps for
// it (see Result.ParkPayload) and surface as what the call would do, for
// the person to read (see Result.ParkSurface).
//
// T is whatever the Runner needs back to finish the call and cannot rebuild
// from the node and the state. The engine never looks inside it, and
// AnswerPayload is how the Runner reads it again on the way back.
//
// surface is the other half of the same split: the one thing the Runner
// says about the call that is for the person rather than for itself. It
// is carried as a string the engine never interprets, so every channel
// that renders the wait can show it without decoding a payload only the
// Runner understands. A Runner with nothing to show passes "".
//
// A question that will not encode fails here rather than parking, since a
// park saving nothing the Runner can read back would stop the run for a
// person whose answer could not then be acted on.
func ParkFor[T any](question T, surface string) (Result, error) {
	payload, err := json.Marshal(question)
	if err != nil {
		return Result{}, fmt.Errorf("engine: encoding the park payload: %w", err)
	}
	return Result{Park: true, ParkPayload: payload, ParkSurface: surface}, nil
}

// AnswerPayload decodes what a Runner parked with out of the answer that
// resumes it, as the same T it handed to ParkFor.
//
// A missing payload is an error rather than a zero T. It means the park was
// dropped somewhere between the two checkpoints, which is a bug in the
// plumbing rather than anything a person did, and a Runner carrying on from
// a zero value would be finishing a call it can no longer describe.
func AnswerPayload[T any](a Answer) (T, error) {
	var out T
	if len(a.Payload) == 0 {
		return out, fmt.Errorf("engine: node %q resumed with no park payload, so what it parked with is unrecoverable", a.Node)
	}
	if err := json.Unmarshal(a.Payload, &out); err != nil {
		return out, fmt.Errorf("engine: node %q: decoding the park payload: %w", a.Node, err)
	}
	return out, nil
}
