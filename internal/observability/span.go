// Package observability records what the permission engine decided about
// every tool call, whatever it decided. See README.md for why "whatever
// it decided" is a hard requirement and not a nice-to-have.
package observability

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/textlimit"
)

// Span is one record of a permission verdict. Dispatch in internal/tools
// emits exactly one of these per tool call, whatever the verdict. The
// permission advisor is entirely retrospective, so a call that never
// produces a Span is invisible to it forever, and no later migration
// recovers what write time discarded.
//
// Dispatch is not the only producer. The model runner
// (internal/models/runner.go) emits one when it reads the
// application-wide system prompt and places it in the system role. That
// read is not a tool call: nothing dispatches it, no permissions.Decision
// sits behind it, and no agent can call it. Its span carries the
// synthetic tool name "system_prompt", an empty Surface, VerdictAllow,
// a nil Rule, since nothing was evaluated against a pattern, and in Ref
// the store commit the prompt was read at, which is what makes the
// prompt that node was sent recoverable afterwards.
//
// That pairing is what identifies it. VerdictAllow with a nil Rule is
// unreachable from the tool chokepoint, because permissions.Evaluate
// leaves Rule nil only on its default-ask fallthrough and so an allowed
// call always names the rule that allowed it. A nil Rule alone is not
// new: Resume already stores ask spans with one whenever that default
// applied, so the runner adds a second producer of an already
// representable state rather than a new state.
type Span struct {
	// SessionID identifies the agent run the call belongs to.
	SessionID string

	// Seq orders this span within its session, starting at 0. A Recorder
	// assigns it during Record the same way SQLiteCheckpointer assigns
	// checkpoint sequence numbers, so two concurrent writers on one
	// session cannot collide and the caller never invents one. Any value
	// set here before calling Record is overwritten.
	Seq int

	// Time is when the verdict this span reports became final. For Deny
	// and Allow that is when Evaluate returned. For Ask it is when the
	// human answered, not when the question was raised: Ask.Latency
	// already captures the wait itself. A Recorder assigns Time from its
	// own clock when this is left zero.
	Time time.Time

	// Tool and Surface identify the call. Surface is the exact string
	// permissions.Evaluate matched patterns against, kept here because a
	// rule's Pattern alone does not show what it matched against. Both
	// are empty for an ask that was never about a tool call in the first
	// place: an authored human review node, whether a person answered it
	// (Ask is set) or nobody did (Abandoned is set). README.md records
	// why those live in this table at all.
	Tool    string
	Surface string

	// Verdict and Rule mirror permissions.Decision's outcome. Rule is the
	// structured value Decision.Rule carried, not Decision's prose
	// Reason: a rule's identity has to survive being stored and compared
	// later, and Reason is a sentence built for a human to read once.
	// Rule is nil exactly when Decision.Rule was nil, which happens when
	// no configured rule matched and the engine's default Ask applied.
	Verdict permissions.Verdict
	Rule    *permissions.Rule

	// Outcome is what followed an allowed call: it ran to completion,
	// its Handler returned an error, or it was abandoned on its timeout.
	// Verdict cannot carry that, since Verdict mirrors
	// permissions.Decision and the decision was Allow in all three
	// cases. Recording a Deny for a call that timed out would name the
	// allowing rule in Rule as the one that refused it, which is exactly
	// the fabricated evidence README.md says the retrospective advisor
	// cannot recover from. Outcome is what lets the advisor tell a rule
	// that allows calls that hang from one that allows calls that work.
	//
	// It is set on a dispatched allow, which is an Allow that names its
	// Rule: permissions.Evaluate names the rule on every allow, so an
	// Allow with a nil Rule is the runner's own system prompt read (see
	// the type comment), which nothing dispatched. Validate requires it
	// there, so a span can no longer say allow and mean nothing about what
	// followed.
	//
	// It may also be set on an Ask a person approved about a tool call,
	// since the call then ran and could fail like any other. Validate
	// permits it there without requiring it, because asks recorded before
	// it was permitted have none, and an answered human review node has
	// no call to have run. It rejects it everywhere else, a denied ask
	// included.
	Outcome Outcome

	// Ask carries the human's resolution of an answered VerdictAsk call:
	// whether they approved it and how long they took to answer. It is
	// nil for every other verdict, and it is also nil when Abandoned is
	// true, since an ask nobody ever answered has no resolution to carry.
	// For an answered VerdictAsk it is required, since an ask with no
	// recorded answer is exactly the gap the permission advisor cannot
	// see past.
	Ask *AskOutcome

	// Abandoned marks a VerdictAsk span whose question was raised and
	// then never answered: the run waited past its expiry and the engine
	// gave up rather than a human deciding. ExpireApprovals
	// (internal/engine/retention.go) is where this comes from, and it
	// covers two distinct situations that both land on
	// StatusApprovalAbandoned: a permission ask on a tool call that
	// nobody approved or denied in time, and an authored human review
	// node whose request expired the same way. Neither has a
	// permissions.Decision behind it and neither has a human answer, so
	// before this field existed there was no valid Span for either case:
	// Validate required Ask on every VerdictAsk, and an abandoned ask has
	// no Ask to give it. That gap made an abandoned approval invisible to
	// the permission advisor, the exact failure mode this package exists
	// to close, just relocated to a case nobody had checked. Abandoned is
	// meaningless outside VerdictAsk, and Validate rejects it there.
	Abandoned bool

	// Waited is how long an abandoned ask sat before the engine gave up
	// on it, the counterpart to Ask.Latency for a call that got an
	// answer instead of a timeout. It is set exactly when Abandoned is
	// true.
	Waited time.Duration

	// Ref is the version of its source a runner-performed read was
	// served from: for the system prompt, the memory store's Dolt commit,
	// so the prompt as delivered is what SELECT ... AS OF Ref returns.
	// Without it two runs carrying different installation-wide
	// instructions leave identical spans, and the read is recorded but
	// what was read is not, which is the one thing about that read worth
	// auditing. Only a runner read carries one, the allow-with-nil-Rule
	// pairing above, and Validate rejects it anywhere else: a dispatched
	// call reads no versioned source, and a Ref there would be a claim
	// nothing checked. It is not Surface, which is the string Evaluate
	// matched against, and is meaningless where nothing was evaluated.
	Ref string

	// Node, Attempt, Entry and Step say where in the run the call was
	// made: the graph node whose attempt made it, which attempt at that
	// node, which entry into the node it belonged to, and which super-step
	// it ran in. Each is what engine.NodeID, engine.Attempt, engine.Entry
	// and engine.Step report, stamped from the context the executor hands
	// each attempt, placed on the span by At with engine.Where's values, so
	// a call an agent loop made is attributed without the loop passing
	// anything.
	//
	// Attempt alone repeats (see engine.Attempt). Within a session, Node,
	// Entry and Attempt name one failed attempt, which is the lookup a
	// retry's memory of its previous attempt needs, and Node, Step and
	// Attempt name one run of any attempt. Both hold for every step whose
	// checkpoint was saved. A step rerun because its process stopped
	// before saving it, a crash for instance, repeats the lost run's
	// values, whose spans are still here, so a consumer has to tolerate
	// duplicates, for instance by preferring the highest Seq.
	//
	// The four are set together or not at all. They are unset on a span
	// recorded outside a node attempt, such as a call dispatched with no
	// run in front of it, and Validate rejects any of them set without
	// Node, an Attempt below 1 beside a Node, and an Entry that is
	// negative or later than its Step.
	Node    string
	Attempt int
	Entry   int
	Step    int

	// Duration is how long a call ran, from the moment its Handler was
	// started to the moment it returned or was abandoned. It is meaningful
	// only beside an Outcome, which is the only span that ran anything,
	// and Validate rejects it elsewhere and rejects it negative.
	Duration time.Duration

	// Error is the error a call failed with, on an Outcome of
	// OutcomeFailed or OutcomeTimedOut, and Validate rejects it on any
	// other span. It is what makes "why did this call fail" answerable
	// from the trace alone.
	//
	// The text is often authored by whatever served the tool, an MCP
	// server for instance, so it is untrusted: it is stored as it came,
	// never parsed or acted on, and Record cuts it to MaxErrorBytes so one
	// verbose server cannot grow the table without bound. Anything that
	// ever hands spans to a model has to treat this field as crossing a
	// trust boundary.
	Error string
}

// MaxErrorBytes bounds Span.Error as Record stores it, marker included.
// It is textlimit.MaxBytes, the one limit internal/engine also cuts each
// attempt's message in a node failure to, so the error a span carries and
// the one a failed checkpoint carries are cut alike.
const MaxErrorBytes = textlimit.MaxBytes

// At returns s placed at an attempt: the node, the attempt at it, the
// entry into it and the super-step, as the fields of the same names
// document. It is the one stamping rule every producer of a span inside a
// node attempt uses, with engine.Where supplying the four values, so a
// producer cannot stamp a node and forget the entry. Called with a node of
// "" and zeros, which is what engine.Where reports outside an attempt, it
// leaves s unplaced, which Validate requires of a span with no node.
func (s Span) At(node string, attempt, entry, step int) Span {
	s.Node, s.Attempt, s.Entry, s.Step = node, attempt, entry, step
	return s
}

// Outcome is what followed an allowed tool call. The empty value is no
// outcome: the verdict was not Allow, or nothing was dispatched.
type Outcome string

const (
	// OutcomeRan is a call whose Handler returned without error.
	OutcomeRan Outcome = "ran"

	// OutcomeFailed is a call whose Handler returned an error, or that
	// the run cancelled before it finished. Either way the tool was
	// reached and did not complete, and neither is the tool's own
	// timeout.
	OutcomeFailed Outcome = "failed"

	// OutcomeTimedOut is a call abandoned on its Tool.Timeout. It is
	// named apart from OutcomeFailed because it is the one the advisor
	// reads differently: a rule allowing a tool that hangs is different
	// advice from a rule allowing a tool that errors.
	OutcomeTimedOut Outcome = "timed_out"
)

// AskOutcome is the human side of a VerdictAsk decision.
type AskOutcome struct {
	// Approved is what the human decided.
	Approved bool

	// Latency is how long the call sat waiting on that decision, from
	// the moment the engine asked to the moment an answer arrived.
	Latency time.Duration
}

// Validate reports whether s is well-formed enough to record. It holds no
// I/O and no clock, so a caller can check a span's shape before it has a
// database open at all, and a Recorder can reject a malformed span before
// it becomes a silent gap in the trace instead of a loud error.
func (s Span) Validate() error {
	return s.validate(false)
}

// validate is Validate with one exemption the reader needs. preOutcome
// waives the outcome an allow naming its rule is required to carry,
// because a row written before the outcome column existed holds exactly
// that shape and is recorded history rather than a malformed write.
// Nothing else is waived, since every other rule here held when every
// row the reader can meet was written.
func (s Span) validate(preOutcome bool) error {
	if s.SessionID == "" {
		return errors.New("observability: span has no session id")
	}
	switch s.Verdict {
	case permissions.VerdictDeny, permissions.VerdictAsk, permissions.VerdictAllow:
	default:
		return fmt.Errorf("observability: span has unknown verdict %v", s.Verdict)
	}
	// A rule the reader would refuse must not be written in the first
	// place. Record stores Rule.String() and the reader parses it back, so
	// a rule whose text does not parse, or parses into another rule, would
	// be written without complaint and then refuse every read over its
	// session and over the whole store. A tool name outside ParseRule's
	// charset, such as a namespaced MCP name, is the likely way in.
	if s.Rule != nil {
		parsed, err := permissions.ParseRule(s.Rule.String())
		if err != nil {
			return fmt.Errorf("observability: span rule does not parse back: %w", err)
		}
		if parsed.String() != s.Rule.String() || parsed.Tool != s.Rule.Tool || parsed.Pattern != s.Rule.Pattern {
			return fmt.Errorf("observability: span rule %q parses back as a different rule", s.Rule.String())
		}
	}
	if s.Abandoned && s.Verdict != permissions.VerdictAsk {
		return fmt.Errorf("observability: %v span is marked abandoned, but only an unanswered ask can be", s.Verdict)
	}

	switch s.Outcome {
	case "", OutcomeRan, OutcomeFailed, OutcomeTimedOut:
	default:
		return fmt.Errorf("observability: span has unknown outcome %q", s.Outcome)
	}
	// A dispatched allow names its rule, and the runner's own read is the
	// only allow that names none (see Span). The first has to say what
	// followed. An approved ask about a tool call ran too and may say,
	// and nothing else ran anything.
	dispatched := s.Verdict == permissions.VerdictAllow && s.Rule != nil
	approved := s.Verdict == permissions.VerdictAsk && s.Ask != nil && s.Ask.Approved && s.Tool != ""
	switch {
	case s.Outcome != "" && s.Verdict == permissions.VerdictAllow && s.Rule == nil:
		return errors.New("observability: allow span with no rule carries an outcome, but nothing was dispatched")
	case s.Outcome != "" && !dispatched && !approved:
		return fmt.Errorf("observability: %v span carries an outcome, but only an allowed or approved call ran", s.Verdict)
	case s.Outcome == "" && dispatched && !preOutcome:
		return errors.New("observability: allowed call records no outcome")
	}
	if s.Ref != "" && (s.Verdict != permissions.VerdictAllow || s.Rule != nil) {
		return fmt.Errorf("observability: %v span carries a ref, but only a runner-performed read is served from a versioned source", s.Verdict)
	}

	// An ask skips the usual tool-name requirement, answered or abandoned.
	// An ask is always about either a tool call or an authored human
	// review node, and a human node has no tool and never will, so there
	// is no Tool to require. Every other verdict comes from
	// permissions.Evaluate, which is only ever asked about a tool call.
	if s.Tool == "" && s.Verdict != permissions.VerdictAsk {
		return errors.New("observability: span has no tool name")
	}
	// The waiver covers the case where there was no tool call, so it covers
	// Surface with it. A surface is the string Evaluate matched patterns
	// against, and there is no such string where nothing was evaluated.
	if s.Tool == "" && s.Surface != "" {
		return errors.New("observability: span has a surface but no tool name")
	}

	switch {
	case s.Verdict == permissions.VerdictAsk && s.Abandoned && s.Ask != nil:
		return errors.New("observability: abandoned ask carries an answered outcome")
	case s.Verdict == permissions.VerdictAsk && !s.Abandoned && s.Ask == nil:
		return errors.New("observability: ask verdict has no recorded outcome")
	case s.Verdict != permissions.VerdictAsk && s.Ask != nil:
		return fmt.Errorf("observability: %v span carries an ask outcome", s.Verdict)
	}

	// Waited is to an abandoned ask what Ask is to an answered one, so it
	// is held to the same standard. An abandoned ask that reports no wait
	// tells the advisor a question expired the instant it was raised, and a
	// span that was not abandoned has no wait of its own to report: its
	// verdict came back, and for an ask the time that took is Ask.Latency.
	switch {
	case s.Abandoned && s.Waited == 0:
		return errors.New("observability: abandoned ask records no wait")
	case !s.Abandoned && s.Waited != 0:
		return fmt.Errorf("observability: %v span that was not abandoned records a wait", s.Verdict)
	}

	// Duration and Error describe a call that ran, so they belong to a
	// span with an Outcome, and Error to one whose call did not complete.
	switch {
	case s.Duration < 0:
		return fmt.Errorf("observability: span records a negative duration %v", s.Duration)
	case s.Duration != 0 && s.Outcome == "":
		return fmt.Errorf("observability: %v span records a duration, but nothing ran", s.Verdict)
	case s.Error != "" && s.Outcome != OutcomeFailed && s.Outcome != OutcomeTimedOut:
		return fmt.Errorf("observability: %v span with outcome %q carries an error, but only a failed or timed-out call has one", s.Verdict, s.Outcome)
	}
	switch {
	case s.Node == "" && (s.Attempt != 0 || s.Entry != 0 || s.Step != 0):
		return fmt.Errorf("observability: span records attempt %d, entry %d, step %d at no node", s.Attempt, s.Entry, s.Step)
	case s.Node != "" && s.Attempt < 1:
		return fmt.Errorf("observability: span records attempt %d, but attempts count from 1", s.Attempt)
	case s.Node != "" && (s.Entry < 0 || s.Step < s.Entry):
		return fmt.Errorf("observability: span records entry %d and step %d, but an entry begins at or before the steps in it", s.Entry, s.Step)
	}
	return nil
}

// Recorder persists Spans. Every dispatched tool call produces exactly
// one, and an implementation must accept every verdict: silently
// dropping a denied or asked span defeats the reason this package exists.
type Recorder interface {
	// Record writes span, assigning its Seq and, if it is zero, its Time,
	// then returns the stored copy. Record rejects a span that fails
	// Validate rather than writing a malformed row.
	Record(ctx context.Context, span Span) (Span, error)
}
