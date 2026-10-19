package engine

import (
	"fmt"
	"time"
)

// NodeKind identifies what a node does and, with it, how the runtime must
// treat the node. The zero value is KindInvalid so a definition that omits
// the field is rejected rather than defaulted into something that runs.
type NodeKind int

const (
	KindInvalid NodeKind = iota
	KindFunction
	KindTool
	KindModel
	KindAgent
	KindHuman

	// KindSubgraph exists only in the file format. Inlining replaces a
	// subgraph node with the nodes it names before execution begins, so
	// the executor never sees one.
	KindSubgraph
)

func (k NodeKind) String() string {
	switch k {
	case KindInvalid:
		return "invalid"
	case KindFunction:
		return "function"
	case KindTool:
		return "tool"
	case KindModel:
		return "model"
	case KindAgent:
		return "agent"
	case KindHuman:
		return "human"
	case KindSubgraph:
		return "subgraph"
	default:
		return fmt.Sprintf("NodeKind(%d)", int(k))
	}
}

// Runtime reports whether the executor can run this kind directly. Only
// KindSubgraph is false: it is a file-format construct that inlining
// removes.
func (k NodeKind) Runtime() bool {
	switch k {
	case KindFunction, KindTool, KindModel, KindAgent, KindHuman:
		return true
	}
	return false
}

// Reducer is the rule for combining a write to a channel with the value
// already there. The zero value is ReducerReplace, which is the documented
// default for a channel that declares no reducer.
type Reducer int

const (
	ReducerReplace Reducer = iota
	ReducerAppend
	ReducerAdd
)

func (r Reducer) String() string {
	switch r {
	case ReducerReplace:
		return "replace"
	case ReducerAppend:
		return "append"
	case ReducerAdd:
		return "add"
	default:
		return fmt.Sprintf("Reducer(%d)", int(r))
	}
}

// ChannelType is the declared shape of a channel's value. The set is closed
// and matches the JSON Schema types the definition format accepts.
type ChannelType int

const (
	TypeInvalid ChannelType = iota
	TypeString
	TypeInteger
	TypeNumber
	TypeBoolean
	TypeArray
	TypeObject
)

func (t ChannelType) String() string {
	switch t {
	case TypeInvalid:
		return "invalid"
	case TypeString:
		return "string"
	case TypeInteger:
		return "integer"
	case TypeNumber:
		return "number"
	case TypeBoolean:
		return "boolean"
	case TypeArray:
		return "array"
	case TypeObject:
		return "object"
	default:
		return fmt.Sprintf("ChannelType(%d)", int(t))
	}
}

// Channel is one named slot in a graph's shared state. Nodes communicate
// only by reading and writing channels.
type Channel struct {
	Name    string
	Type    ChannelType
	Reducer Reducer
}

// RetryPolicy bounds how often one node may run in a single run. Both
// counters are scoped to the run, not to a node entry, so an error route
// that leads back to the same node cannot reset the ceiling.
//
// PerEntry attempts happen inside one entry and are invisible to the graph.
// The node fails only once they are spent, at which point its error route
// decides what happens next. MaxEntries caps how many times that may
// happen, so a node runs at most PerEntry*MaxEntries times per run.
//
// A node that declares no retry gets one attempt in one entry, whatever
// its kind, so it does not retry at all: its first failure takes its error
// route, or fails the run when it has none, and an error route that leads
// back to it finds it out of attempts and takes the error route again
// without running it.
//
// For an agent node that default is the rule, not a convenience. Its tools
// may have side effects the framework cannot see into, so running it again
// is a non-idempotent operation, and only an author who declares retry,
// asserting the node is safe to repeat, gets a second attempt. A retry
// does not start blind: engine.PreviousAttempt names the failed attempt it
// follows, and internal/agents opens the retry with that attempt's error
// and the calls that succeeded on it, as facts to verify.
type RetryPolicy struct {
	PerEntry   int
	MaxEntries int
}

// Attempts reports the ceiling on how many times the node may run in one
// run of the graph.
func (p RetryPolicy) Attempts() int { return p.PerEntry * p.MaxEntries }

// Budget bounds what an agent node may spend. Tokens is required on agent
// nodes and is the only dimension, because it is the one that behaves the
// same on fast and slow machines. Time spent inside a hanging tool is
// bounded by per-tool timeouts in the tool layer instead.
type Budget struct {
	Tokens int
}

// FunctionNode calls one built-in from the function library. Pure, free to
// retry, and never permission checked.
type FunctionNode struct {
	Fn   string
	Args map[string]string
}

// ToolNode calls one registered tool with arguments the graph supplies.
// Every call passes the permission engine, including calls from scripts the
// user authored themselves.
type ToolNode struct {
	Tool string
	Args map[string]string
}

// ModelNode makes exactly one model call with structured output. It holds
// no tools, so it needs no permission check, and its cost is known before
// it runs.
//
// OutputSchema is required when the node declares routes, because a route
// label has to come from a declared enum for load-time validation to check
// it against the edges.
//
// Inputs and Outputs use the mapping SubgraphNode and ToolNode.Args
// already use: the key is the node's own name for the value and the value
// is the graph's channel. Inputs names the channels the call may read,
// Outputs says where each schema property's value belongs.
//
// Outputs is the only source of writes. A property it does not name is not
// written, including the one carrying the route label, which selects an
// edge whether or not it is also stored. A node with an OutputSchema must
// declare Outputs, so a schema whose values go nowhere is a load error
// rather than a run that succeeds having written nothing.
type ModelNode struct {
	Model        string
	Prompt       string
	Inputs       map[string]string
	OutputSchema map[string]any
	Outputs      map[string]string
}

// AgentNode runs the full loop until the model decides it is done or the
// budget stops it. Exhausting the budget is a failure, not a completion.
//
// Prompt is the task, and it is the whole of what the loop starts from: an
// agent node declares no inputs, so unlike ModelNode there is no channel
// whose contents precede it.
//
// MaxConsecutiveErrors bounds how many of the model's turns in a row may
// fail, with every failure shown to the model to correct, before the node
// fails instead. It is written max_consecutive_errors in YAML, must be a
// positive integer when set, and zero means DefaultMaxConsecutiveErrors.
// A turn counts once, however many of its calls failed, when its calls
// failed and none succeeded. A failure here is a denied call, a call whose
// arguments a tool refused, or a tool result an MCP server flagged as an
// error. An empty turn that gets the one re-prompt counts once too. A turn
// with any successful call resets the count. Consecutive rather than
// total, so a model that fails, corrects itself and later fails at
// something unrelated is not penalised for the first.
//
// Outputs is the only source of writes, as it is on a ModelNode. A tool
// result reaches the model through the conversation and the operator
// through the transcript, and neither needs it in state, so a result
// Outputs does not name is not written: a file body a tool read is not
// checkpointed as durable state, and the graph declares no channel per
// tool. Outputs uses the mapping SubgraphNode.Outputs uses. The key is the
// channel a tool writes, which is the tool's own name for its result: a
// mounted MCP tool writes one channel named after itself, and a native
// tool lists its channels in tools.Tool.Channels. The value is the
// graph's channel.
//
// A tool may be called several times in one entry, and every result is
// folded into the graph's channel in the order the calls ran, as if each
// had been written on its own (see Several). An append channel collects
// all of them. A replace channel holds the last. Two keys mapped onto one
// replace channel are refused at load, since which tool's result it held
// would depend on the order the model happened to call them in.
//
// An agent node retries only when it declares retry (see RetryPolicy).
// With the correctable failures above already shown to the model inside
// the loop, a node-level retry is the rare path.
type AgentNode struct {
	Model                string
	Prompt               string
	Tools                []string
	Budget               Budget
	MaxConsecutiveErrors int
	Outputs              map[string]string
}

// DefaultMaxConsecutiveErrors is the AgentNode.MaxConsecutiveErrors an
// agent node that sets none gets. Three is enough for a model to read an
// error, try a fix, and try another, and few enough that one which never
// reads the error stops well before its token budget would stop it.
const DefaultMaxConsecutiveErrors = 3

// ErrorCap is the node's MaxConsecutiveErrors, or the default when it sets
// none.
func (a *AgentNode) ErrorCap() int {
	if a.MaxConsecutiveErrors > 0 {
		return a.MaxConsecutiveErrors
	}
	return DefaultMaxConsecutiveErrors
}

// HumanNode is a pause the author placed deliberately, as opposed to a
// permission ask, which arises at runtime. Both use one inbox.
type HumanNode struct {
	Prompt string
	Expiry Expiry
}

// SubgraphNode names a graph to inline at load. Inputs and Outputs map the
// parent's channels onto the ones the subgraph declares, so a reusable flow
// neither collides with parent channel names nor reads state it should not
// see.
//
// A channel the subgraph declares and the parent does not map is the
// subgraph's own. Inlining declares it under the namespace of the node
// being replaced, so it holds a value no parent channel of the same name
// can capture and no second use of the same subgraph shares.
//
// One name is not covered, and it is the only one: a channel a node
// references that the subgraph does not declare. That is left as written
// and means the parent's channel of that name, which is what lets a tool
// or builtin whose handler writes a hardcoded channel name work inside a
// subgraph at all. See the rewrite list on inline.go's paste.
type SubgraphNode struct {
	Source  string
	Inputs  map[string]string
	Outputs map[string]string
}

// Expiry says how long a human node's request waits before the run is
// treated as failed. The zero value defers to the global default, which
// covers permission asks and any node that does not override it.
type Expiry struct {
	Never bool
	After time.Duration
}

// Default reports whether the expiry defers to the global setting.
func (e Expiry) Default() bool { return !e.Never && e.After == 0 }

// Node is one step in a graph. Exactly one of the kind-specific fields is
// set, and it matches Kind. Validation enforces that pairing, which keeps
// the type honest without hiding the shape behind an interface that YAML
// cannot express.
type Node struct {
	ID     string
	Kind   NodeKind
	Routes []string
	Retry  RetryPolicy
	Join   *Join

	Function *FunctionNode
	Tool     *ToolNode
	Model    *ModelNode
	Agent    *AgentNode
	Human    *HumanNode
	Subgraph *SubgraphNode
}

// Join declares how a node that more than one fork branch can reach
// resolves their arrival. A super-step has no way to say "not yet" on its
// own, so a branch that takes one step longer than its siblings would
// otherwise reach a shared node early and run it before its neighbours
// have written anything.
//
// Wait names every direct predecessor the node holds for. It runs once
// each of them has settled, whether that means arriving here or resolving
// to a route that goes elsewhere. A predecessor that never runs at all is
// what a run stalls on, and Run reports that rather than succeeding
// silently.
//
// Any runs the node on the first predecessor to arrive, and absorbs every
// later arrival in the same run rather than running the node again.
type Join struct {
	Any  bool
	Wait []string
}

// Edge maps the route labels one node emits onto the nodes they lead to.
// Routes is keyed by label.
//
// A label may name several targets, and all of them activate together in
// the next super-step. That is how fan-out is expressed: a single target is
// a branch, and several targets are a fork. Without the slice a route label
// could only ever switch between paths, which would leave parallelism
// inexpressible.
//
// The reserved label "error" is where a node goes once its retries are
// spent.
type Edge struct {
	From   string
	Routes map[string][]string
}

// Targets returns the nodes a label leads to.
func (e Edge) Targets(label string) ([]string, bool) {
	t, ok := e.Routes[label]
	return t, ok
}

// FansOut reports whether any label activates more than one node, which
// means the graph has a parallel super-step.
func (e Edge) FansOut() bool {
	for _, targets := range e.Routes {
		if len(targets) > 1 {
			return true
		}
	}
	return false
}

// ErrorRoute is the reserved label a node takes when its retries are spent.
const ErrorRoute = "error"

// RetentionPolicy says what happens to a run's checkpoints once it reaches
// a terminal state.
type RetentionPolicy int

const (
	// RetainReportOnly prunes intermediate checkpoints and keeps the last,
	// so a finished thread can still be continued or forked.
	RetainReportOnly RetentionPolicy = iota
	RetainKeepAll
)

func (p RetentionPolicy) String() string {
	switch p {
	case RetainReportOnly:
		return "report_only"
	case RetainKeepAll:
		return "keep_all"
	default:
		return fmt.Sprintf("RetentionPolicy(%d)", int(p))
	}
}

// Retention configures checkpoint pruning for one agent. The two outcomes
// take different defaults, so a definition that omits the block gets
// RetainReportOnly on success and RetainKeepAll on failure. Loading applies
// those defaults explicitly, since one zero value cannot serve both.
type Retention struct {
	OnSuccess RetentionPolicy
	OnFailure RetentionPolicy
}

// DefaultRetention is what a definition gets when it declares no retention
// block. Failures keep everything, because a failure is when someone wants
// to rewind and look.
func DefaultRetention() Retention {
	return Retention{OnSuccess: RetainReportOnly, OnFailure: RetainKeepAll}
}

// Graph is a whole agent definition. Nodes and Edges are slices rather than
// maps so document order survives a round-trip back to the user's file.
// Index builds the lookup the executor wants.
type Graph struct {
	Version     string
	Name        string
	Description string
	Entry       string
	Channels    []Channel
	Nodes       []Node
	Edges       []Edge
	Retention   Retention
}

// Node returns the node with the given id.
func (g *Graph) Node(id string) (*Node, bool) {
	for i := range g.Nodes {
		if g.Nodes[i].ID == id {
			return &g.Nodes[i], true
		}
	}
	return nil, false
}

// Channel returns the channel with the given name.
func (g *Graph) Channel(name string) (*Channel, bool) {
	for i := range g.Channels {
		if g.Channels[i].Name == name {
			return &g.Channels[i], true
		}
	}
	return nil, false
}

// Edge returns the edge leaving the given node.
func (g *Graph) Edge(from string) (*Edge, bool) {
	for i := range g.Edges {
		if g.Edges[i].From == from {
			return &g.Edges[i], true
		}
	}
	return nil, false
}
