package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// graphIdentity is the projection of a Graph that Fingerprint hashes: the
// fields that change what a node does or how control flows, and nothing
// else. It is a struct of its own rather than the Graph itself so the
// subset is written down in code instead of implied by what was skipped.
// Struct churn elsewhere on Graph, such as a new retention or presentation
// field, leaves every stored fingerprint where it was, and an engine
// upgrade does not strand a parked run.
//
// TestFingerprintPlacesEveryField keeps this and the ignore list it owns in
// agreement with the structs they describe: a field of Graph, Node, Edge
// or a kind-struct has to be in one or the other, and a new field fails
// that test until someone decides which.
type graphIdentity struct {
	Entry string
	Nodes []nodeIdentity
	Edges []edgeIdentity
}

// nodeIdentity is the part of a Node that says what it does: its id, kind,
// routes, and the fields of its one set kind-struct that are not tuning
// (AgentNode.Budget) or a review window (HumanNode.Expiry). Retry and Join
// say how the node is scheduled, not what it does.
type nodeIdentity struct {
	ID string
	// Kind is encoded by name so renumbering the NodeKind constants does
	// not change every fingerprint.
	Kind   string
	Routes []string

	Function *functionIdentity `json:",omitempty"`
	Tool     *toolIdentity     `json:",omitempty"`
	Model    *modelIdentity    `json:",omitempty"`
	Agent    *agentIdentity    `json:",omitempty"`
	Human    *humanIdentity    `json:",omitempty"`
	Subgraph *subgraphIdentity `json:",omitempty"`
}

type functionIdentity struct {
	Fn   string
	Args map[string]string
}

type toolIdentity struct {
	Tool string
	Args map[string]string
}

type modelIdentity struct {
	Model        string
	Prompt       string
	Inputs       map[string]string
	OutputSchema map[string]any
	Outputs      map[string]string
}

// agentIdentity leaves Outputs out of the encoding when it is empty, so
// every agent node written before the field existed keeps the fingerprint
// it had and a run parked under an older build can still be answered.
type agentIdentity struct {
	Model   string
	Prompt  string
	Tools   []string
	Outputs map[string]string `json:",omitempty"`
}

type humanIdentity struct {
	Prompt string
}

type subgraphIdentity struct {
	Source  string
	Inputs  map[string]string
	Outputs map[string]string
}

type edgeIdentity struct {
	From   string
	Routes map[string][]string
}

// Fingerprint identifies the graph by what it does: the hex sha256 of a
// canonical JSON encoding of graphIdentity, the subset of the graph that
// changes what a node does or how control flows. Two definitions that
// differ only in name, description, channels, retention, retry, join, an
// agent's budget or a human node's expiry share a fingerprint. Two that
// differ in a node's tool, model, prompt, arguments, routes or wiring do
// not.
//
// A checkpoint records it so an answer to a parked run can be refused once
// the definition has changed under it (see checkDefinition). encoding/json
// sorts map keys, so the same graph encodes to the same bytes on every run
// without a canonical encoder of its own.
func (g *Graph) Fingerprint() string {
	id := graphIdentity{Entry: g.Entry}
	for _, n := range g.Nodes {
		id.Nodes = append(id.Nodes, identityOf(n))
	}
	for _, e := range g.Edges {
		id.Edges = append(id.Edges, edgeIdentity{From: e.From, Routes: e.Routes})
	}
	encoded, err := json.Marshal(id)
	if err != nil {
		// Every field here is a string, a slice or a map of strings,
		// except OutputSchema, which Load decoded from YAML and so holds
		// only values JSON can carry. A graph that will not encode was
		// built by hand around a value no definition can express.
		panic(fmt.Sprintf("engine: graph %q cannot be fingerprinted: %v", g.Name, err))
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}

func identityOf(n Node) nodeIdentity {
	id := nodeIdentity{ID: n.ID, Kind: n.Kind.String(), Routes: n.Routes}
	if n.Function != nil {
		id.Function = &functionIdentity{Fn: n.Function.Fn, Args: n.Function.Args}
	}
	if n.Tool != nil {
		id.Tool = &toolIdentity{Tool: n.Tool.Tool, Args: n.Tool.Args}
	}
	if n.Model != nil {
		id.Model = &modelIdentity{
			Model:        n.Model.Model,
			Prompt:       n.Model.Prompt,
			Inputs:       n.Model.Inputs,
			OutputSchema: n.Model.OutputSchema,
			Outputs:      n.Model.Outputs,
		}
	}
	if n.Agent != nil {
		id.Agent = &agentIdentity{Model: n.Agent.Model, Prompt: n.Agent.Prompt, Tools: n.Agent.Tools, Outputs: n.Agent.Outputs}
	}
	if n.Human != nil {
		id.Human = &humanIdentity{Prompt: n.Human.Prompt}
	}
	if n.Subgraph != nil {
		id.Subgraph = &subgraphIdentity{Source: n.Subgraph.Source, Inputs: n.Subgraph.Inputs, Outputs: n.Subgraph.Outputs}
	}
	return id
}
