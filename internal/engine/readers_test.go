package engine

import (
	"reflect"
	"testing"
)

// Every kind that names a channel to read is recognised by the map it
// names it in, and the kinds that name none read nothing.
func TestReadersRecognisesWhatEachNodeKindReads(t *testing.T) {
	g := &Graph{Nodes: []Node{
		{ID: "fn", Kind: KindFunction, Function: &FunctionNode{Fn: "trim", Args: map[string]string{"text": "from_fn"}}},
		{ID: "tool", Kind: KindTool, Tool: &ToolNode{Tool: "uppercase", Args: map[string]string{"text": "from_tool"}}},
		{ID: "model", Kind: KindModel, Model: &ModelNode{Prompt: "p", Inputs: map[string]string{"doc": "from_model"}, Outputs: map[string]string{"x": "model_out"}}},
		{ID: "sub", Kind: KindSubgraph, Subgraph: &SubgraphNode{Source: "s", Inputs: map[string]string{"in": "from_sub"}, Outputs: map[string]string{"out": "sub_out"}}},
		{ID: "agent", Kind: KindAgent, Agent: &AgentNode{Prompt: "p", Tools: []string{"uppercase"}, Outputs: map[string]string{"result": "agent_out"}}},
		{ID: "human", Kind: KindHuman, Human: &HumanNode{Prompt: "p"}, Join: &Join{Wait: []string{"fn", "tool"}}},
	}}
	want := map[string][]string{
		"from_fn":    {"fn"},
		"from_tool":  {"tool"},
		"from_model": {"model"},
		"from_sub":   {"sub"},
	}
	if got := Readers(g); !reflect.DeepEqual(got, want) {
		t.Errorf("Readers = %v, want %v", got, want)
	}
}

// A channel several nodes read names each of them once, in node order,
// even when one node maps it under two names.
func TestReadersNamesEachReaderOnceInNodeOrder(t *testing.T) {
	g := &Graph{Nodes: []Node{
		{ID: "b", Kind: KindModel, Model: &ModelNode{Prompt: "p", Inputs: map[string]string{"one": "shared", "two": "shared"}}},
		{ID: "a", Kind: KindTool, Tool: &ToolNode{Tool: "t", Args: map[string]string{"text": "shared"}}},
	}}
	if got := Readers(g)["shared"]; !reflect.DeepEqual(got, []string{"b", "a"}) {
		t.Errorf("readers of shared = %v, want [b a]", got)
	}
}
