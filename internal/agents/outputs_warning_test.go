package agents

import (
	"context"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// fullRegistry is the dispatch table a run builds over the given tools,
// so the contract pass sees every node's writes and not only the agent's.
func fullRegistry(t *testing.T, registered ...tools.Tool) *engine.Registry {
	t.Helper()
	r := newRunnerWith(t, "http://unused.invalid", mustRuleSet(t, nil, nil, nil), &spyRecorder{}, registered...)
	return engine.NewRegistry().
		Register(engine.KindAgent, r).
		Register(engine.KindTool, r.Tools).
		Register(engine.KindModel, r.Models)
}

// preB2Graph is the shape every graph written before agent nodes stopped
// storing unmapped results has: a channel declared because the loop used
// to fill it, read downstream, and no outputs. before is spliced in ahead
// of the agent node, for a node that runs first.
func preB2Graph(entry, before, outputs string) string {
	return `
version: v1
name: pre-b2
entry: ` + entry + `
state:
  result: string
  seed: string
  summary: string
nodes:
` + before + `
  work:
    kind: agent
    model: smart
    prompt: Upper-case hello.
    tools: [uppercase]
` + outputs + `
    budget: { tokens: 1000 }
    routes: [done]
  summarize:
    kind: model
    model: smart
    prompt: Summarize.
    inputs: { result: result }
    output_schema: { type: object, properties: { summary: { type: string } } }
    outputs: { summary: summary }
edges:
  work:
    done: summarize
`
}

func loadedDiagnostics(t *testing.T, def string) map[engine.Severity][]string {
	t.Helper()
	g, err := engine.Load([]byte(def), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return severities(engine.ValidateContracts(g, fullRegistry(t, tools.Uppercase, tools.Add)))
}

// The reviewer's reproduction. A graph written before B2 loads, validates
// and runs, and its model node reads "" where it used to read the tool's
// answer. The contract pass is where that can be said, and it says what
// to add.
func TestAGraphRelyingOnTheOldImplicitChannelIsWarned(t *testing.T) {
	diags := loadedDiagnostics(t, preB2Graph("work", "", ""))
	if len(diags[engine.Error]) != 0 {
		t.Errorf("errors = %v, want none: the channel may be filled some way no contract declares", diags[engine.Error])
	}
	if len(diags[engine.Warning]) != 1 || !strings.Contains(diags[engine.Warning][0], `outputs: {result: result}`) {
		t.Errorf("warnings = %v, want one showing the outputs line that restores the write", diags[engine.Warning])
	}
}

func TestTheSameGraphWithTheMappingIsNotWarned(t *testing.T) {
	diags := loadedDiagnostics(t, preB2Graph("work", "", "    outputs: { result: result }"))
	if len(diags[engine.Warning])+len(diags[engine.Error]) != 0 {
		t.Errorf("diagnostics = %v, want none", diags)
	}
}

// A result mapped somewhere else has been dealt with: the author chose
// where it goes, so a channel still carrying the tool's own name is not
// one the node forgot.
func TestAResultMappedToAnotherChannelIsNotWarned(t *testing.T) {
	def := strings.Replace(preB2Graph("work", "", "    outputs: { result: shout }"), "  seed: string\n", "  seed: string\n  shout: string\n", 1)
	diags := loadedDiagnostics(t, def)
	if len(diags[engine.Warning])+len(diags[engine.Error]) != 0 {
		t.Errorf("diagnostics = %v, want none: result is mapped, onto shout", diags)
	}
}

// A channel another node writes is that node's, and the agent leaving it
// alone is exactly right. Here a tool node upstream fills result.
func TestAChannelAnotherNodeWritesIsNotWarned(t *testing.T) {
	const shout = `
  shout:
    kind: tool
    tool: uppercase
    args: { text: seed }
    routes: [shouted]
`
	def := preB2Graph("shout", shout, "") + "  shout:\n    shouted: work\n"
	diags := loadedDiagnostics(t, def)
	if len(diags[engine.Warning])+len(diags[engine.Error]) != 0 {
		t.Errorf("diagnostics = %v, want none: the tool node writes result", diags)
	}
}

// A tool that declares no channels says nothing about what it writes, so
// a key only it could write is a warning, never an error. The shipped
// document_extract tool is one such.
func TestAKeyOnlyAToolWithNoDeclaredChannelsCouldWriteIsAWarning(t *testing.T) {
	quiet := tools.Tool{
		Name:        "quiet",
		Description: "Writes a channel it does not declare.",
		Parameters:  map[string]any{"type": "object"},
		Surface:     func(map[string]any) string { return "" },
		Handler: func(context.Context, map[string]any) (engine.Writes, error) {
			return engine.Writes{"text": "x"}, nil
		},
	}
	g := contractGraph(map[string]string{"text": "doc"}, engine.Channel{Name: "doc", Type: engine.TypeString})
	g.Nodes[0].Agent.Tools = []string{"uppercase", "quiet"}
	diags := severities(contractDiagnostics(t, g, tools.Uppercase, quiet))
	if len(diags[engine.Error]) != 0 {
		t.Errorf("errors = %v, want none: quiet may write text", diags[engine.Error])
	}
	if len(diags[engine.Warning]) != 1 || !strings.Contains(diags[engine.Warning][0], `"text"`) {
		t.Errorf("warnings = %v, want one about text", diags[engine.Warning])
	}
}
