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
	} else if !strings.Contains(diags[engine.Warning][0], `node "summarize" reads`) {
		t.Errorf("warning = %q, want it to name the node reading the channel", diags[engine.Warning][0])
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

// boilerplate is the eight channels cooking-blog.yaml declared because
// agent tool results used to be written to them.
var boilerplate = []string{"read_file", "write_file", "edit_block", "list_directory", "create_directory", "start_process", "read_process_output", "list_processes"}

// boilerplateTools registers a tool per boilerplate channel, each writing
// the channel named after it, the way a mounted MCP tool does.
func boilerplateTools() []tools.Tool {
	out := make([]tools.Tool, 0, len(boilerplate))
	for _, name := range boilerplate {
		out = append(out, tools.Tool{
			Name:        name,
			Description: "A boilerplate tool.",
			Parameters:  map[string]any{"type": "object"},
			Channels:    []string{name},
			Surface:     func(map[string]any) string { return "" },
			Handler: func(context.Context, map[string]any) (engine.Writes, error) {
				return engine.Writes{name: "x"}, nil
			},
		})
	}
	return out
}

// cookingBlog is the shape of the graph that showed the noise: three agent
// nodes sharing every boilerplate tool, the eight channels declared, and
// none of them read. reader, when not empty, is a node named "reader"
// that runs after the agents and reads some of the channels.
func cookingBlog(reader string) string {
	var state, toolList strings.Builder
	for i, name := range boilerplate {
		state.WriteString("  " + name + ": string\n")
		if i > 0 {
			toolList.WriteString(", ")
		}
		toolList.WriteString(name)
	}
	agent := func(id string, routes bool) string {
		def := "  " + id + ":\n    kind: agent\n    model: smart\n    prompt: Work on the post.\n    tools: [" + toolList.String() + "]\n    budget: { tokens: 1000 }\n"
		if routes {
			def += "    routes: [done]\n"
		}
		return def
	}
	edges := "  research:\n    done: draft\n  draft:\n    done: polish\n"
	if reader != "" {
		edges += "  polish:\n    done: reader\n"
	}
	return `
version: v1
name: cooking-blog
entry: research
state:
  result: string
  summary: string
` + state.String() + `nodes:
` + agent("research", true) + agent("draft", true) + agent("polish", reader != "") + reader + `
edges:
` + edges
}

func boilerplateDiagnostics(t *testing.T, def string) map[engine.Severity][]string {
	t.Helper()
	g, err := engine.Load([]byte(def), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return severities(engine.ValidateContracts(g, fullRegistry(t, append(boilerplateTools(), tools.Uppercase)...)))
}

func perNode(warnings []string) []string {
	var out []string
	for _, w := range warnings {
		if strings.Contains(w, "outputs: {") {
			out = append(out, w)
		}
	}
	return out
}

func summaries(warnings []string) []string {
	var out []string
	for _, w := range warnings {
		if strings.Contains(w, "no node writes or reads") {
			out = append(out, w)
		}
	}
	return out
}

// The studiobot run: eight channels nothing reads, called by three agent
// nodes, used to be twenty-four warnings each suggesting an outputs line.
// Nothing reads them, so the advice is to remove them, said once.
func TestChannelsNothingReadsAreSummarisedOnceForTheGraph(t *testing.T) {
	diags := boilerplateDiagnostics(t, cookingBlog(""))
	if len(diags[engine.Error]) != 0 {
		t.Errorf("errors = %v, want none", diags[engine.Error])
	}
	if len(diags[engine.Warning]) != 1 {
		t.Fatalf("warnings = %d, want exactly one summary:\n%s", len(diags[engine.Warning]), strings.Join(diags[engine.Warning], "\n"))
	}
	summary := diags[engine.Warning][0]
	if len(perNode(diags[engine.Warning])) != 0 || len(summaries(diags[engine.Warning])) != 1 {
		t.Errorf("warning = %q, want the summary, not an outputs suggestion", summary)
	}
	for _, name := range boilerplate {
		if !strings.Contains(summary, `"`+name+`"`) {
			t.Errorf("summary does not name %q: %s", name, summary)
		}
	}
	if !strings.Contains(summary, "can be removed") {
		t.Errorf("summary = %q, want it to say the channels can be removed", summary)
	}
	t.Log(summary)
}

// The reviewer's case inside the same graph: a model node reads two of the
// channels, so for those the per-node warning with its outputs line still
// fires, once per agent node calling the tool, and the summary covers the
// six nothing reads and only them.
func TestReadChannelsAreWarnedPerNodeAndTheRestSummarised(t *testing.T) {
	const reader = `  reader:
    kind: model
    model: smart
    prompt: Summarize.
    inputs: { file: read_file, written: write_file }
    output_schema: { type: object, properties: { summary: { type: string } } }
    outputs: { summary: summary }
`
	diags := boilerplateDiagnostics(t, cookingBlog(reader))
	if len(diags[engine.Error]) != 0 {
		t.Errorf("errors = %v, want none", diags[engine.Error])
	}
	per := perNode(diags[engine.Warning])
	if len(per) != 6 {
		t.Errorf("per-node warnings = %d, want 6 (three agents, two read channels):\n%s", len(per), strings.Join(per, "\n"))
	}
	for _, w := range per {
		if !strings.Contains(w, `outputs: {read_file: read_file}`) && !strings.Contains(w, `outputs: {write_file: write_file}`) {
			t.Errorf("per-node warning about a channel nothing reads: %s", w)
		}
		if !strings.Contains(w, `node "reader" reads`) {
			t.Errorf("per-node warning does not name the reader: %s", w)
		}
	}
	sums := summaries(diags[engine.Warning])
	if len(sums) != 1 {
		t.Fatalf("summaries = %v, want exactly one", sums)
	}
	for _, name := range boilerplate {
		read := name == "read_file" || name == "write_file"
		if named := strings.Contains(sums[0], `"`+name+`"`); named == read {
			t.Errorf("summary names %q = %v, want %v: %s", name, named, !read, sums[0])
		}
	}
	if len(diags[engine.Warning]) != len(per)+1 {
		t.Errorf("warnings = %v, want only the per-node ones and the summary", diags[engine.Warning])
	}
}

// A tool node's args and a function node's args are reads as much as a
// model node's inputs are, so any of them reading the channel brings the
// per-node warning back. A subgraph node is inlined at load, so its
// inputs are covered by engine.Readers' own test.
func TestEveryReadingNodeKindKeepsThePerNodeWarning(t *testing.T) {
	readers := map[string]string{
		"model": `  reader:
    kind: model
    model: smart
    prompt: Summarize.
    inputs: { file: read_file }
    output_schema: { type: object, properties: { summary: { type: string } } }
    outputs: { summary: summary }
`,
		"tool": `  reader:
    kind: tool
    tool: uppercase
    args: { text: read_file }
`,
		"function": `  reader:
    kind: function
    fn: trim
    args: { text: read_file }
`,
	}
	for kind, reader := range readers {
		t.Run(kind, func(t *testing.T) {
			diags := boilerplateDiagnostics(t, cookingBlog(reader))
			per := perNode(diags[engine.Warning])
			if len(per) != 3 {
				t.Errorf("per-node warnings = %v, want one per agent about read_file", per)
			}
			for _, w := range per {
				if !strings.Contains(w, `outputs: {read_file: read_file}`) {
					t.Errorf("per-node warning not about read_file: %s", w)
				}
			}
			if sums := summaries(diags[engine.Warning]); len(sums) != 1 || strings.Contains(sums[0], `"read_file"`) {
				t.Errorf("summaries = %v, want one that leaves out read_file", sums)
			}
		})
	}
}
