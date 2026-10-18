package agents

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// outputsGraph is loopGraph with the outputs line left to each test, so
// one test can map nothing, one tool, or one tool onto either reducer.
func outputsGraph(state, outputs string) string {
	return fmt.Sprintf(`
version: v1
name: agent-outputs
entry: work

state:
%s

nodes:
  work:
    kind: agent
    model: smart
    prompt: Upper-case some words, and add two numbers.
    tools: [uppercase, add]
%s
    budget:
      tokens: 1000
`, state, outputs)
}

// runOutputs runs def to the end over the two sample tools, allowed, with
// a transcript kept, seeding the thread with initial.
func runOutputs(t *testing.T, def string, initial engine.Writes, replies []string) (*engine.Checkpoint, *scriptedModel, string) {
	t.Helper()
	model := &scriptedModel{replies: replies}
	r := newRunner(t, model.start(t), mustRuleSet(t, nil, nil, []string{"uppercase", "add"}), &spyRecorder{})
	r.Transcripts = t.TempDir()
	e := newExecutor(t, def, r, engine.NewMemoryCheckpointer())
	const thread = "outputs-1"
	if _, err := e.Start(context.Background(), thread, initial); err != nil {
		t.Fatalf("Start: %v", err)
	}
	final, err := e.Run(context.Background(), thread)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}
	return final, model, filepath.Join(r.Transcripts, thread+".jsonl")
}

// threeUppercases is a run calling uppercase three times, over two turns,
// and add once: enough to tell every result from the last one.
var threeUppercases = []string{
	asksFor(10, call("c1", "uppercase", `{"text":"a"}`), call("c2", "uppercase", `{"text":"b"}`)),
	asksFor(10, call("c3", "uppercase", `{"text":"c"}`), call("c4", "add", `{"a":2,"b":3}`)),
	finishes("Done.", 10),
}

// assertEveryResultSeen checks the two places a tool result goes whatever
// the node maps: the conversation the model was shown, and the transcript.
func assertEveryResultSeen(t *testing.T, model *scriptedModel, transcript string) {
	t.Helper()
	want := map[string]string{"c1": "A", "c2": "B", "c3": "C", "c4": "5"}
	told := model.requests()[2].toolResults()
	for id, value := range want {
		if !strings.Contains(told[id], value) {
			t.Errorf("the model was told %q about call %s, want its result %s", told[id], id, value)
		}
	}
	onDisk := map[string]string{}
	for _, m := range readTranscript(t, transcript) {
		if m.Role == models.RoleTool {
			onDisk[m.ToolCallID] = m.Content
		}
	}
	for id, value := range want {
		if !strings.Contains(onDisk[id], value) {
			t.Errorf("the transcript holds %q for call %s, want its result %s", onDisk[id], id, value)
		}
	}
}

// B2's default. A node that maps nothing writes nothing, however many
// tools it called, and the graph needs no channel per tool: this one
// declares none of the channels its tools write, and the run still
// succeeds where the merge barrier used to refuse it. The results are
// not lost, only kept out of state.
func TestAnUnmappedToolResultIsNotWritten(t *testing.T) {
	final, model, transcript := runOutputs(t, outputsGraph("  note: string", ""), nil, threeUppercases)
	for _, channel := range []string{"result", "sum"} {
		if v, ok := final.State.Get(channel); ok {
			t.Errorf("channel %q = %#v, want it absent: the node mapped nothing", channel, v)
		}
	}
	if note, _ := final.State.Get("note"); note != "" {
		t.Errorf("note = %#v, want untouched", note)
	}
	assertEveryResultSeen(t, model, transcript)
}

// A mapped result lands in its channel, and only the mapped one does: sum
// is declared here and still stays empty, because nothing maps it.
func TestAMappedToolResultLandsInItsChannel(t *testing.T) {
	final, model, transcript := runOutputs(t,
		outputsGraph("  shout: string\n  sum: integer", "    outputs:\n      result: shout"),
		nil, threeUppercases)
	if got, _ := final.State.Get("shout"); got != "C" {
		t.Errorf("shout = %#v, want the last uppercase result", got)
	}
	if got, _ := final.State.Get("sum"); got != 0 {
		t.Errorf("sum = %#v, want 0: add's result is not mapped", got)
	}
	assertEveryResultSeen(t, model, transcript)
}

// Several calls of one tool into an append channel are each collected,
// in the order they ran, after what the channel already held: the same
// state three separate writes would have left.
func TestEveryCallOfAToolIsCollectedByAnAppendChannel(t *testing.T) {
	final, _, _ := runOutputs(t,
		outputsGraph("  shouts: { type: array, reducer: append }", "    outputs:\n      result: shouts"),
		engine.Writes{"shouts": []any{"Z"}}, threeUppercases)
	got, _ := final.State.Get("shouts")
	if want := []any{"Z", "A", "B", "C"}; !reflect.DeepEqual(got, want) {
		t.Errorf("shouts = %#v, want %#v", got, want)
	}
}

// Into a replace channel, the last call's result is what the channel
// holds, and the earlier ones are not a collision: they are one node's
// writes, not several nodes'.
func TestTheLastCallOfAToolIsWhatAReplaceChannelHolds(t *testing.T) {
	final, _, _ := runOutputs(t,
		outputsGraph("  shout: string", "    outputs:\n      result: shout"),
		engine.Writes{"shout": "Z"}, threeUppercases)
	if got, _ := final.State.Get("shout"); got != "C" {
		t.Errorf("shout = %#v, want the last call's C", got)
	}
}

// The contract half. These run the pass "agent run" and "agent validate"
// both call, over a registry holding this runner, on graphs built in Go
// so that Load's own checks do not get there first.
func contractGraph(outputs map[string]string, channels ...engine.Channel) *engine.Graph {
	return &engine.Graph{
		Version:  engine.SchemaVersion,
		Name:     "agent-contract",
		Entry:    "work",
		Channels: channels,
		Nodes: []engine.Node{{
			ID:    "work",
			Kind:  engine.KindAgent,
			Retry: engine.RetryPolicy{PerEntry: 1, MaxEntries: 1},
			Agent: &engine.AgentNode{
				Model:   "smart",
				Prompt:  "go",
				Tools:   []string{"uppercase", "add"},
				Budget:  engine.Budget{Tokens: 100},
				Outputs: outputs,
			},
		}},
	}
}

func contractDiagnostics(t *testing.T, g *engine.Graph, registered ...tools.Tool) []engine.Diagnostic {
	t.Helper()
	if len(registered) == 0 {
		registered = []tools.Tool{tools.Uppercase, tools.Add}
	}
	r := newRunnerWith(t, "http://unused.invalid", mustRuleSet(t, nil, nil, nil), &spyRecorder{}, registered...)
	return engine.ValidateContracts(g, engine.NewRegistry().Register(engine.KindAgent, r))
}

func severities(diags []engine.Diagnostic) map[engine.Severity][]string {
	out := map[engine.Severity][]string{}
	for _, d := range diags {
		out[d.Severity] = append(out[d.Severity], d.Message)
	}
	return out
}

// An agent node mapping nothing has nothing to check, and says nothing.
// Before the runner described itself it was skipped in silence, and
// describing itself must not turn that into a warning on every agent.
func TestAnAgentNodeMappingNothingPassesTheContractSilently(t *testing.T) {
	if diags := contractDiagnostics(t, contractGraph(nil)); len(diags) != 0 {
		t.Errorf("diagnostics = %v, want none", diags)
	}
}

// B1's check on the mapped subset: a mapped channel the graph does not
// declare is refused before the run, by the runner's Writes declaration,
// not found at the merge after the loop has been paid for.
func TestAMappedChannelTheGraphDoesNotDeclareIsRefused(t *testing.T) {
	diags := severities(contractDiagnostics(t, contractGraph(map[string]string{"result": "shout"})))
	if len(diags[engine.Error]) != 1 || !strings.Contains(diags[engine.Error][0], `"shout"`) {
		t.Errorf("errors = %v, want one naming the undeclared channel shout", diags[engine.Error])
	}
}

// A tool result is an absolute value, so a mapping onto an add channel,
// which would compound it with every write, is refused too.
func TestAMappingOntoAnAddChannelIsRefused(t *testing.T) {
	g := contractGraph(map[string]string{"sum": "total"}, engine.Channel{Name: "total", Type: engine.TypeInteger, Reducer: engine.ReducerAdd})
	diags := severities(contractDiagnostics(t, g))
	if len(diags[engine.Error]) != 1 || !strings.Contains(diags[engine.Error][0], "add reducer") {
		t.Errorf("errors = %v, want one about the add reducer", diags[engine.Error])
	}
}

// A key none of the node's tools writes would never fill its channel.
// With every tool registered and declaring its channels, that is known,
// and refused. Naming the tool instead of its channel is the likely slip,
// so the message says what the tool writes.
func TestAKeyNoToolWritesIsRefused(t *testing.T) {
	g := contractGraph(map[string]string{"uppercase": "shout"}, engine.Channel{Name: "shout", Type: engine.TypeString})
	diags := severities(contractDiagnostics(t, g))
	if len(diags[engine.Error]) != 1 || !strings.Contains(diags[engine.Error][0], "uppercase writes [result]") {
		t.Errorf("errors = %v, want one saying uppercase writes result", diags[engine.Error])
	}
	if len(diags[engine.Warning]) != 0 {
		t.Errorf("warnings = %v, want none", diags[engine.Warning])
	}
}

// "agent validate" mounts no MCP servers, so a mounted tool is not in the
// registry it checks against, and a key only that tool could write cannot
// be judged. It is a warning there, not an error, and a key a registered
// tool does write is still accepted beside it.
func TestAKeyOnlyAnUnregisteredToolCouldWriteIsAWarning(t *testing.T) {
	g := contractGraph(map[string]string{"read_file": "doc", "result": "shout"},
		engine.Channel{Name: "doc", Type: engine.TypeString},
		engine.Channel{Name: "shout", Type: engine.TypeString})
	g.Nodes[0].Agent.Tools = []string{"uppercase", "read_file"}
	diags := severities(contractDiagnostics(t, g))
	if len(diags[engine.Error]) != 0 {
		t.Errorf("errors = %v, want none: nothing here is known to be wrong", diags[engine.Error])
	}
	if len(diags[engine.Warning]) != 1 || !strings.Contains(diags[engine.Warning][0], `"read_file"`) {
		t.Errorf("warnings = %v, want one about read_file", diags[engine.Warning])
	}
}
