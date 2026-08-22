package tools

import (
	"context"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
)

// receiptTool writes one channel, the shape every memory tool has: a
// fixed set of channel names known before the call, not derived from the
// arguments.
func receiptTool(name, channel string) Tool {
	return Tool{
		Name:       name,
		Channels:   []string{channel},
		Parameters: map[string]any{"type": "object", "properties": map[string]any{"note": map[string]any{"type": "string"}}},
		Surface:    func(map[string]any) string { return "" },
		Handler: func(context.Context, map[string]any) (engine.Writes, error) {
			return engine.Writes{channel: "receipt"}, nil
		},
	}
}

func contractRegistry(t *testing.T, tools ...Tool) *engine.Registry {
	t.Helper()
	reg := NewRegistry()
	for _, tool := range tools {
		if err := reg.Register(tool); err != nil {
			t.Fatalf("Register(%q): %v", tool.Name, err)
		}
	}
	tr, err := NewToolRunner(reg, permissions.RuleSet{}, discard{})
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}
	return engine.NewRegistry().Register(engine.KindTool, tr)
}

func loadGraph(t *testing.T, def string) *engine.Graph {
	t.Helper()
	g, err := engine.Load([]byte(def), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return g
}

// fanOutGraph forks one function node into two tool nodes, which is the
// shape that puts both writers in one super-step. reducer is what the
// channel they share is declared with.
func fanOutGraph(reducer string) string {
	return `
version: v1
name: fan_out
entry: plan
state:
  memory_write: ` + reducer + `
nodes:
  plan:   { kind: function, fn: noop, routes: [go] }
  note_a: { kind: tool, tool: write_a }
  note_b: { kind: tool, tool: write_b }
edges:
  plan:
    go: [note_a, note_b]
`
}

// The acceptance case: two declared writers of a replace-reduced channel
// scheduled into one super-step. Without a declaration this is only
// discovered by State.Merge partway through the run, after both tools'
// side effects have landed, as a step-level error that bypasses either
// node's error route.
func TestValidateContractsRejectsTwoToolWritersOfAReplaceChannelInOneSuperStep(t *testing.T) {
	g := loadGraph(t, fanOutGraph("object"))
	reg := contractRegistry(t, receiptTool("write_a", "memory_write"), receiptTool("write_b", "memory_write"))

	var found []engine.Diagnostic
	for _, d := range engine.ValidateContracts(g, reg) {
		if d.Severity == engine.Error && strings.Contains(d.Message, "memory_write") {
			found = append(found, d)
		}
	}
	if len(found) != 1 {
		t.Fatalf("got %d errors naming the channel, want 1: %v", len(found), engine.ValidateContracts(g, reg))
	}
	msg := found[0].String()
	for _, want := range []string{"note_a", "note_b", "memory_write"} {
		if !strings.Contains(msg, want) {
			t.Errorf("diagnostic %q does not name %q", msg, want)
		}
	}
}

// The append reducer is the documented fan-out pattern from PR #86, so
// the same graph over an append channel has to keep validating. A check
// that rejected this would break every working graph that took the
// documented advice.
func TestValidateContractsAcceptsTwoToolWritersOfAnAppendChannelInOneSuperStep(t *testing.T) {
	g := loadGraph(t, fanOutGraph("{ type: array, reducer: append }"))
	reg := contractRegistry(t, receiptTool("write_a", "memory_write"), receiptTool("write_b", "memory_write"))

	for _, d := range engine.ValidateContracts(g, reg) {
		if d.Severity == engine.Error {
			t.Errorf("append fan-out reported an error: %s", d)
		}
	}
}

type discard struct{}

func (discard) Record(ctx context.Context, span observability.Span) (observability.Span, error) {
	return span, nil
}

// A tool nothing registers used to pass agent validate without a word,
// while an unknown fn warned, so a graph could name three tools that do
// not exist and be reported as valid. Now the two kinds say the same
// thing in the same words.
func TestValidateContractsWarnsOnAToolNoRegistryImplements(t *testing.T) {
	const def = `
version: v1
name: unknown_tool
entry: fetch
state:
  result: string
nodes:
  fetch: { kind: tool, tool: survey_fetch }
`
	diags := engine.ValidateContracts(loadGraph(t, def), contractRegistry(t))
	if len(diags) != 1 {
		t.Fatalf("got %d diagnostics, want 1: %v", len(diags), diags)
	}
	if diags[0].Severity != engine.Warning {
		t.Errorf("severity = %s, want warning", diags[0].Severity)
	}
	for _, want := range []string{"fetch", "survey_fetch", "no registered runner implements"} {
		if !strings.Contains(diags[0].String(), want) {
			t.Errorf("diagnostic %q does not name %q", diags[0], want)
		}
	}
}

// A registered tool that declares no channels is not the same as a tool
// nobody registered, and the pass must not confuse the two: the first
// exists and has nothing to say, and warning about it would report the
// state of this build rather than anything about the graph.
func TestValidateContractsIsSilentForARegisteredToolThatDeclaresNoChannels(t *testing.T) {
	const def = `
version: v1
name: quiet_tool
entry: work
state:
  result: string
nodes:
  work: { kind: tool, tool: quiet }
`
	quiet := Tool{
		Name:    "quiet",
		Surface: func(map[string]any) string { return "" },
		Handler: func(context.Context, map[string]any) (engine.Writes, error) { return nil, nil },
	}
	if diags := engine.ValidateContracts(loadGraph(t, def), contractRegistry(t, quiet)); len(diags) != 0 {
		t.Errorf("got %v, want nothing said about a tool that exists", diags)
	}
}

// The required parameters come off the tool's own JSON Schema, so a node
// that does not map one is caught before the tool is handed a zero value
// for it.
func TestValidateContractsErrorsOnARequiredToolParameterTheNodeNeverMaps(t *testing.T) {
	const def = `
version: v1
name: unmapped_arg
entry: shout
state:
  text:   string
  result: string
nodes:
  shout: { kind: tool, tool: uppercase }
`
	diags := engine.ValidateContracts(loadGraph(t, def), contractRegistry(t, Uppercase))
	if len(diags) != 1 || diags[0].Severity != engine.Error {
		t.Fatalf("got %v, want one error", diags)
	}
	for _, want := range []string{"shout", "text", "uppercase"} {
		if !strings.Contains(diags[0].String(), want) {
			t.Errorf("diagnostic %q does not name %q", diags[0], want)
		}
	}
}

// joinSequencedGraph is the shape that made the first version of this
// check reject a graph the executor runs without complaint. greet forks
// to both shouters, shout_a routes onward to shout_b, and shout_b joins
// on both of them, so it cannot run until shout_a already has. The two
// writers of "result" are a full super-step apart in every run.
const joinSequencedGraph = `
version: v1
name: join_sequenced
entry: greet
state:
  text:   string
  result: string
nodes:
  greet:   { kind: function, fn: greet, routes: [greeted] }
  shout_a: { kind: tool, tool: uppercase, args: { text: text }, routes: [ok] }
  shout_b: { kind: tool, tool: uppercase, args: { text: text }, join: [greet, shout_a] }
edges:
  greet:
    greeted: [shout_a, shout_b]
  shout_a:
    ok: shout_b
`

// A route naming a wait-mode join does not put it in the next super-step.
// It records one arrival and the node waits for the rest, so reading the
// route's targets as one step reports a collision that cannot happen, on
// a definition "agent run" completes.
func TestValidateContractsAcceptsAJoinSequencedToolWriter(t *testing.T) {
	g := loadGraph(t, joinSequencedGraph)
	reg := contractRegistry(t, Uppercase)

	for _, d := range engine.ValidateContracts(g, reg) {
		if d.Severity == engine.Error {
			t.Errorf("a join-sequenced writer reported an error: %s", d)
		}
	}
}

// The other half of the same reading. A wait-mode join names every branch
// that converges on it, so two writers of one replace channel in that
// list are two writes the join reads one of, and a run that lands them in
// one step stops at the merge barrier after both tools' side effects.
//
// A warning rather than an error: a join exists precisely because its
// branches can be different lengths, so the pass cannot say the two land
// together. See TestExecuteWaitJoinFiresOnceOnAnUnbalancedFork in
// internal/engine for the shape that would make an error wrong.
func TestValidateContractsWarnsWhenTwoToolWritersConvergeOnAWaitJoin(t *testing.T) {
	const def = `
version: v1
name: join_fan_in
entry: plan
state:
  text:   string
  result: string
nodes:
  plan:    { kind: function, fn: plan,   routes: [go] }
  step_a:  { kind: function, fn: step,   routes: [next] }
  step_b:  { kind: function, fn: step,   routes: [next] }
  shout_a: { kind: tool, tool: uppercase, args: { text: text }, routes: [ok] }
  shout_b: { kind: tool, tool: uppercase, args: { text: text }, routes: [ok] }
  report:  { kind: function, fn: report, join: [shout_a, shout_b] }
edges:
  plan:
    go: [step_a, step_b]
  step_a:
    next: shout_a
  step_b:
    next: shout_b
  shout_a:
    ok: report
  shout_b:
    ok: report
`
	g := loadGraph(t, def)
	reg := contractRegistry(t, Uppercase)

	var found []engine.Diagnostic
	for _, d := range engine.ValidateContracts(g, reg) {
		if strings.Contains(d.Message, "result") {
			found = append(found, d)
		}
	}
	if len(found) != 1 {
		t.Fatalf("got %d diagnostics naming the channel, want 1: %v", len(found), engine.ValidateContracts(g, reg))
	}
	if found[0].Severity != engine.Warning {
		t.Errorf("severity = %s, want warning", found[0].Severity)
	}
	for _, want := range []string{"shout_a", "shout_b", "result", "report"} {
		if !strings.Contains(found[0].String(), want) {
			t.Errorf("diagnostic %q does not name %q", found[0], want)
		}
	}
}

// The collision has to survive inlining, where every id gains its host
// node's prefix. A check that matched on the ids as written in the
// subgraph would go quiet on exactly the definitions that reuse a flow.
func TestValidateContractsRejectsAFanOutInlinedFromASubgraph(t *testing.T) {
	const sub = `
version: v1
name: shout_twice
entry: plan
state:
  result: string
nodes:
  plan:   { kind: function, fn: plan, routes: [go] }
  note_a: { kind: tool, tool: write_a }
  note_b: { kind: tool, tool: write_b }
edges:
  plan:
    go: [note_a, note_b]
`
	const parent = `
version: v1
name: host
entry: shout
state:
  result: string
nodes:
  shout:
    kind: subgraph
    source: shout_twice.yaml
`
	g, err := engine.Load([]byte(parent), engine.ResolverFunc(func(string) (*engine.Graph, error) {
		return engine.Parse([]byte(sub))
	}))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	reg := contractRegistry(t, receiptTool("write_a", "result"), receiptTool("write_b", "result"))

	var errs []engine.Diagnostic
	for _, d := range engine.ValidateContracts(g, reg) {
		if d.Severity == engine.Error {
			errs = append(errs, d)
		}
	}
	if len(errs) != 1 {
		t.Fatalf("got %d errors, want 1: %v", len(errs), errs)
	}
	for _, want := range []string{"shout.note_a", "shout.note_b", "result"} {
		if !strings.Contains(errs[0].String(), want) {
			t.Errorf("diagnostic %q does not name %q", errs[0], want)
		}
	}
}

// A tool's "required" list is what RequiredArgs checks a node against, so
// a schema spelling it in a way that read as nothing left the tool
// declaring requirements and the graph checked against none of them, with
// nothing said either way. []string is the spelling a Go literal takes
// and marshals to the same JSON as []any, so it is read rather than
// rejected.
func TestRequiredArgsReadsAGoSpelledRequiredList(t *testing.T) {
	tool := Tool{
		Name:    "shout",
		Surface: func(map[string]any) string { return "" },
		Handler: func(context.Context, map[string]any) (engine.Writes, error) { return nil, nil },
		Parameters: map[string]any{
			"type":       "object",
			"properties": map[string]any{"text": map[string]any{"type": "string"}},
			"required":   []string{"text"},
		},
	}
	const def = `
version: v1
name: unmapped_arg
entry: shout
state:
  text: string
nodes:
  shout: { kind: tool, tool: shout }
`
	diags := engine.ValidateContracts(loadGraph(t, def), contractRegistry(t, tool))
	if len(diags) != 1 || diags[0].Severity != engine.Error {
		t.Fatalf("got %v, want one error naming the unmapped parameter", diags)
	}
	if !strings.Contains(diags[0].String(), "text") {
		t.Errorf("diagnostic %q does not name the required parameter", diags[0])
	}
}

// Anything else under "required" is a malformed schema rather than a
// schema requiring nothing, and registration is where the tool's author
// is standing. Reading no requirements out of it instead would be a third
// state between the two engine.Contract exists to tell apart: a
// declaration that exists, says something, and is checked against
// nothing.
func TestRegisterRejectsARequiredListItCannotRead(t *testing.T) {
	for name, required := range map[string]any{
		"a string":             "text",
		"a map":                map[string]any{"text": true},
		"a list with a number": []any{"text", 42},
	} {
		t.Run(name, func(t *testing.T) {
			err := NewRegistry().Register(Tool{
				Name:       "shout",
				Surface:    func(map[string]any) string { return "" },
				Handler:    func(context.Context, map[string]any) (engine.Writes, error) { return nil, nil },
				Parameters: map[string]any{"required": required},
			})
			if err == nil {
				t.Fatal("want a registration error for a required list that cannot be read")
			}
			if !strings.Contains(err.Error(), "required") {
				t.Errorf("error %q does not name the field", err)
			}
		})
	}
}

// A schema with no "required" key requires nothing, which is ordinary and
// must stay silent.
func TestRegisterAcceptsASchemaWithNoRequiredList(t *testing.T) {
	err := NewRegistry().Register(Tool{
		Name:       "shout",
		Surface:    func(map[string]any) string { return "" },
		Handler:    func(context.Context, map[string]any) (engine.Writes, error) { return nil, nil },
		Parameters: map[string]any{"type": "object"},
	})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
}
