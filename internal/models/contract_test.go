package models

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// This is agentworker-6f8's reproduction. A model node mapping an output
// onto an add channel passed Load and agent validate with zero
// diagnostics, then accumulated: three identical answers of 7 left the
// channel holding 21. The write is absolute, add compounds it, and the
// Contract is what says so before the calls are paid for.
func TestValidateContractsRejectsAModelOutputIntoAnAddChannel(t *testing.T) {
	const def = `
version: v1
name: tally
entry: count_items

state:
  tally: { type: integer, reducer: add }

nodes:
  count_items:
    kind: model
    model: fast
    prompt: How many items are listed?
    output_schema:
      type: object
      properties:
        count: { type: integer }
      required: [count]
    outputs:
      count: tally
`
	g, err := engine.Load([]byte(def), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	reg := engine.NewRegistry().Register(engine.KindModel, &Runner{})
	diags := engine.ValidateContracts(g, reg)
	if len(diags) != 1 {
		t.Fatalf("got %d diagnostics, want exactly 1: %v", len(diags), diags)
	}
	d := diags[0]
	if d.Severity != engine.Error {
		t.Errorf("severity = %v, want an error", d.Severity)
	}
	if d.Node != "count_items" {
		t.Errorf("node = %q, want %q", d.Node, "count_items")
	}
	if !strings.Contains(d.Message, "tally") || !strings.Contains(d.Message, "absolute") {
		t.Errorf("message = %q, want it to name the channel and say the write is absolute", d.Message)
	}
}

// The other half of the bead's acceptance: a correctly mapped model node
// produces nothing, neither a missing-arg error for an input the node
// does map nor anything about its writes.
func TestValidateContractsAcceptsACorrectlyMappedModelNode(t *testing.T) {
	const def = `
version: v1
name: mini-digest
entry: summarize

state:
  threads: { type: array, reducer: append }
  summaries: { type: array, reducer: append }

nodes:
  summarize:
    kind: model
    model: fast
    inputs:
      threads: threads
    prompt: Summarize the threads.
    output_schema:
      type: object
      properties:
        summary: { type: string }
      required: [summary]
    outputs:
      summary: summaries
`
	g, err := engine.Load([]byte(def), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	reg := engine.NewRegistry().Register(engine.KindModel, &Runner{})
	if diags := engine.ValidateContracts(g, reg); len(diags) != 0 {
		t.Errorf("got %v, want nothing for a node whose inputs and outputs both line up", diags)
	}
}

// The declaration itself, and both halves of the nil convention
// functions.Runner set: a model node with nothing mapped comes back empty
// and non-nil, saying it reads and writes nothing, and a node of another
// kind comes back nil, saying this Runner has no implementation for it.
func TestRunnerDeclaresAModelNodesContract(t *testing.T) {
	r := &Runner{}
	n := &engine.Node{
		ID:   "assess",
		Kind: engine.KindModel,
		Model: &engine.ModelNode{
			Model:  "smart",
			Prompt: "Flag any risky clause.",
			Inputs: map[string]string{"terms": "policy", "contract": "text"},
			Outputs: map[string]string{
				"risk_level": "risk_level",
				"risks":      "flagged",
			},
		},
	}

	args := r.RequiredArgs(n)
	if len(args) != 2 || args[0] != "contract" || args[1] != "terms" {
		t.Errorf("RequiredArgs = %v, want the input names [contract terms] in sorted order", args)
	}

	writes := r.Writes(n)
	if len(writes) != 2 {
		t.Fatalf("Writes = %v, want the two channels outputs name", writes)
	}
	for _, channel := range []string{"risk_level", "flagged"} {
		kind, ok := writes[channel]
		if !ok || kind != engine.WriteAbsolute {
			t.Errorf("Writes[%q] = %v, %v, want an absolute write: a model answers with values, never deltas", channel, kind, ok)
		}
	}

	bare := &engine.Node{ID: "route", Kind: engine.KindModel, Model: &engine.ModelNode{Model: "fast", Prompt: "Which queue?"}}
	if args := r.RequiredArgs(bare); args == nil || len(args) != 0 {
		t.Errorf("RequiredArgs = %#v, want empty and non-nil for a node that maps no inputs", args)
	}
	if writes := r.Writes(bare); writes == nil || len(writes) != 0 {
		t.Errorf("Writes = %#v, want empty and non-nil for a node that maps no outputs", writes)
	}

	fn := &engine.Node{ID: "step", Kind: engine.KindFunction, Function: &engine.FunctionNode{Fn: "noop"}}
	if args := r.RequiredArgs(fn); args != nil {
		t.Errorf("RequiredArgs = %v, want nil for a kind this Runner does not implement", args)
	}
	if writes := r.Writes(fn); writes != nil {
		t.Errorf("Writes = %v, want nil for a kind this Runner does not implement", writes)
	}
}

// samplesResolver mirrors the sample tests in internal/engine: a subgraph
// source resolves relative to the definition that names it, and parses without
// standalone validation, since a chainable subgraph declares exit routes
// it has no edges for.
type samplesResolver struct{ root string }

func (r samplesResolver) Resolve(source string) (*engine.Graph, error) {
	data, err := os.ReadFile(filepath.Join(r.root, source))
	if err != nil {
		return nil, err
	}
	return engine.Parse(data)
}

// Every model node in the corpus validates clean against this Runner's
// Contract. The samples were the reason declaring one was deferred: they
// wrote schema property names as channel names until #74 gave them
// explicit outputs, so this is what notices if a sample or the Contract
// drifts back.
func TestValidSamplesModelContractsAreClean(t *testing.T) {
	const root = "../engine/testdata/workflows"
	paths, err := filepath.Glob(filepath.Join(root, "valid", "*.yaml"))
	if err != nil {
		t.Fatalf("globbing samples: %v", err)
	}
	if len(paths) == 0 {
		t.Fatal("no samples found, so this proves nothing")
	}

	reg := engine.NewRegistry().Register(engine.KindModel, &Runner{})
	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading: %v", err)
			}
			g, err := engine.Load(data, samplesResolver{root: filepath.Dir(path)})
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			for _, d := range engine.ValidateContracts(g, reg) {
				if d.Severity == engine.Error {
					t.Errorf("unexpected error: %s", d)
				}
			}
		})
	}
}
