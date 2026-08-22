package engine

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// forkGraph forks entry into targets, which is what puts them all in one
// super-step, over one channel declared with the given reducer.
func forkGraph(channel Channel, targets ...Node) *Graph {
	entry := Node{ID: "plan", Kind: KindFunction, Function: &FunctionNode{Fn: "unknown"}, Routes: []string{"go"}}
	ids := make([]string, 0, len(targets))
	for _, t := range targets {
		ids = append(ids, t.ID)
	}
	return &Graph{
		Name:     "fork",
		Entry:    entry.ID,
		Channels: []Channel{channel},
		Nodes:    append([]Node{entry}, targets...),
		Edges:    []Edge{{From: entry.ID, Routes: map[string][]string{"go": ids}}},
	}
}

// writesTo is a runner declaring that every fn it is asked about writes
// one channel absolutely, which is the shape a tool has: a fixed channel
// known before the call.
func writesTo(channel string) *contractRunner {
	return &contractRunner{
		args:   map[string][]string{"writer": nil},
		writes: map[string]map[string]WriteKind{"writer": {channel: WriteAbsolute}},
	}
}

func writerNode(id string) Node {
	return Node{ID: id, Kind: KindFunction, Function: &FunctionNode{Fn: "writer"}}
}

// The acceptance case at the engine's own level. Two declared writers of
// a replace-reduced channel in one super-step is a definition that cannot
// run, and the diagnostic has to name both of them and the channel so the
// author knows which two lines to change.
func TestValidateContractsRejectsTwoWritersOfAReplaceChannelInOneSuperStep(t *testing.T) {
	g := forkGraph(Channel{Name: "receipt", Type: TypeObject}, writerNode("note_a"), writerNode("note_b"))

	var errs []Diagnostic
	for _, d := range ValidateContracts(g, writesTo("receipt")) {
		if d.Severity == Error {
			errs = append(errs, d)
		}
	}
	if len(errs) != 1 {
		t.Fatalf("got %d errors, want 1: %v", len(errs), errs)
	}
	for _, want := range []string{"note_a", "note_b", "receipt", "replace"} {
		if !strings.Contains(errs[0].String(), want) {
			t.Errorf("diagnostic %q does not name %q", errs[0], want)
		}
	}
}

// Three writers is one finding naming all three, not one per pair. An
// author fixing this changes the channel once.
func TestValidateContractsNamesEveryWriterOfAReplaceChannelOnce(t *testing.T) {
	g := forkGraph(Channel{Name: "receipt", Type: TypeObject}, writerNode("a"), writerNode("b"), writerNode("c"))

	var errs []Diagnostic
	for _, d := range ValidateContracts(g, writesTo("receipt")) {
		if d.Severity == Error {
			errs = append(errs, d)
		}
	}
	if len(errs) != 1 {
		t.Fatalf("got %d errors, want 1: %v", len(errs), errs)
	}
	for _, want := range []string{"a", "b", "c"} {
		if !strings.Contains(errs[0].String(), want) {
			t.Errorf("diagnostic %q does not name %q", errs[0], want)
		}
	}
}

// A reducer that can combine two writes is the supported way to fan out,
// and the check must not touch it. Rejecting the append case would break
// every graph that took the documented advice.
func TestValidateContractsAcceptsSeveralWritersOfACombiningChannel(t *testing.T) {
	for _, c := range []Channel{
		{Name: "receipt", Type: TypeArray, Reducer: ReducerAppend},
		{Name: "receipt", Type: TypeInteger, Reducer: ReducerAdd},
	} {
		t.Run(c.Reducer.String(), func(t *testing.T) {
			g := forkGraph(c, writerNode("note_a"), writerNode("note_b"))
			for _, d := range ValidateContracts(g, writesTo("receipt")) {
				if d.Severity == Error {
					t.Errorf("%s fan-out reported an error: %s", c.Reducer, d)
				}
			}
		})
	}
}

// One writer in the step is the ordinary case, and a replace channel is
// exactly what it should use.
func TestValidateContractsAcceptsOneWriterOfAReplaceChannelPerSuperStep(t *testing.T) {
	g := forkGraph(Channel{Name: "receipt", Type: TypeObject}, writerNode("note_a"),
		Node{ID: "other", Kind: KindFunction, Function: &FunctionNode{Fn: "unknown"}})

	for _, d := range ValidateContracts(g, writesTo("receipt")) {
		if d.Severity == Error {
			t.Errorf("a single writer reported an error: %s", d)
		}
	}
}

// A channel nothing declares is already one error per node. Reporting the
// collision on top would say twice that the same undeclared channel is
// wrong, and the second message would be about a reducer that does not
// exist.
func TestValidateContractsDoesNotReportACollisionOnAnUndeclaredChannel(t *testing.T) {
	g := forkGraph(Channel{Name: "declared", Type: TypeObject}, writerNode("note_a"), writerNode("note_b"))

	var msgs []string
	for _, d := range ValidateContracts(g, writesTo("nowhere")) {
		if d.Severity == Error {
			msgs = append(msgs, d.Message)
		}
	}
	if len(msgs) != 2 {
		t.Fatalf("got %d errors, want one per node: %v", len(msgs), msgs)
	}
	for _, m := range msgs {
		if !strings.Contains(m, "does not declare") {
			t.Errorf("error %q is not the undeclared-channel one", m)
		}
	}
}

// The read-side twin of the write validateModelIO rejects. A tool node
// reading a channel the graph does not declare otherwise resolves to the
// zero value, builds an empty permission surface from it, and calls the
// tool on nothing without failing.
func TestValidateRejectsAToolNodeReadingAnUndeclaredChannel(t *testing.T) {
	const def = `
version: v1
name: reads_nowhere
entry: work
state:
  text: string
nodes:
  work: { kind: tool, tool: uppercase, args: { text: missing } }
`
	_, err := Load([]byte(def), nil)
	if err == nil {
		t.Fatal("want a load error for the undeclared channel")
	}
	for _, want := range []string{"work", "text", "missing", "does not declare"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}
}

// The sample corpus is the worked-example set, so a tool node in it
// reading a channel its graph does not declare would ship the silent
// failure as an example. Load rejects one now, and this says so against
// the samples rather than against a graph written for the test.
func TestValidSamplesReadOnlyDeclaredChannelsFromToolNodes(t *testing.T) {
	resolver := dirResolver{root: samplesRoot}

	for _, path := range samplePaths(t, "valid") {
		t.Run(filepath.Base(path), func(t *testing.T) {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading: %v", err)
			}
			g, err := Load(data, resolver)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}

			declared := map[string]bool{}
			for _, c := range g.Channels {
				declared[c.Name] = true
			}
			for _, n := range g.Nodes {
				if n.Tool == nil {
					continue
				}
				for param, channel := range n.Tool.Args {
					if !declared[channel] {
						t.Errorf("node %q reads arg %q from channel %q, which the graph does not declare", n.ID, param, channel)
					}
				}
			}
		})
	}
}
