package engine

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// The sample workflows are the integration test for the whole load path:
// parsing, subgraph inlining, and validation together, over definitions
// written the way a user would write them rather than trimmed to the case
// under test. Unit tests each poke at one rule, and a definition that
// satisfies every rule at once is a different thing to get right.
//
// They double as the worked examples, so they are written to be read.

const samplesRoot = "testdata/workflows"

// dirResolver resolves a subgraph source relative to the workflows root,
// which is how a real installation would resolve one relative to the
// agents directory.
type dirResolver struct{ root string }

func (d dirResolver) Resolve(source string) (*Graph, error) {
	data, err := os.ReadFile(filepath.Join(d.root, source))
	if err != nil {
		return nil, err
	}
	// parse, not Load: a subgraph is inlined into its parent and validated
	// there, so it need not stand alone as a runnable graph. A chainable
	// one does not, since its exits declare labels it has no edges for.
	return parse(data)
}

func samplePaths(t *testing.T, dir string) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(samplesRoot, dir, "*.yaml"))
	if err != nil {
		t.Fatalf("globbing %s: %v", dir, err)
	}
	if len(paths) == 0 {
		t.Fatalf("no samples found in %s", dir)
	}
	return paths
}

func TestValidSamplesLoad(t *testing.T) {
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

			if g.Name == "" || g.Entry == "" || len(g.Nodes) == 0 {
				t.Fatalf("loaded an empty-looking graph: %+v", g)
			}
			// Inlining runs inside Load, so nothing should survive as a
			// subgraph even in the samples that use them.
			for _, n := range g.Nodes {
				if n.Kind == KindSubgraph {
					t.Errorf("node %q is still a subgraph after loading", n.ID)
				}
				if n.Kind == KindInvalid {
					t.Errorf("node %q has no kind", n.ID)
				}
			}
		})
	}
}

// Loading twice must produce the same graph. A definition whose meaning
// depends on Go's map iteration order would be a graph that runs
// differently on different days.
func TestValidSamplesLoadDeterministically(t *testing.T) {
	resolver := dirResolver{root: samplesRoot}

	for _, path := range samplePaths(t, "valid") {
		t.Run(filepath.Base(path), func(t *testing.T) {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading: %v", err)
			}

			first, err := Load(data, resolver)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			for i := 0; i < 5; i++ {
				again, err := Load(data, resolver)
				if err != nil {
					t.Fatalf("Load: %v", err)
				}
				if len(again.Nodes) != len(first.Nodes) {
					t.Fatalf("node count changed between loads: %d then %d", len(first.Nodes), len(again.Nodes))
				}
				for j := range first.Nodes {
					if again.Nodes[j].ID != first.Nodes[j].ID {
						t.Fatalf("node order changed at %d: %q then %q", j, first.Nodes[j].ID, again.Nodes[j].ID)
					}
				}
				if again.Entry != first.Entry {
					t.Fatalf("entry changed: %q then %q", first.Entry, again.Entry)
				}
			}
		})
	}
}

// Every sample should exercise something. A set where nine of ten are
// straight chains would not be worth running.
func TestValidSamplesCoverEveryNodeKind(t *testing.T) {
	resolver := dirResolver{root: samplesRoot}

	seen := map[NodeKind]int{}
	var (
		withFanOut    int
		withCycle     int
		withErrorEdge int
		withSubgraph  int
		withRetention int
	)

	for _, path := range samplePaths(t, "valid") {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}

		// Count subgraph use before inlining removes the evidence.
		raw, err := parse(data)
		if err != nil {
			t.Fatalf("parsing %s: %v", path, err)
		}
		for _, n := range raw.Nodes {
			if n.Kind == KindSubgraph {
				withSubgraph++
				break
			}
		}

		g, err := Load(data, resolver)
		if err != nil {
			t.Fatalf("loading %s: %v", path, err)
		}

		for _, n := range g.Nodes {
			seen[n.Kind]++
		}

		targets := map[string]bool{}
		for _, e := range g.Edges {
			if e.FansOut() {
				withFanOut++
			}
			if _, ok := e.Routes[ErrorRoute]; ok {
				withErrorEdge++
			}
			for _, list := range e.Routes {
				for _, t := range list {
					targets[t] = true
				}
			}
		}
		// A cycle shows up as an edge leading back to something already
		// upstream, which for these samples means a node that routes to an
		// earlier one.
		for _, e := range g.Edges {
			for _, list := range e.Routes {
				for _, target := range list {
					if target == e.From {
						withCycle++
					}
				}
			}
		}
		if g.Retention != DefaultRetention() {
			withRetention++
		}
	}

	// Every runtime kind appears somewhere in the set.
	for _, kind := range []NodeKind{KindFunction, KindTool, KindModel, KindAgent, KindHuman} {
		if seen[kind] == 0 {
			t.Errorf("no sample uses a %s node", kind)
		}
	}
	if withSubgraph == 0 {
		t.Error("no sample composes a subgraph")
	}
	if withFanOut == 0 {
		t.Error("no sample fans out, so the parallel super-step is untested")
	}
	if withErrorEdge == 0 {
		t.Error("no sample wires an error route")
	}
}

// Every model node in every valid sample has to say where its output goes
// and what it reads, and both have to name channels the graph declares.
//
// Validate enforces this, so this walks the corpus rather than a single
// definition: nine model nodes across four samples once named a channel
// their graph did not declare, and every one of them parsed and validated
// cleanly before dying at State.Merge partway through the first run, with
// the model call already paid for. Loading is what catches that now, and
// this is what notices if it stops.
func TestValidSamplesDeclareTheirModelIO(t *testing.T) {
	resolver := dirResolver{root: samplesRoot}

	var checked int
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
				if n.Kind != KindModel {
					continue
				}
				checked++
				// nil rather than empty, which is the test validate.go
				// makes on the same node. An absent outputs parses to a
				// nil map and an empty one does not, and that difference
				// is how an author says a node stores nothing on purpose.
				// Reading the length instead collapses the two and fails
				// every route-only node written in the documented style,
				// which house-style.yaml grade node exists in the corpus
				// to catch.
				if n.Model.OutputSchema != nil && n.Model.Outputs == nil {
					t.Errorf("node %q declares an output_schema with nowhere to put what it produces", n.ID)
				}
				props, _ := n.Model.OutputSchema["properties"].(map[string]any)
				for _, prop := range sortedMapKeys(n.Model.Outputs) {
					channel := n.Model.Outputs[prop]
					if !declared[channel] {
						t.Errorf("node %q writes %q to channel %q, which the graph does not declare", n.ID, prop, channel)
					}
					if _, ok := props[prop]; !ok {
						t.Errorf("node %q writes property %q, which its output_schema does not declare", n.ID, prop)
					}
				}
				for _, name := range sortedMapKeys(n.Model.Inputs) {
					if channel := n.Model.Inputs[name]; !declared[channel] {
						t.Errorf("node %q reads %q from channel %q, which the graph does not declare", n.ID, name, channel)
					}
				}
			}
		})
	}
	if checked == 0 {
		t.Fatal("walked no model nodes, so this proves nothing")
	}
}

// Every model node in a valid sample that can take more than one route has
// to offer a schema property whose enum is exactly those routes, since that
// property is where models.Runner reads the label out of.
//
// Validate enforces this, so this walks the corpus for the reason the model
// IO walk does: three nodes across two samples once declared routes no enum
// offered, and every one of them loaded clean and then failed on its first
// entry with the model call already paid for. What this asserts is that the
// corpus stays clean, not that the rule is right, which validate_test.go
// pins on its own.
//
// The route-only count is here for a second reason. The corpus is what
// keeps the outputs check in TestValidSamplesDeclareTheirModelIO honest,
// and a corpus holding no outputs: {} at all would let that check drift
// back to reading a length without anything noticing.
func TestValidSamplesOfferAnEnumForEveryRoute(t *testing.T) {
	resolver := dirResolver{root: samplesRoot}

	var routing, routeOnly int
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

			for _, n := range g.Nodes {
				if n.Kind != KindModel {
					continue
				}
				if n.Model.OutputSchema != nil && n.Model.Outputs != nil && len(n.Model.Outputs) == 0 {
					routeOnly++
				}
				if len(n.Routes) <= 1 {
					continue
				}
				routing++
				if n.Model.OutputSchema == nil {
					t.Errorf("node %q can take routes %v and declares no output_schema to pick one from", n.ID, n.Routes)
					continue
				}
				if got := routePropertyNames(n.Model.OutputSchema, n.Routes); len(got) != 1 {
					t.Errorf("node %q can take routes %v, and the properties whose enum offers exactly those are %v, want exactly one", n.ID, n.Routes, got)
				}
			}
		})
	}

	if routing == 0 {
		t.Fatal("walked no routing model nodes, so this proves nothing")
	}
	if routeOnly == 0 {
		t.Error("no valid sample has a model node with outputs: {}, so nothing in the corpus exercises the route-only escape hatch")
	}
}

// A sample nobody can run is not much of a sample. Driving each one with
// stub nodes proves the graphs are connected, not merely well formed.
func TestValidSamplesReachATerminalState(t *testing.T) {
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

			// Take the first declared route at every node and approve
			// anything that asks, which walks one path to the end.
			ran := map[string]bool{}
			runner := RunnerFunc(func(ctx context.Context, n *Node, s *State) (Result, error) {
				ran[n.ID] = true
				if len(n.Routes) > 0 {
					return Result{Route: n.Routes[0]}, nil
				}
				return Result{}, nil
			})

			e := &Executor{Graph: g, Runner: runner, Checkpointer: NewMemoryCheckpointer(), MaxSteps: 200}

			final, err := e.Run(context.Background(), "sample")
			if err != nil {
				t.Fatalf("running the sample: %v", err)
			}

			// A graph that parks for a person is a correct outcome, so
			// approving once and continuing is part of the walk. A review
			// step that can send work back offers more than one route, and
			// taking the first keeps this walking the happy path.
			for range 8 {
				if final.Status != StatusAwaitingApproval {
					break
				}
				route := ""
				if n, ok := g.Node(final.Node); ok && len(n.Routes) > 0 {
					route = n.Routes[0]
				}
				if _, err := e.Approve(context.Background(), "sample", final.Seq, route, nil); err != nil {
					t.Fatalf("Approve at %q: %v", final.Node, err)
				}
				final, err = e.Run(context.Background(), "sample")
				if err != nil {
					t.Fatalf("resuming after approval: %v", err)
				}
			}

			if !final.Status.Terminal() {
				t.Fatalf("run ended as %v at %q, want a terminal state", final.Status, final.Node)
			}
			if final.Status != StatusSucceeded {
				t.Errorf("status = %v, want succeeded on the happy path", final.Status)
			}

			// Nothing failed, so no rollback, alert, or other cleanup step
			// should have run. Reaching a terminal state on its own does not
			// catch this, because a cleanup step is usually the last node on
			// its branch and the run still ends as succeeded.
			for _, id := range cleanupOnly(g) {
				if ran[id] {
					t.Errorf("%q is only reachable by an error route but ran on the happy path", id)
				}
			}
		})
	}
}

// cleanupOnly returns the nodes every inbound route to which is an error
// route, which are the ones a run that went well must never enter.
func cleanupOnly(g *Graph) []string {
	inbound := map[string]int{}
	viaError := map[string]int{}
	for _, e := range g.Edges {
		for label, targets := range e.Routes {
			for _, t := range targets {
				inbound[t]++
				if label == ErrorRoute {
					viaError[t]++
				}
			}
		}
	}

	var out []string
	for _, n := range g.Nodes {
		if inbound[n.ID] > 0 && inbound[n.ID] == viaError[n.ID] {
			out = append(out, n.ID)
		}
	}
	sort.Strings(out)
	return out
}

// Each invalid sample names the message it should produce in a comment, so
// the file and the test cannot drift apart.
var invalidSampleErrors = map[string]string{
	"entry-not-a-node.yaml":      `entry node "kickoff" does not exist`,
	"parallel-agents.yaml":       "one super-step",
	"route-without-edge.yaml":    "which has no edge",
	"reducer-type-mismatch.yaml": "append reducer but is a string",
	"field-on-wrong-kind.yaml":   "is not valid on a function node",
	"unreachable-node.yaml":      "is unreachable",
	"human-fork.yaml":            "parks before those can run",
	"missing-join.yaml":          "must declare join",
}

func TestInvalidSamplesAreRejected(t *testing.T) {
	resolver := dirResolver{root: samplesRoot}
	paths := samplePaths(t, "invalid")

	if len(paths) != len(invalidSampleErrors) {
		t.Fatalf("found %d invalid samples but %d expected messages, so one was added without an expectation",
			len(paths), len(invalidSampleErrors))
	}

	for _, path := range paths {
		name := filepath.Base(path)
		t.Run(name, func(t *testing.T) {
			want, ok := invalidSampleErrors[name]
			if !ok {
				t.Fatalf("no expected message recorded for %s", name)
			}

			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading: %v", err)
			}

			_, err = Load(data, resolver)
			if err == nil {
				t.Fatal("this sample is supposed to be rejected and loaded cleanly")
			}
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("error = %q\nwant it to contain %q", err, want)
			}
		})
	}
}

// The message a user sees has to name the thing they got wrong, or the
// sample set is testing that we fail rather than that we explain.
func TestInvalidSamplesNameWhatIsWrong(t *testing.T) {
	resolver := dirResolver{root: samplesRoot}

	offenders := map[string][]string{
		"entry-not-a-node.yaml":      {"kickoff"},
		"parallel-agents.yaml":       {"research_market", "research_tech"},
		"route-without-edge.yaml":    {"urgent", "urgnet"},
		"reducer-type-mismatch.yaml": {"notes", "approved"},
		"field-on-wrong-kind.yaml":   {"budget", "summarize"},
		"unreachable-node.yaml":      {"reviewer", "page"},
		"missing-join.yaml":          {"compose"},
	}

	for name, wants := range offenders {
		t.Run(name, func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join(samplesRoot, "invalid", name))
			if err != nil {
				t.Fatalf("reading: %v", err)
			}
			_, err = Load(data, resolver)
			if err == nil {
				t.Fatal("expected a rejection")
			}
			for _, want := range wants {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error should name %q, got:\n%s", want, err)
				}
			}
		})
	}
}

// A subgraph source that is not there should say which file is missing,
// since a typo in a path is the likeliest way to hit this.
func TestSampleWithAMissingSubgraphReportsThePath(t *testing.T) {
	const def = `
version: v1
name: broken-source
entry: check
nodes:
  check: { kind: subgraph, source: subgraphs/not-here.yaml }
`
	_, err := Load([]byte(def), dirResolver{root: samplesRoot})
	if err == nil {
		t.Fatal("a missing subgraph file should be reported")
	}
	if !strings.Contains(err.Error(), "not-here.yaml") {
		t.Errorf("error should name the missing file, got: %v", err)
	}
	if !errors.Is(err, os.ErrNotExist) {
		t.Logf("note: error does not wrap os.ErrNotExist, which would let callers distinguish a typo from a parse failure: %v", err)
	}
}
