package engine

import (
	"context"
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
// one channel absolutely and on every call, which is the shape a tool
// has: a fixed channel known before the call, written whatever the
// arguments say.
func writesTo(channel string) *contractRunner {
	return writesKindTo(channel, WriteAbsolute)
}

// writesKindTo is writesTo for the cases where the kind of write is the
// thing under test. An absolute value and a delta are not interchangeable:
// add accumulates, so only a delta belongs in an add channel, while
// append collects whatever it is handed.
func writesKindTo(channel string, kind WriteKind) *contractRunner {
	declared := map[string]map[string]WriteKind{"writer": {channel: kind}}
	return &contractRunner{
		args:   map[string][]string{"writer": nil},
		writes: declared,
		always: declared,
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
// every graph that took the documented advice, and warning about it would
// leave that advice reading as something to apologise for, so the pass
// says nothing at all rather than merely not failing.
func TestValidateContractsAcceptsSeveralWritersOfACombiningChannel(t *testing.T) {
	// Each reducer takes the kind of write it can actually hold. append
	// collects whatever it is handed, so an absolute value is right there.
	// add accumulates, so a writer aimed at it declares a delta, and an
	// absolute value is its own error whatever the number of writers.
	for _, c := range []struct {
		channel Channel
		kind    WriteKind
	}{
		{Channel{Name: "receipt", Type: TypeArray, Reducer: ReducerAppend}, WriteAbsolute},
		{Channel{Name: "receipt", Type: TypeInteger, Reducer: ReducerAdd}, WriteDelta},
	} {
		t.Run(c.channel.Reducer.String(), func(t *testing.T) {
			g := forkGraph(c.channel, writerNode("note_a"), writerNode("note_b"))
			for _, d := range ValidateContracts(g, writesKindTo("receipt", c.kind)) {
				if strings.Contains(d.Message, "receipt") {
					t.Errorf("%s fan-out reported %s", c.channel.Reducer, d)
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

// joinSequencedGraph forks greet into both shouters and routes shout_a
// onward to shout_b, which joins on both. advance holds a wait-mode join
// until every predecessor it names has settled, so shout_b runs a full
// super-step after shout_a in every run.
const joinSequencedGraph = `
version: v1
name: join_sequenced
entry: greet
state:
  result: string
nodes:
  greet:   { kind: function, fn: unknown, routes: [greeted] }
  shout_a: { kind: function, fn: writer,  routes: [ok] }
  shout_b: { kind: function, fn: writer,  join: [greet, shout_a] }
edges:
  greet:
    greeted: [shout_a, shout_b]
  shout_a:
    ok: shout_b
`

// A route naming a wait-mode join does not activate it. It records one
// arrival, and the node waits for the rest, so reading a route's targets
// as one super-step reports a collision on a graph that cannot have one.
func TestValidateContractsAcceptsAWaitJoinTargetOfTheRouteThatNamedIt(t *testing.T) {
	g := mustGraph(t, joinSequencedGraph)

	for _, d := range ValidateContracts(g, writesTo("result")) {
		if d.Severity == Error {
			t.Errorf("a join-sequenced writer reported an error: %s", d)
		}
	}
}

// What the pass above is a claim about: the executor runs this. shout_b
// observes shout_a's write, which it could only do from a later
// super-step, since the nodes of one step all see the state as it stood
// when the step began.
func TestExecuteRunsAWaitJoinTargetAfterTheRouteThatNamedIt(t *testing.T) {
	var seen string
	r := RunnerFunc(func(ctx context.Context, n *Node, s *State) (Result, error) {
		switch n.ID {
		case "greet":
			return Result{Route: "greeted"}, nil
		case "shout_a":
			return Result{Route: "ok", Writes: Writes{"result": "HELLO"}}, nil
		case "shout_b":
			v, _ := s.Get("result")
			seen, _ = v.(string)
			return Result{Writes: Writes{"result": "HELLO, WORLD"}}, nil
		}
		return Result{}, nil
	})

	e, _ := newExec(t, joinSequencedGraph, r)
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if seen != "HELLO" {
		t.Errorf("shout_b observed result %q, want shout_a's write: the two shared a super-step", seen)
	}
	if got, _ := final.State.Get("result"); got != "HELLO, WORLD" {
		t.Errorf("result = %v, want the last writer's value", got)
	}
}

// A wait-mode join names every branch that converges on it, so two
// declared writers of one replace channel in that list are two writes it
// reads one of, and a run that lands them in the same step stops at the
// merge barrier after both have already had their effect.
//
// A warning and not an error, because a join exists precisely so its
// branches can be different lengths. See
// TestValidateContractsWarnsRatherThanErrorsOnAnUnbalancedJoin for the
// graph an error here would wrongly reject.
func TestValidateContractsWarnsOnTwoWritersConvergingOnAWaitJoin(t *testing.T) {
	g := mustGraph(t, joinFanInGraph)

	var found []Diagnostic
	for _, d := range ValidateContracts(g, writesTo("result")) {
		if strings.Contains(d.Message, "result") {
			found = append(found, d)
		}
	}
	if len(found) != 1 {
		t.Fatalf("got %d diagnostics naming the channel, want 1: %v", len(found), found)
	}
	if found[0].Severity != Warning {
		t.Errorf("severity = %s, want warning", found[0].Severity)
	}
	for _, want := range []string{"shout_a", "shout_b", "result", "report"} {
		if !strings.Contains(found[0].String(), want) {
			t.Errorf("diagnostic %q does not name %q", found[0], want)
		}
	}
}

// joinFanInGraph converges two writers on one wait-mode join by way of
// two branches of equal length, which is the arrangement that does land
// them in one super-step.
const joinFanInGraph = `
version: v1
name: join_fan_in
entry: plan
state:
  result: string
nodes:
  plan:    { kind: function, fn: unknown, routes: [go] }
  step_a:  { kind: function, fn: unknown, routes: [next] }
  step_b:  { kind: function, fn: unknown, routes: [next] }
  shout_a: { kind: function, fn: writer,  routes: [ok] }
  shout_b: { kind: function, fn: writer,  routes: [ok] }
  report:  { kind: function, fn: unknown, join: [shout_a, shout_b] }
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

// The graph that decides the severity of the join finding. fast and
// refine both feed tally, and both write the one replace channel, but
// refine sits a step further down its branch, so the two writes never
// meet at a barrier and the run finishes. An error on a wait list would
// reject this, which is the same false positive the route walk had.
func TestValidateContractsWarnsRatherThanErrorsOnAnUnbalancedJoin(t *testing.T) {
	const def = `
version: v1
name: unbalanced
entry: split
state:
  result: string
nodes:
  split:  { kind: function, fn: unknown, routes: [go] }
  fast:   { kind: function, fn: writer,  routes: [done] }
  slow:   { kind: function, fn: unknown, routes: [refine] }
  refine: { kind: function, fn: writer,  routes: [done] }
  tally:  { kind: function, fn: unknown, join: [fast, refine] }
edges:
  split:
    go: [fast, slow]
  fast:
    done: tally
  slow:
    refine: refine
  refine:
    done: tally
`
	g := mustGraph(t, def)
	for _, d := range ValidateContracts(g, writesTo("result")) {
		if d.Severity == Error {
			t.Errorf("an unbalanced join reported an error: %s", d)
		}
	}

	r := RunnerFunc(func(ctx context.Context, n *Node, s *State) (Result, error) {
		switch n.ID {
		case "split":
			return Result{Route: "go"}, nil
		case "fast":
			return Result{Route: "done", Writes: Writes{"result": "fast"}}, nil
		case "slow":
			return Result{Route: "refine"}, nil
		case "refine":
			return Result{Route: "done", Writes: Writes{"result": "refined"}}, nil
		}
		return Result{}, nil
	})
	e, _ := newExec(t, def, r)
	if _, err := e.Run(context.Background(), "t1"); err != nil {
		t.Fatalf("Run: %v, so the two writers do not share a super-step and an error would be wrong", err)
	}
}

// conditionalWriters is the release-checklist shape: two builtins that
// each write "failures" on one of their routes and something else on the
// other. The tables mirror the entries internal/functions registers for
// verify_signatures and changelog_has_entry, which this package cannot
// import.
func conditionalWriters() *contractRunner {
	return &contractRunner{
		args: map[string][]string{"verify_signatures": nil, "changelog_has_entry": nil},
		writes: map[string]map[string]WriteKind{
			"verify_signatures":   {"failures": WriteAbsolute, "checks_passed": WriteDelta},
			"changelog_has_entry": {"failures": WriteAbsolute, "checks_passed": WriteDelta},
		},
	}
}

// Contract.Writes names every channel a node may write on any route it can
// take, which is not a promise that it writes them. Two builtins that
// report failures only when they find some are a collision on the runs
// where both do and nothing at all on the runs where neither does, so the
// pass may point at the shape and may not assert it.
func TestValidateContractsDoesNotErrorOnConditionalWritersInOneSuperStep(t *testing.T) {
	g := forkGraph(Channel{Name: "failures", Type: TypeString},
		functionNode("verify", "verify_signatures", nil),
		functionNode("changelog", "changelog_has_entry", nil))

	var found []Diagnostic
	for _, d := range ValidateContracts(g, conditionalWriters()) {
		if strings.Contains(d.Message, "failures") {
			found = append(found, d)
		}
	}
	if len(found) != 1 {
		t.Fatalf("got %d diagnostics naming the channel, want 1: %v", len(found), found)
	}
	if found[0].Severity != Warning {
		t.Errorf("severity = %s, want warning: neither node promises the write", found[0].Severity)
	}
	for _, want := range []string{"verify", "changelog", "failures"} {
		if !strings.Contains(found[0].String(), want) {
			t.Errorf("diagnostic %q does not name %q", found[0], want)
		}
	}
}
