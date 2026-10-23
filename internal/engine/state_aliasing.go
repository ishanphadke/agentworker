package engine

import (
	"context"
	"fmt"
	"sort"
	"testing"
)

// runNodeIsolated hands a node its own copy of the state to read.
//
// A node reports what it changed through Result.Writes, so the state it is
// given is an input and nothing more. The copy is what makes that true by
// construction rather than by convention: a node that sorts a slice in
// place is sorting its own copy, and cannot reach the values its siblings
// in the same super-step are reading or the checkpoint already saved.
//
// That containment is also what makes a mutation silent, since the change
// simply goes nowhere and the node's author is never told the write they
// meant to make did not happen. runAttempt is the other half.
func (e *Executor) runNodeIsolated(ctx context.Context, n *Node, s *State, attempts map[string]int, failures map[string]Failure, answer *Answer) (Result, error) {
	return e.runNode(ctx, n, s.Clone(), attempts, failures, answer)
}

// runAttempt hands the node the state for one attempt and reports a node
// that changed it instead of returning Writes.
//
// It sits inside runNode's retry loop rather than around it because a
// retry does not read the object the attempt before it read: the first
// attempt is handed the copy runNodeIsolated made, and every retry a
// fresh copy of the snapshot taken before any of them ran. Wrapping the
// loop would inspect the first of those and watch it while the node ran
// against the others, so a node whose mutation lives in its error path,
// which fails cleanly and then changes what it was handed on the way out
// of the retry, would go unreported. That was agentworker-pgq, and the
// answer is to look at whatever object this attempt was actually given.
func (e *Executor) runAttempt(ctx context.Context, n *Node, given *State, answer *Answer) (Result, error) {
	if !detectMutation {
		return e.dispatch(ctx, n, given, answer)
	}

	before := render(given)
	res, err := e.dispatch(ctx, n, given, answer)
	after := render(given)
	if name, ok := changed(before, after); ok {
		panic(fmt.Sprintf(
			"node %q mutated the state it was handed rather than returning Writes: channel %q went from %s to %s. "+
				"Every node in a super-step reads its own copy of the state as it stood when the step began, and the engine "+
				"discards that copy, so the change reaches nothing. Return it in Result.Writes instead.",
			n.ID, name, describe(before[name]), describe(after[name])))
	}
	return res, err
}

// detectMutation gates the check, and is on under go test and off
// otherwise.
//
// The precedent is redux-immutable-state-invariant, which deep freezes
// state in development, throws the moment a reducer mutates it, and costs
// production nothing. The reasoning carries over. The copy above already
// protects the run, so the only job left is telling whoever wrote the
// node, and they are reachable through the test binary. Failing a live run
// over a mutation the copy has already contained would spend a graph's
// model calls to report something that did no harm.
//
// It panics rather than returning an error because a Runner mutating its
// input breaks a contract the Runner interface states in words, which is a
// bug in the node and not a condition the graph can route around. An error
// would take the node's error route, which is exactly the silence the
// check exists to break.
var detectMutation = testing.Testing()

// render renders each channel to a string.
//
// A string is what makes the comparison independent of the copy. Comparing
// the state to the original it was copied from would answer the question
// only as far as Clone reaches, since anything the copy left shared would
// have both sides looking at one mutated value and agreeing. Clone now
// reaches everything, so the two would agree today, and a rendering costs
// a string per channel under go test: cheap enough that the check need
// not rest on the thing it exists to check.
func render(s *State) map[string]string {
	out := make(map[string]string, len(s.values))
	for name, v := range s.values {
		out[name] = fmt.Sprintf("%#v", v)
	}
	return out
}

// changed names the first channel whose rendering differs, sorted so a
// node that touched several is always reported the same way.
func changed(before, after map[string]string) (string, bool) {
	names := make([]string, 0, len(before)+len(after))
	for name := range before {
		names = append(names, name)
	}
	for name := range after {
		if _, known := before[name]; !known {
			names = append(names, name)
		}
	}
	sort.Strings(names)

	for _, name := range names {
		if before[name] != after[name] {
			return name, true
		}
	}
	return "", false
}

// describe names the absence of a channel, which a node calling Merge on
// the state it was handed can produce alongside an ordinary change.
func describe(rendered string) string {
	if rendered == "" {
		return "absent"
	}
	return rendered
}
