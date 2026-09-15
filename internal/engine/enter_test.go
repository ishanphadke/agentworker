package engine

import (
	"context"
	"reflect"
	"testing"
)

// entry is one call to Executor.Enter, rendered as "node<-route" so a
// test reads as the path the run took.
func entries(t *testing.T) (*[]string, func(node, route string)) {
	t.Helper()
	var seen []string
	return &seen, func(node, route string) {
		seen = append(seen, node+"<-"+route)
	}
}

// Every node the run reaches is announced once, before it runs, with
// the route that reached it. The first node of a run has none.
func TestEnterNamesEachNodeAndTheRouteThatReachedIt(t *testing.T) {
	seen, enter := entries(t)
	e, _ := newExec(t, linearGraph, newRunner().
		on("a", scripted{res: Result{Route: "next"}}).
		on("b", scripted{res: Result{Route: "next"}}))
	e.Enter = enter

	if _, err := e.Start(context.Background(), "t1", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Run(context.Background(), "t1"); err != nil {
		t.Fatal(err)
	}

	want := []string{"a<-", "b<-next", "c<-next"}
	if !reflect.DeepEqual(*seen, want) {
		t.Errorf("entered %v, want %v", *seen, want)
	}
}

// The announcement comes before the node runs, which is what lets a
// watcher attribute the output that follows to the node that produced
// it. Nodes in one super-step run in order, so the announcement of the
// second does not precede the first node's work.
func TestEnterComesBeforeTheNodeRuns(t *testing.T) {
	var order []string
	e, _ := newExec(t, linearGraph, runnerFunc(func(ctx context.Context, n *Node, s *State) (Result, error) {
		order = append(order, "ran "+n.ID)
		return Result{Route: "next"}, nil
	}))
	e.Enter = func(node, route string) { order = append(order, "entered "+node) }

	if _, err := e.Start(context.Background(), "t1", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Run(context.Background(), "t1"); err != nil {
		t.Fatal(err)
	}

	want := []string{"entered a", "ran a", "entered b", "ran b", "entered c", "ran c"}
	if !reflect.DeepEqual(order, want) {
		t.Errorf("order = %v, want %v", order, want)
	}
}

// A node that says it has more to do is the same node still running,
// not a transition, so it is announced once rather than once a
// super-step. Without that an agent loop would announce its node on
// every turn.
func TestANodeThatContinuesIsEnteredOnce(t *testing.T) {
	seen, enter := entries(t)
	e, _ := newExec(t, linearGraph, newRunner().
		on("a", scripted{res: Result{More: true}}, scripted{res: Result{More: true}}, scripted{res: Result{Route: "next"}}).
		on("b", scripted{res: Result{Route: "next"}}))
	e.Enter = enter

	if _, err := e.Start(context.Background(), "t1", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Run(context.Background(), "t1"); err != nil {
		t.Fatal(err)
	}

	want := []string{"a<-", "b<-next", "c<-next"}
	if !reflect.DeepEqual(*seen, want) {
		t.Errorf("entered %v, want %v: a ran three times and is one node still running", *seen, want)
	}
}

// A wait-mode join is reached by every predecessor its list names, so
// no single route led to it and it is announced with none. The two
// branches each carry their own route.
func TestAJoinIsEnteredWithNoRoute(t *testing.T) {
	seen, enter := entries(t)
	e, _ := newExec(t, joinFanInGraph, runnerFunc(func(ctx context.Context, n *Node, s *State) (Result, error) {
		switch n.ID {
		case "plan":
			return Result{Route: "go"}, nil
		case "step_a", "step_b":
			return Result{Route: "next"}, nil
		case "shout_a", "shout_b":
			return Result{Route: "ok"}, nil
		}
		return Result{}, nil
	}))
	e.Enter = enter

	if _, err := e.Start(context.Background(), "t1", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Run(context.Background(), "t1"); err != nil {
		t.Fatal(err)
	}

	want := []string{
		"plan<-",
		"step_a<-go", "step_b<-go",
		"shout_a<-next", "shout_b<-next",
		"report<-",
	}
	if !reflect.DeepEqual(*seen, want) {
		t.Errorf("entered %v, want %v", *seen, want)
	}
}

// A run picked up after a person answered is announced from where it
// was picked up, with no route. The transition that produced that
// frontier was Approve's, in a process this run may not have been part
// of, so it is not this run's to report.
func TestAnApprovedRunEntersItsFrontierWithNoRoute(t *testing.T) {
	const def = `
version: v1
name: approve_then_go
entry: ask
nodes:
  ask:  { kind: human, prompt: Ship it? , routes: [ok] }
  work: { kind: function, fn: unknown, routes: [next] }
  done: { kind: function, fn: unknown }
edges:
  ask:
    ok: work
  work:
    next: done
`
	seen, enter := entries(t)
	e, _ := newExec(t, def, newRunner().on("work", scripted{res: Result{Route: "next"}}))
	e.Enter = enter
	ctx := context.Background()

	parked, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if parked.Status != StatusAwaitingApproval {
		t.Fatalf("status = %s, want awaiting_approval", parked.Status)
	}
	// A human node is parked on rather than run, so nothing was entered.
	if len(*seen) != 0 {
		t.Errorf("entered %v before anything ran", *seen)
	}

	if _, err := e.Approve(ctx, "t1", parked.Seq, "ok", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Run(ctx, "t1"); err != nil {
		t.Fatal(err)
	}

	want := []string{"work<-", "done<-next"}
	if !reflect.DeepEqual(*seen, want) {
		t.Errorf("entered %v, want %v", *seen, want)
	}
}

// Nil is every run before anything watched one, and it runs unchanged.
func TestARunWithNoWatcherIsUnchanged(t *testing.T) {
	e, _ := newExec(t, linearGraph, newRunner().
		on("a", scripted{res: Result{Route: "next"}}).
		on("b", scripted{res: Result{Route: "next"}}))
	if _, err := e.Start(context.Background(), "t1", nil); err != nil {
		t.Fatal(err)
	}
	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatal(err)
	}
	if final.Status != StatusSucceeded {
		t.Errorf("status = %s, want succeeded", final.Status)
	}
}

// runnerFunc is a Runner that is one function.
type runnerFunc func(ctx context.Context, n *Node, s *State) (Result, error)

func (f runnerFunc) Run(ctx context.Context, n *Node, s *State) (Result, error) {
	return f(ctx, n, s)
}
