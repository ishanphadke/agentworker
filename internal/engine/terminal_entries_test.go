package engine

import (
	"context"
	"errors"
	"testing"
)

const loopDef = `
version: v1
name: loop_end
entry: loop
nodes:
  loop: { kind: tool, tool: web_fetch }
`

// A terminal checkpoint has no Next, so it names no entry in progress,
// even when the run ended partway through an agent loop whose entry the
// checkpoint before it carried. The tests below end a loop both ways a
// run can end there: the loop failing, and the run being cancelled.
func TestFailedCheckpointNamesNoEntryInProgress(t *testing.T) {
	runs := 0
	r := RunnerFunc(func(ctx context.Context, n *Node, _ *State) (Result, error) {
		runs++
		if runs == 1 {
			return Result{More: true}, nil
		}
		return Result{}, errors.New("the loop failed")
	})
	e, cp := newExec(t, loopDef, r)
	if _, err := e.Run(context.Background(), "t1"); err == nil {
		t.Fatal("the loop failed with no error route, so the run should have")
	}
	all, err := cp.List(context.Background(), "t1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(all[len(all)-2].Entries) == 0 {
		t.Fatalf("the mid-loop checkpoint carries no entry: the case under test")
	}
	if last := all[len(all)-1]; last.Status != StatusFailed || last.Entries != nil {
		t.Errorf("failed checkpoint %v carries entries %v, want none", last.Status, last.Entries)
	}
}

func TestCancelledCheckpointNamesNoEntryInProgress(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runs := 0
	r := RunnerFunc(func(ctx context.Context, n *Node, _ *State) (Result, error) {
		runs++
		if runs == 1 {
			return Result{More: true}, nil
		}
		cancel()
		return Result{More: true}, nil
	})
	e, cp := newExec(t, loopDef, r)
	final, _ := e.Run(ctx, "t1")
	if final == nil || final.Status != StatusCancelled {
		t.Fatalf("Run ended %+v, want cancelled", final)
	}
	all, err := cp.List(context.Background(), "t1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(all[len(all)-2].Entries) == 0 {
		t.Fatalf("the mid-loop checkpoint carries no entry: the case under test")
	}
	if last := all[len(all)-1]; last.Entries != nil {
		t.Errorf("cancelled checkpoint carries entries %v, want none", last.Entries)
	}
}
