package engine

import (
	"context"
	"errors"
	"strings"
	"testing"
)

const startGraph = `
version: v1
name: start
entry: a
state:
  topic:  string
  notes:  { type: array, reducer: append }
  score:  { type: integer, reducer: add }
nodes:
  a: { kind: function, fn: step }
`

func TestStartSeedsInitialValuesThroughTheReducers(t *testing.T) {
	e, _ := newExec(t, startGraph, newRunner())

	cp, err := e.Start(context.Background(), "t1", Writes{
		"topic": "release",
		"notes": []any{"first", "second"},
		"score": 2,
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	if cp.Status != StatusRunning {
		t.Errorf("status = %v, want running", cp.Status)
	}
	if len(cp.Next) != 1 || cp.Next[0] != "a" {
		t.Errorf("next = %v, want the entry node", cp.Next)
	}
	if topic, _ := cp.State.Get("topic"); topic != "release" {
		t.Errorf("topic = %#v, want %q", topic, "release")
	}
	// append and add ran, rather than the values being dropped into the
	// map: a nested list would mean the reducer was bypassed.
	notes, _ := cp.State.Get("notes")
	items, _ := notes.([]any)
	if len(items) != 2 || items[0] != "first" || items[1] != "second" {
		t.Errorf("notes = %#v, want the two items appended", notes)
	}
	if score, _ := cp.State.Get("score"); score != 2 {
		t.Errorf("score = %#v, want 2 added to the zero value", score)
	}
}

func TestStartLeavesUnwrittenChannelsAtTheirZeroValue(t *testing.T) {
	e, _ := newExec(t, startGraph, newRunner())

	cp, err := e.Start(context.Background(), "t1", nil)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if topic, ok := cp.State.Get("topic"); !ok || topic != "" {
		t.Errorf("topic = %#v, want the empty string", topic)
	}
	if score, ok := cp.State.Get("score"); !ok || score != 0 {
		t.Errorf("score = %#v, want 0", score)
	}
}

func TestStartRejectsAnUndeclaredChannel(t *testing.T) {
	e, cp := newExec(t, startGraph, newRunner())

	_, err := e.Start(context.Background(), "t1", Writes{"nowhere": "x"})
	if err == nil {
		t.Fatal("want an error for a channel the graph does not declare")
	}
	if !strings.Contains(err.Error(), "nowhere") || !strings.Contains(err.Error(), "does not declare") {
		t.Errorf("error = %v, want it to name the undeclared channel the way a mid-run write does", err)
	}
	if _, err := cp.Latest(context.Background(), "t1"); !errors.Is(err, ErrNoCheckpoint) {
		t.Errorf("a rejected start saved a checkpoint anyway: %v", err)
	}
}

func TestStartRejectsAValueAReducerCannotTake(t *testing.T) {
	e, _ := newExec(t, startGraph, newRunner())

	_, err := e.Start(context.Background(), "t1", Writes{"score": "not a number"})
	if err == nil {
		t.Fatal("want an error: add cannot take a string, the same as it could not mid-run")
	}
	if !strings.Contains(err.Error(), "score") {
		t.Errorf("error = %v, want it to name the channel", err)
	}
}

func TestStartRefusesAThreadThatAlreadyExists(t *testing.T) {
	ctx := context.Background()
	e, _ := newExec(t, startGraph, newRunner())

	if _, err := e.Start(ctx, "t1", Writes{"topic": "first"}); err != nil {
		t.Fatalf("Start: %v", err)
	}

	_, err := e.Start(ctx, "t1", Writes{"topic": "second"})
	if !errors.Is(err, ErrThreadExists) {
		t.Fatalf("second Start error = %v, want ErrThreadExists", err)
	}

	latest, err := e.Checkpointer.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if topic, _ := latest.State.Get("topic"); topic != "first" {
		t.Errorf("topic = %#v, want the first start's value: the second one clobbered it", topic)
	}
}

func TestStartRejectsAMissingEntryNode(t *testing.T) {
	e, _ := newExec(t, startGraph, newRunner())
	e.Graph.Entry = "gone"

	if _, err := e.Start(context.Background(), "t1", nil); err == nil {
		t.Fatal("want an error when the entry node does not exist")
	}
}

func TestStartComposesWithRun(t *testing.T) {
	ctx := context.Background()
	const def = `
version: v1
name: compose
entry: a
state:
  topic: string
  seen:  string
nodes:
  a: { kind: function, fn: step }
`
	var got any
	r := RunnerFunc(func(_ context.Context, n *Node, s *State) (Result, error) {
		got, _ = s.Get("topic")
		return Result{Writes: Writes{"seen": "yes"}}, nil
	})

	e, _ := newExec(t, def, r)
	if _, err := e.Start(ctx, "t1", Writes{"topic": "release"}); err != nil {
		t.Fatalf("Start: %v", err)
	}

	final, err := e.Run(ctx, "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}
	if got != "release" {
		t.Errorf("the entry node saw topic = %#v, want the value Start seeded", got)
	}
	if seen, _ := final.State.Get("seen"); seen != "yes" {
		t.Errorf("seen = %#v: Run did not continue from the checkpoint Start wrote", seen)
	}
}

func TestRunStillStartsAThreadNobodyStarted(t *testing.T) {
	e, _ := newExec(t, startGraph, newRunner())

	final, err := e.Run(context.Background(), "t1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != StatusSucceeded {
		t.Errorf("status = %v, want succeeded: Run must still seed a thread Start never touched", final.Status)
	}
}
