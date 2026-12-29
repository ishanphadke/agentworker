package tools

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
)

type spyNotebook struct {
	notes []Note
	err   error
}

func (s *spyNotebook) SaveNote(_ context.Context, n Note) error {
	s.notes = append(s.notes, n)
	return s.err
}

// booking is a tool whose call must not be made twice, recording what the
// notebook held when it was made.
func booking(nb *spyNotebook, seen *[]int) Tool {
	return Tool{
		Name: "uppercase", Channels: []string{"result"},
		Surface: func(args map[string]any) string { return args["text"].(string) },
		Handler: func(context.Context, map[string]any) (engine.Writes, error) {
			*seen = append(*seen, len(nb.notes))
			return engine.Writes{"result": "booked"}, nil
		},
	}
}

// The note is there before the call is, on the allowed path and on the one
// a person approved, and it names the checkpoint the call's result will be
// in: the one saved next.
func TestACallIsNotedBeforeItIsMade(t *testing.T) {
	for name, allow := range map[string][]string{"allowed": {"uppercase"}, "approved": nil} {
		t.Run(name, func(t *testing.T) {
			nb, seen := &spyNotebook{}, []int{}
			reg := NewRegistry()
			mustRegister(t, reg, booking(nb, &seen))
			tr, err := NewToolRunner(reg, mustRuleSet(t, nil, nil, allow), &spyRecorder{})
			if err != nil {
				t.Fatal(err)
			}
			e, cp := newExecutor(t, uppercaseGraph, tr)
			seedText(t, cp, "t1", "table for two")
			ctx := WithNotebook(context.Background(), nb)
			latest, err := e.Run(ctx, "t1")
			if err != nil {
				t.Fatal(err)
			}
			if allow == nil {
				if len(nb.notes) != 0 {
					t.Fatalf("a call nobody has approved was noted as if it were being made: %+v", nb.notes)
				}
				if latest, err = e.Approve(ctx, "t1", latest.Seq, "approve", nil); err != nil {
					t.Fatal(err)
				}
				if latest, err = e.Run(ctx, "t1"); err != nil {
					t.Fatal(err)
				}
			}
			if len(seen) != 1 || seen[0] != 1 {
				t.Fatalf("the call saw %v notes, want one already saved", seen)
			}
			n := nb.notes[0]
			if n.Thread != "t1" || n.Node != "work" || n.Tool != "uppercase" || n.Surface != "table for two" {
				t.Errorf("note = %+v", n)
			}
			// Settled by a checkpoint that exists and carries the result.
			saved, err := cp.Get(context.Background(), "t1", n.Step)
			if err != nil {
				t.Fatalf("the note names checkpoint %d, which was never saved: %v", n.Step, err)
			}
			if v, _ := saved.State.Get("result"); v != "booked" {
				t.Errorf("checkpoint %d holds result %v, want the call's", n.Step, v)
			}
		})
	}
}

// A call that cannot be noted is not made, and one that is safe to repeat
// needs no note.
func TestAnUnnotedCallIsNotMadeUnlessRepeatable(t *testing.T) {
	for _, repeatable := range []bool{false, true} {
		nb, seen := &spyNotebook{err: errors.New("disk full")}, []int{}
		tool := booking(nb, &seen)
		tool.Repeatable = repeatable
		reg := NewRegistry()
		mustRegister(t, reg, tool)
		tr, err := NewToolRunner(reg, mustRuleSet(t, nil, nil, []string{"uppercase"}), &spyRecorder{})
		if err != nil {
			t.Fatal(err)
		}
		e, cp := newExecutor(t, uppercaseGraph, tr)
		seedText(t, cp, "t1", "x")
		_, err = e.Run(WithNotebook(context.Background(), nb), "t1")
		if repeatable && (err != nil || len(seen) != 1 || len(nb.notes) != 0) {
			t.Errorf("repeatable: err %v, %d calls, %d notes, want the call and no note", err, len(seen), len(nb.notes))
		}
		if !repeatable && (err == nil || !strings.Contains(err.Error(), "disk full") || len(seen) != 0) {
			t.Errorf("not repeatable: err %v, %d calls, want none", err, len(seen))
		}
	}
}
