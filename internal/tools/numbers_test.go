package tools

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
)

// surfaceRecorder keeps every span it is handed. It skips the validation
// spyRecorder applies, because these calls are dispatched straight at a
// ToolRunner rather than from inside a run, so nothing has put a thread id
// in the context for the span's session.
type surfaceRecorder struct{ spans []observability.Span }

func (r *surfaceRecorder) Record(_ context.Context, span observability.Span) (observability.Span, error) {
	r.spans = append(r.spans, span)
	return span, nil
}

// meterNode is a tool node reading one numeric channel, which is the
// shape every claim in this file is about: a number goes from state to a
// tool, and the tool's Surface is what a permission rule matches.
var meterNode = &engine.Node{
	ID:   "charge",
	Kind: engine.KindTool,
	Tool: &engine.ToolNode{Tool: "meter", Args: map[string]string{"amount": "amount"}},
}

// meterRegistry holds a tool whose Surface prints its argument with %v,
// the way internal/tools' own sample tools do. %v is the reason the type
// carrying a number is not a private detail: it prints float64(1e18) as
// 1e+18 and int64(1e18) as 1000000000000000000.
func meterRegistry(t *testing.T) *Registry {
	t.Helper()
	reg := NewRegistry()
	if err := reg.Register(Tool{
		Name:     "meter",
		Channels: []string{"charged"},
		Surface:  func(args map[string]any) string { return fmt.Sprintf("%v", args["amount"]) },
		Handler: func(context.Context, map[string]any) (engine.Writes, error) {
			return engine.Writes{"charged": true}, nil
		},
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	return reg
}

// numberState returns state holding one value in the channel meterNode
// reads, built the way the executor builds it.
func numberState(t *testing.T, v any) *engine.State {
	t.Helper()
	channels := []engine.Channel{{Name: "amount", Type: engine.TypeNumber}}
	s := engine.NewState(channels)
	if err := s.Merge(channels, map[string]engine.Writes{"seed": {"amount": v}}); err != nil {
		t.Fatalf("seeding state: %v", err)
	}
	return s
}

// checkpointRoundTrip pushes state through a real checkpoint store and
// reads it back, which is the only way to get the values a resumed run
// actually holds.
func checkpointRoundTrip(t *testing.T, s *engine.State) *engine.State {
	t.Helper()
	cp, err := engine.OpenSQLite(":memory:")
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	t.Cleanup(func() { cp.Close() })

	ctx := context.Background()
	if _, err := cp.Save(ctx, &engine.Checkpoint{ThreadID: "t1", Node: "charge", State: s.Clone()}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	loaded, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	return loaded.State
}

// meterOutcome runs the node against one state and reports the permission
// outcome as a person would see it: the verdict, and the surface it was
// reached on.
func meterOutcome(t *testing.T, rules permissions.RuleSet, s *engine.State) string {
	t.Helper()
	rec := &surfaceRecorder{}
	tr, err := NewToolRunner(meterRegistry(t), rules, rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}

	res, err := tr.Run(context.Background(), meterNode, s)
	var denied *DeniedError
	switch {
	case errors.As(err, &denied):
		return "deny " + denied.Surface
	case err != nil:
		t.Fatalf("Run: %v", err)
		return ""
	case res.Park:
		return "ask " + res.ParkSurface
	}
	if len(rec.spans) != 1 {
		t.Fatalf("an allowed call recorded %d spans, want one", len(rec.spans))
	}
	return "allow " + rec.spans[0].Surface
}

// The first of the two regressions the decode-only attempt at this bug
// introduced, written as the test that would have caught it.
//
// Permission rules match the Surface string and nothing else, so whatever
// prints a number into a surface decides what a rule matches. A run
// carrying 1e18 through a checkpoint changed the Go type of that channel,
// %v printed the two types differently, and a call a person had denied
// came back allowed on the resumed run. Nothing about that is visible in
// a test that stays in one process.
//
// The value is stored as 1000000000000000000 whichever type held it, so
// the rule below is the one a person would have written after seeing the
// call once.
func TestPermissionVerdictIsTheSameBeforeAndAfterACheckpoint(t *testing.T) {
	rules := mustRuleSet(t, []string{"meter(1000000000000000000)"}, nil, []string{"meter"})

	live := numberState(t, 1e18)
	resumed := checkpointRoundTrip(t, live)

	before := meterOutcome(t, rules, live)
	after := meterOutcome(t, rules, resumed)
	if before != after {
		t.Errorf("the same call is %q live and %q after a resume, so a checkpoint changed what a person's rule decides", before, after)
	}
	if want := "deny 1000000000000000000"; before != want {
		t.Errorf("the call is %q, want %q: the deny rule names the number as it is stored", before, want)
	}

	// If the round trip stopped changing the Go type the channel is
	// carried in, the comparison above would pass without measuring
	// anything.
	liveValue, _ := live.Get("amount")
	resumedValue, _ := resumed.Get("amount")
	if _, isFloat := liveValue.(float64); !isFloat {
		t.Fatalf("the live value is %T, want the float64 a number channel holds", liveValue)
	}
	if _, isInt := resumedValue.(int64); !isInt {
		t.Fatalf("the resumed value is %T, want the int64 the decode produces for these digits", resumedValue)
	}
}

// The canonical form is defined by what a checkpoint does, so the property
// worth testing is that going through one changes nothing a tool can see.
// Every case below is a value whose Go type the store changes.
func TestResolvedArgsAreUnchangedByACheckpoint(t *testing.T) {
	for _, c := range []struct {
		name  string
		value any
	}{
		{"small int", 5},
		{"int64 past 2^53", int64(9007199254740993)},
		{"int64", int64(1) << 62},
		{"float64 whole", 1e18},
		{"float64 whole past 2^53", float64(int64(1) << 62)},
		{"float64 past the int64 range", 1e20},
		{"float64 stored as an exponent", 1e21},
		{"float64 fraction", 1.5},
		{"float32 whole", float32(1e15)},
		{"negative zero", math.Copysign(0, -1)},
		{"string", "unchanged"},
		{"bool", true},
		{"null", nil},
		{"array of numbers", []any{1, 1e18, 2.5}},
		{"object of numbers", map[string]any{"a": int64(9007199254740993), "b": 0.25}},
	} {
		t.Run(c.name, func(t *testing.T) {
			live := numberState(t, c.value)
			resumed := checkpointRoundTrip(t, live)

			args := map[string]string{"amount": "amount"}
			before := resolveArgs(args, live)
			after := resolveArgs(args, resumed)
			if !reflect.DeepEqual(before, after) {
				t.Errorf("a tool is handed %#v live and %#v after a resume", before["amount"], after["amount"])
			}
		})
	}
}

// A fraction has no integer form and must not be given one, or every
// non-integral channel would reach a tool rounded.
func TestCanonicalNumbersLeavesAFractionAlone(t *testing.T) {
	if got := canonicalNumbers(1.5); got != any(1.5) {
		t.Errorf("canonicalNumbers(1.5) = %#v, want the float64", got)
	}
}

// Canonicalizing must not write into the state the node was handed. A node
// that changes that state is reporting a write that reaches nothing, and
// the engine panics on it under test.
func TestResolveArgsDoesNotTouchTheState(t *testing.T) {
	live := numberState(t, []any{1, 2.0})
	args := resolveArgs(map[string]string{"amount": "amount"}, live)

	if got, _ := live.Get("amount"); !reflect.DeepEqual(got, []any{1, 2.0}) {
		t.Errorf("the state now holds %#v, want the values it started with", got)
	}
	if !reflect.DeepEqual(args["amount"], []any{int64(1), int64(2)}) {
		t.Errorf("the tool was handed %#v, want the canonical form", args["amount"])
	}
}
