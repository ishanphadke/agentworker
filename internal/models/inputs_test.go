package models

import (
	"context"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// stateWith returns state holding one value per channel, built the way the
// executor builds it: zero values first, then a merge.
func stateWith(t *testing.T, channels []engine.Channel, writes engine.Writes) *engine.State {
	t.Helper()
	s := engine.NewState(channels)
	if err := s.Merge(channels, map[string]engine.Writes{"seed": writes}); err != nil {
		t.Fatalf("seeding state: %v", err)
	}
	return s
}

// roundTrip pushes state through a real checkpoint store and reads it
// back, which is the only way to get the values a resumed run actually
// holds. The store encodes each channel as JSON and reads it back as
// whichever Go type the stored decimal names, so a channel comes back
// carrying its value in a different type from the one it went in as.
func roundTrip(t *testing.T, s *engine.State) *engine.State {
	t.Helper()
	cp, err := engine.OpenSQLite(":memory:")
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	t.Cleanup(func() { cp.Close() })

	ctx := context.Background()
	if _, err := cp.Save(ctx, &engine.Checkpoint{ThreadID: "t1", Node: "n", State: s.Clone()}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	loaded, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	return loaded.State
}

// The hazard this file's normalization exists for, measured rather than
// asserted. A large integer rendered before a checkpoint and after a
// resume must produce the same characters, or the same node sees a
// different prompt depending on whether the run was ever interrupted,
// which quietly breaks the contract that re-running a node is safe.
//
// This cannot be caught by a test that stays in one process, so this one
// leaves and comes back.
func TestRenderValueSurvivesACheckpointRoundTrip(t *testing.T) {
	channels := []engine.Channel{
		{Name: "processed", Type: engine.TypeInteger},
		{Name: "rate", Type: engine.TypeNumber},
	}
	live := stateWith(t, channels, engine.Writes{
		"processed": 1000000000000000,
		"rate":      0.125,
	})
	resumed := roundTrip(t, live)

	for _, channel := range []string{"processed", "rate"} {
		before, _ := live.Get(channel)
		after, _ := resumed.Get(channel)

		if got := renderValue(before); got != renderValue(after) {
			t.Errorf("channel %q renders as %q live and %q after a resume, so the same node would see two different prompts",
				channel, got, renderValue(after))
		}
	}

	// If the round trip stopped changing the type, the test above would
	// pass for the wrong reason and stop guarding anything.
	before, _ := live.Get("processed")
	after, _ := resumed.Get("processed")
	if _, wasInt := before.(int); !wasInt {
		t.Fatalf("live value is %T, want an int for this to be measuring anything", before)
	}
	if _, isInt64 := after.(int64); !isInt64 {
		t.Fatalf("resumed value is %T, want the int64 the checkpoint decode produces for these digits", after)
	}
	if got := renderValue(after); got != "1000000000000000" {
		t.Errorf("resumed value renders as %q, want the digits rather than an exponent", got)
	}

	// The normalization itself, on the type it exists for. The store no
	// longer manufactures a float64 for a whole number, so handing
	// renderValue one directly is what keeps the rule under test: a model
	// answering with a count, and every number a graph declares as a
	// number rather than an integer, still arrives as one.
	if got := renderValue(1e15); got != "1000000000000000" {
		t.Errorf("renderValue(1e15) = %q, want the digits rather than an exponent", got)
	}
}

// The same rule has to reach inside a collection, since a channel of
// counts renders exactly as a bare count does.
//
// The values are handed over directly rather than through the store, for
// the reason the scalar test gives: the store hands back an int64 for a
// whole number now, and a collection of int64s would render the same
// whether or not anything normalized it.
func TestRenderValueNormalizesNumbersInsideCollections(t *testing.T) {
	got := renderValue([]any{1e15, map[string]any{"n": 2e15}})
	if want := `[1000000000000000,{"n":2000000000000000}]`; got != want {
		t.Errorf("collection renders as %s, want %s", got, want)
	}
}

// A number past 2^53 has to render the same before and after a resume as
// much as a small one does, and it is the case the rule is delicate for:
// past that point the checkpoint stores an integer the run holds and a
// whole float64 the run holds as the same digits, and only one reading of
// those digits comes back.
//
// The float64 case is 2^62, which a float64 holds exactly and which is
// past the point where encoding/json's shortest-representation rendering
// of a float stops agreeing with the integer that float equals. Anything
// under 2^53 would pass here whether or not the numbers were normalized.
func TestRenderValueSurvivesACheckpointPast2To53(t *testing.T) {
	for _, c := range []struct {
		name    string
		channel engine.Channel
		value   any
		want    string
	}{
		{
			name:    "integer channel",
			channel: engine.Channel{Name: "n", Type: engine.TypeInteger},
			value:   int64(9007199254740993),
			want:    "9007199254740993",
		},
		{
			name:    "number channel",
			channel: engine.Channel{Name: "n", Type: engine.TypeNumber},
			value:   float64(1 << 62),
			want:    "4611686018427388000",
		},
		{
			name:    "number channel carrying a float32",
			channel: engine.Channel{Name: "n", Type: engine.TypeNumber},
			value:   float32(1e15),
			want:    "1000000000000000",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			channels := []engine.Channel{c.channel}
			live := stateWith(t, channels, engine.Writes{"n": c.value})
			resumed := roundTrip(t, live)

			before, _ := live.Get("n")
			after, _ := resumed.Get("n")
			if got, want := renderValue(after), renderValue(before); got != want {
				t.Errorf("the channel renders as %q live and %q after a resume, so the same node would see two different prompts", want, got)
			}
			if got := renderValue(before); got != c.want {
				t.Errorf("the channel renders as %q, want %q: the digits the checkpoint stores", got, c.want)
			}
		})
	}
}

func TestRenderValueLeavesANonIntegralNumberAlone(t *testing.T) {
	if got := renderValue(1.5); got != "1.5" {
		t.Errorf("renderValue(1.5) = %q, want 1.5", got)
	}
}

// A string goes through untouched. A contract or an article reaching the
// model as an escaped JSON blob would be a worse prompt for no reason.
func TestRenderValuePassesAStringThrough(t *testing.T) {
	const text = "Clause 4.\nThe agreement \"auto-renews\"."
	if got := renderValue(text); got != text {
		t.Errorf("renderValue = %q, want the string unchanged", got)
	}
}

// Two states holding the same values must produce the same turn, or a
// resumed run would see a prompt reordered by Go's map iteration.
func TestRenderInputsOrdersNamesTheSameEveryTime(t *testing.T) {
	inputs := map[string]any{"zeta": "z", "alpha": "a", "mid": "m"}

	first := renderInputs(inputs)
	for range 20 {
		if got := renderInputs(inputs); got != first {
			t.Fatalf("renderInputs is not stable:\n%q\nthen\n%q", first, got)
		}
	}
	if strings.Index(first, "alpha:") > strings.Index(first, "zeta:") {
		t.Errorf("names are not sorted:\n%s", first)
	}
}

func TestResolveInputsReadsTheNamedChannels(t *testing.T) {
	channels := []engine.Channel{{Name: "contract", Type: engine.TypeString}}
	s := stateWith(t, channels, engine.Writes{"contract": "clause 4 auto-renews"})

	n := &engine.Node{
		ID:   "assess",
		Kind: engine.KindModel,
		Model: &engine.ModelNode{
			Model:  "smart",
			Prompt: "Assess it.",
			Inputs: map[string]string{"document": "contract"},
		},
	}

	inputs, err := resolveInputs(n, s)
	if err != nil {
		t.Fatalf("resolveInputs: %v", err)
	}
	if inputs["document"] != "clause 4 auto-renews" {
		t.Errorf("inputs[document] = %v, want the contract read from its channel", inputs["document"])
	}
}

// validate.go rejects this at load, but Run should not assume Validate
// ran, and a Runner handed a hand-built node deserves a message naming
// the channel rather than a nil the model would silently be told about.
func TestResolveInputsRejectsAChannelTheStateDoesNotHold(t *testing.T) {
	n := &engine.Node{
		ID:   "assess",
		Kind: engine.KindModel,
		Model: &engine.ModelNode{
			Model:  "smart",
			Prompt: "Assess it.",
			Inputs: map[string]string{"document": "ghost"},
		},
	}

	_, err := resolveInputs(n, engine.NewState(nil))
	if err == nil || !strings.Contains(err.Error(), "ghost") {
		t.Errorf("err = %v, want it to name the channel that is not there", err)
	}
}

func TestResolveInputsReportsMissingStateRatherThanPanicking(t *testing.T) {
	n := &engine.Node{
		ID:   "assess",
		Kind: engine.KindModel,
		Model: &engine.ModelNode{
			Model:  "smart",
			Prompt: "Assess it.",
			Inputs: map[string]string{"document": "contract"},
		},
	}

	_, err := resolveInputs(n, nil)
	if err == nil || !strings.Contains(err.Error(), "no state") {
		t.Errorf("err = %v, want it to say there was no state to read", err)
	}
}
