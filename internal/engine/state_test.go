package engine

import (
	"reflect"
	"strings"
	"testing"
)

func testChannels() []Channel {
	return []Channel{
		{Name: "draft", Type: TypeString},
		{Name: "scores", Type: TypeArray, Reducer: ReducerAppend},
		{Name: "attempts", Type: TypeInteger, Reducer: ReducerAdd},
	}
}

// A node reading a channel nobody has written should get something of the
// right shape, not nil.
func TestNewStateZeroesEveryChannel(t *testing.T) {
	s := NewState([]Channel{
		{Name: "s", Type: TypeString},
		{Name: "i", Type: TypeInteger},
		{Name: "f", Type: TypeNumber},
		{Name: "b", Type: TypeBoolean},
		{Name: "a", Type: TypeArray},
		{Name: "o", Type: TypeObject},
	})
	want := map[string]any{
		"s": "", "i": 0, "f": 0.0, "b": false,
		"a": []any{}, "o": map[string]any{},
	}
	for name, expected := range want {
		got, ok := s.Get(name)
		if !ok {
			t.Errorf("channel %q missing", name)
			continue
		}
		if !reflect.DeepEqual(got, expected) {
			t.Errorf("channel %q = %#v, want %#v", name, got, expected)
		}
	}
}

func TestMergeReplace(t *testing.T) {
	s := NewState(testChannels())
	err := s.Merge(testChannels(), map[string]Writes{
		"writer": {"draft": "hello"},
	})
	if err != nil {
		t.Fatalf("Merge: %v", err)
	}
	if got, _ := s.Get("draft"); got != "hello" {
		t.Errorf("draft = %v, want hello", got)
	}
}

// The voting pattern depends on this. Three nodes each contributing a
// score must all survive the step.
func TestMergeAppendCollectsEveryParallelWrite(t *testing.T) {
	s := NewState(testChannels())
	err := s.Merge(testChannels(), map[string]Writes{
		"sample_a": {"scores": 1},
		"sample_b": {"scores": 2},
		"sample_c": {"scores": 3},
	})
	if err != nil {
		t.Fatalf("Merge: %v", err)
	}
	got, _ := s.Get("scores")
	if !reflect.DeepEqual(got, []any{1, 2, 3}) {
		t.Errorf("scores = %#v, want [1 2 3]", got)
	}
}

// Appending a list extends by its elements. Nesting them would make a
// node that produced several items behave differently from three nodes
// producing one each.
func TestMergeAppendFlattensAListWrite(t *testing.T) {
	s := NewState(testChannels())
	err := s.Merge(testChannels(), map[string]Writes{
		"batch": {"scores": []any{1, 2, 3}},
	})
	if err != nil {
		t.Fatalf("Merge: %v", err)
	}
	got, _ := s.Get("scores")
	if !reflect.DeepEqual(got, []any{1, 2, 3}) {
		t.Errorf("scores = %#v, want a flat [1 2 3]", got)
	}
}

func TestMergeAppendAccumulatesAcrossSteps(t *testing.T) {
	channels := testChannels()
	s := NewState(channels)
	for _, v := range []any{"a", "b", "c"} {
		if err := s.Merge(channels, map[string]Writes{"n": {"scores": v}}); err != nil {
			t.Fatalf("Merge: %v", err)
		}
	}
	got, _ := s.Get("scores")
	if !reflect.DeepEqual(got, []any{"a", "b", "c"}) {
		t.Errorf("scores = %#v, want [a b c]", got)
	}
}

func TestMergeAdd(t *testing.T) {
	channels := testChannels()
	s := NewState(channels)
	for i := 0; i < 3; i++ {
		if err := s.Merge(channels, map[string]Writes{"n": {"attempts": 1}}); err != nil {
			t.Fatalf("Merge: %v", err)
		}
	}
	got, _ := s.Get("attempts")
	if got != 3 {
		t.Errorf("attempts = %#v, want 3", got)
	}
}

// A counter should stay an integer rather than drifting into float.
func TestMergeAddKeepsIntegersIntegral(t *testing.T) {
	channels := []Channel{{Name: "n", Type: TypeInteger, Reducer: ReducerAdd}}
	s := NewState(channels)
	if err := s.Merge(channels, map[string]Writes{"a": {"n": 2}}); err != nil {
		t.Fatalf("Merge: %v", err)
	}
	got, _ := s.Get("n")
	if _, isInt := got.(int); !isInt {
		t.Errorf("attempts became %T, want it to stay int", got)
	}
}

func TestMergeAddParallelWrites(t *testing.T) {
	channels := testChannels()
	s := NewState(channels)
	err := s.Merge(channels, map[string]Writes{
		"a": {"attempts": 2},
		"b": {"attempts": 3},
	})
	if err != nil {
		t.Fatalf("Merge: %v", err)
	}
	if got, _ := s.Get("attempts"); got != 5 {
		t.Errorf("attempts = %v, want 5", got)
	}
}

// The conflict replace exists to catch. Silently keeping one write is how
// a graph loses data without anyone noticing.
func TestMergeRejectsConflictingReplaceWrites(t *testing.T) {
	channels := testChannels()
	s := NewState(channels)
	err := s.Merge(channels, map[string]Writes{
		"a": {"draft": "from a"},
		"b": {"draft": "from b"},
	})
	if err == nil {
		t.Fatal("two nodes writing one replace channel in a step should be an error")
	}
	for _, want := range []string{"draft", "replace reducer", "a", "b"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error should mention %q, got: %v", want, err)
		}
	}
}

// One node writing a replace channel is the ordinary case and must stay
// legal, including across successive steps.
func TestMergeAllowsSequentialReplaceWrites(t *testing.T) {
	channels := testChannels()
	s := NewState(channels)
	for _, v := range []string{"first", "second", "third"} {
		if err := s.Merge(channels, map[string]Writes{"n": {"draft": v}}); err != nil {
			t.Fatalf("Merge: %v", err)
		}
	}
	if got, _ := s.Get("draft"); got != "third" {
		t.Errorf("draft = %v, want third", got)
	}
}

func TestMergeRejectsUndeclaredChannel(t *testing.T) {
	channels := testChannels()
	s := NewState(channels)
	err := s.Merge(channels, map[string]Writes{"n": {"ghost": 1}})
	if err == nil {
		t.Fatal("writing an undeclared channel should be an error")
	}
	if !strings.Contains(err.Error(), "ghost") {
		t.Errorf("error should name the channel, got: %v", err)
	}
}

func TestMergeRejectsNonNumericAdd(t *testing.T) {
	channels := []Channel{{Name: "n", Type: TypeInteger, Reducer: ReducerAdd}}
	s := NewState(channels)
	err := s.Merge(channels, map[string]Writes{"a": {"n": "not a number"}})
	if err == nil {
		t.Fatal("adding a string should be an error")
	}
	if !strings.Contains(err.Error(), "cannot add") {
		t.Errorf("error should explain, got: %v", err)
	}
}

// Merge applies nodes in a stable order, so a run produces the same result
// every time rather than depending on Go's randomized map iteration.
func TestMergeIsDeterministicAcrossRuns(t *testing.T) {
	channels := []Channel{{Name: "log", Type: TypeArray, Reducer: ReducerAppend}}
	var first []any

	for run := 0; run < 20; run++ {
		s := NewState(channels)
		err := s.Merge(channels, map[string]Writes{
			"zulu":    {"log": "z"},
			"alpha":   {"log": "a"},
			"mike":    {"log": "m"},
			"bravo":   {"log": "b"},
			"yankee":  {"log": "y"},
			"charlie": {"log": "c"},
		})
		if err != nil {
			t.Fatalf("Merge: %v", err)
		}
		got, _ := s.Get("log")
		list := got.([]any)
		if run == 0 {
			first = list
			continue
		}
		if !reflect.DeepEqual(list, first) {
			t.Fatalf("run %d produced %#v, first run produced %#v", run, list, first)
		}
	}
}

// Errors accumulate so a caller sees every problem in the step.
func TestMergeReportsEveryProblem(t *testing.T) {
	channels := testChannels()
	s := NewState(channels)
	err := s.Merge(channels, map[string]Writes{
		"a": {"draft": "x", "ghost": 1},
		"b": {"draft": "y"},
	})
	if err == nil {
		t.Fatal("expected errors")
	}
	msg := err.Error()
	for _, want := range []string{"ghost", "replace reducer"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error should mention %q, got:\n%s", want, msg)
		}
	}
}

// Checkpointing stores a clone, so later writes to the live run must not
// reach back into what was saved.
func TestCloneIsIndependent(t *testing.T) {
	channels := testChannels()
	s := NewState(channels)
	if err := s.Merge(channels, map[string]Writes{"n": {"scores": 1, "draft": "original"}}); err != nil {
		t.Fatalf("Merge: %v", err)
	}

	snapshot := s.Clone()

	if err := s.Merge(channels, map[string]Writes{"n": {"scores": 2, "draft": "changed"}}); err != nil {
		t.Fatalf("Merge: %v", err)
	}

	got, _ := snapshot.Get("scores")
	if !reflect.DeepEqual(got, []any{1}) {
		t.Errorf("snapshot scores = %#v, want the value at clone time", got)
	}
	if got, _ := snapshot.Get("draft"); got != "original" {
		t.Errorf("snapshot draft = %v, want original", got)
	}
}

// A shallow copy would leave nested containers shared, so mutating one
// through the live state would corrupt a checkpoint.
func TestCloneDeepCopiesNestedValues(t *testing.T) {
	channels := []Channel{{Name: "obj", Type: TypeObject}}
	s := NewState(channels)
	if err := s.Merge(channels, map[string]Writes{
		"n": {"obj": map[string]any{"inner": []any{1, 2}}},
	}); err != nil {
		t.Fatalf("Merge: %v", err)
	}

	snapshot := s.Clone()

	live, _ := s.Get("obj")
	live.(map[string]any)["inner"] = []any{99}

	got, _ := snapshot.Get("obj")
	inner := got.(map[string]any)["inner"]
	if !reflect.DeepEqual(inner, []any{1, 2}) {
		t.Errorf("snapshot was mutated through the live state: %#v", inner)
	}
}
