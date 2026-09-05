package engine

import (
	"context"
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

// Clone is what three callers rest on: the copy runNodeIsolated hands a
// node, the snapshot a retry starts from, and the checkpoint Fork copies.
// None of them holds for a value that is not a JSON shape unless the copy
// reaches it, so what Clone copies is the whole of what those guarantees
// are worth.
//
// The Go type has to survive the copy as well. A Runner that wrote a
// []string reads a []string back within the run, and a copy that handed it
// a []any instead would break the type assertion that Runner's own next
// step makes.
func TestCloneCopiesAValueOfAnyShape(t *testing.T) {
	type box struct {
		Tags   []string
		Extra  map[string]int
		Any    any
		Pair   [2][]string
		Absent []string
		hidden string
	}

	channels := []Channel{
		{Name: "typedList", Type: TypeArray},
		{Name: "typedMap", Type: TypeObject},
		{Name: "pointer", Type: TypeObject},
		{Name: "structValue", Type: TypeObject},
		{Name: "underJSON", Type: TypeArray},
		{Name: "nothing", Type: TypeObject},
	}
	s := NewState(channels)
	if err := s.Merge(channels, map[string]Writes{"n": {
		"typedList": []string{"original"},
		"typedMap":  map[string]int{"n": 1},
		"pointer": &box{
			Tags:  []string{"original"},
			Extra: map[string]int{"n": 1},
			Any:   []any{map[string]any{"under": "original"}},
			Pair:  [2][]string{{"original"}, {"original"}},
		},
		"structValue": box{Tags: []string{"original"}, hidden: "original"},
		"underJSON":   []any{map[string]any{"typed": []string{"original"}}},
		// A channel a Runner cleared. reflect has no value for it, so
		// the copy has to answer before it gets there.
		"nothing": nil,
	}}); err != nil {
		t.Fatalf("Merge: %v", err)
	}

	copied := s.Clone()

	live := func(name string) any {
		v, ok := s.Get(name)
		if !ok {
			t.Fatalf("channel %q missing", name)
		}
		return v
	}
	live("typedList").([]string)[0] = "changed"
	live("typedMap").(map[string]int)["n"] = 99
	live("pointer").(*box).Tags[0] = "changed"
	live("pointer").(*box).Extra["n"] = 99
	live("pointer").(*box).Any.([]any)[0].(map[string]any)["under"] = "changed"
	live("pointer").(*box).Pair[1][0] = "changed"
	live("structValue").(box).Tags[0] = "changed"
	live("underJSON").([]any)[0].(map[string]any)["typed"].([]string)[0] = "changed"

	for _, tc := range []struct {
		channel string
		got     func(any) any
		want    any
	}{
		{"typedList", func(v any) any { return v.([]string)[0] }, "original"},
		{"typedMap", func(v any) any { return v.(map[string]int)["n"] }, 1},
		{"pointer", func(v any) any { return v.(*box).Tags[0] }, "original"},
		{"pointer", func(v any) any { return v.(*box).Extra["n"] }, 1},
		{"pointer", func(v any) any {
			return v.(*box).Any.([]any)[0].(map[string]any)["under"]
		}, "original"},
		{"pointer", func(v any) any { return v.(*box).Pair[1][0] }, "original"},
		{"pointer", func(v any) any { return v.(*box).Absent == nil }, true},
		{"structValue", func(v any) any { return v.(box).Tags[0] }, "original"},
		{"structValue", func(v any) any { return v.(box).hidden }, "original"},
		{"underJSON", func(v any) any {
			return v.([]any)[0].(map[string]any)["typed"].([]string)[0]
		}, "original"},
		{"nothing", func(v any) any { return v }, nil},
	} {
		v, _ := copied.Get(tc.channel)
		if got := tc.got(v); got != tc.want {
			t.Errorf("copy of %q reads %#v, want %#v: the live state was mutated through it", tc.channel, got, tc.want)
		}
	}
}

// Two channels holding one object still hold one object afterwards, and a
// value that reaches itself terminates instead of recursing until the
// stack runs out. Both fall out of tracking what has already been copied,
// which is the only thing that can answer either question.
//
// A slice is tracked by its length and capacity as well as its address,
// since a sub-slice starts at the same address as the slice it came from
// and is a different value. Without that the copy of the shorter one
// would be the copy of the longer one, which is a value of the wrong
// length nobody wrote.
func TestCloneKeepsSharingAndTerminatesOnACycle(t *testing.T) {
	type node struct {
		Name string
		Self *node
	}

	shared := &node{Name: "shared"}
	loop := &node{Name: "loop"}
	loop.Self = loop
	full := []string{"a", "b", "c"}
	counts := map[string]int{"n": 1}

	// A slice of its own element type reaches itself the way a pointer
	// does, and takes the same answer.
	type ring []any
	loopingSlice := ring{nil}
	loopingSlice[0] = loopingSlice

	channels := []Channel{
		{Name: "a", Type: TypeObject},
		{Name: "b", Type: TypeObject},
		{Name: "cycle", Type: TypeObject},
		{Name: "aliases", Type: TypeArray},
	}
	s := NewState(channels)
	if err := s.Merge(channels, map[string]Writes{"n": {
		"a":       shared,
		"b":       shared,
		"cycle":   loop,
		"aliases": []any{full, full, full[:1], counts, counts, loopingSlice},
	}}); err != nil {
		t.Fatalf("Merge: %v", err)
	}

	copied := s.Clone()

	aliases, _ := copied.Get("aliases")
	list := aliases.([]any)
	if got := list[0].([]string); len(got) != 3 || got[0] != "a" {
		t.Errorf("copy of the slice = %#v, want the three it held", got)
	}
	if reflect.ValueOf(list[0]).Pointer() != reflect.ValueOf(list[1]).Pointer() {
		t.Error("one slice reached twice came back as two slices")
	}
	if got := list[2].([]string); len(got) != 1 {
		t.Errorf("copy of the sub-slice = %#v, want the one element it held", got)
	}
	if reflect.ValueOf(list[3]).Pointer() != reflect.ValueOf(list[4]).Pointer() {
		t.Error("one map reached twice came back as two maps")
	}
	if reflect.ValueOf(list[3]).Pointer() == reflect.ValueOf(counts).Pointer() {
		t.Error("the map was carried over by reference rather than copied")
	}
	copiedRing := list[5].(ring)
	if reflect.ValueOf(copiedRing[0]).Pointer() != reflect.ValueOf(copiedRing).Pointer() {
		t.Error("the copy of a slice that held itself holds something else")
	}
	if reflect.ValueOf(copiedRing).Pointer() == reflect.ValueOf(loopingSlice).Pointer() {
		t.Error("the slice that held itself was carried over by reference rather than copied")
	}

	a, _ := copied.Get("a")
	b, _ := copied.Get("b")
	if a.(*node) != b.(*node) {
		t.Error("the two channels held one object and the copy split them in two")
	}
	if a.(*node) == shared {
		t.Error("the copy is the original object, so a write to one is a write to the other")
	}

	cycle, _ := copied.Get("cycle")
	if got := cycle.(*node); got.Self != got {
		t.Errorf("the copy of a value that pointed at itself points at %p, want itself", got.Self)
	}
	if cycle.(*node) == loop {
		t.Error("the cycle was carried over by reference rather than copied")
	}
}

// What the copy cannot reach, said out loud. A channel and a function have
// no copy that means anything, so they are carried over as they are.
// Nothing can put one in state and keep it: both checkpoint stores encode
// values as JSON, which refuses either, so this is the shape of a value
// that was never going to survive its own step.
func TestCloneCarriesOverWhatHasNoCopy(t *testing.T) {
	ch := make(chan int)
	channels := []Channel{{Name: "ch", Type: TypeObject}}
	s := NewState(channels)
	if err := s.Merge(channels, map[string]Writes{"n": {"ch": ch}}); err != nil {
		t.Fatalf("Merge: %v", err)
	}

	got, _ := s.Clone().Get("ch")
	if got.(chan int) != ch {
		t.Error("a channel came back as something other than itself")
	}
}

// A fork continues a run in a thread of its own, and Fork's contract says
// the source thread is not touched. That rests entirely on Clone: under
// MemoryCheckpointer nothing between the source's stored checkpoint and
// the state a node in the fork is handed does anything but Clone it, so a
// value the copy does not reach is one object shared by both threads.
//
// It lives here rather than beside the other fork tests because the
// subject is Clone's reach; Fork is how the shortfall becomes visible.
func TestForkDoesNotShareAValueWithTheSourceThread(t *testing.T) {
	const def = `
version: v1
name: forkalias
entry: work
state:
  items: array
nodes:
  work: { kind: function, fn: noop }
`
	undetected(t)
	ctx := context.Background()

	r := RunnerFunc(func(ctx context.Context, n *Node, s *State) (Result, error) {
		items, _ := s.Get("items")
		items.([]string)[0] = "mutated by the fork"
		return Result{}, nil
	})

	e, cp := newExec(t, def, r)
	if _, err := e.Start(ctx, "t1", Writes{"items": []string{"original"}}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if _, err := e.Fork(ctx, "t1", 0, "t2"); err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if _, err := e.Run(ctx, "t2"); err != nil {
		t.Fatalf("run of the fork: %v", err)
	}

	source, err := cp.Get(ctx, "t1", 0)
	if err != nil {
		t.Fatalf("Get of the source: %v", err)
	}
	items, _ := source.State.Get("items")
	if got := items.([]string)[0]; got != "original" {
		t.Errorf("the source thread's checkpoint reads %q, want %q: the fork reached into it", got, "original")
	}
}

// largeJSONState is the shape a run actually carries: an append-only
// message log and a nested object, in the []any and map[string]any a
// decoded checkpoint holds. step clones one of these per super-step and
// once more per node, so this is the path the cost has to stay off.
func largeJSONState(messages int) *State {
	log := make([]any, messages)
	for i := range log {
		log[i] = map[string]any{
			"role":    "assistant",
			"content": "a paragraph of model output, roughly the length of one turn in a long conversation",
			"tokens":  128,
			"tools":   []any{"read_file", "web_fetch"},
			"meta":    map[string]any{"step": i, "cached": false},
		}
	}
	channels := []Channel{{Name: "log", Type: TypeArray}, {Name: "notes", Type: TypeObject}}
	s := NewState(channels)
	if err := s.Merge(channels, map[string]Writes{"n": {
		"log":   log,
		"notes": map[string]any{"open": []any{"one", "two", "three"}, "count": 3},
	}}); err != nil {
		panic(err)
	}
	return s
}

// largeTypedState is the same content in the shapes only a live run holds,
// which is the path reflection pays for.
func largeTypedState(messages int) *State {
	type message struct {
		Role    string
		Content string
		Tokens  int
		Tools   []string
		Meta    map[string]int
	}
	log := make([]*message, messages)
	for i := range log {
		log[i] = &message{
			Role:    "assistant",
			Content: "a paragraph of model output, roughly the length of one turn in a long conversation",
			Tokens:  128,
			Tools:   []string{"read_file", "web_fetch"},
			Meta:    map[string]int{"step": i},
		}
	}
	channels := []Channel{{Name: "log", Type: TypeArray}, {Name: "notes", Type: TypeObject}}
	s := NewState(channels)
	if err := s.Merge(channels, map[string]Writes{"n": {
		"log":   log,
		"notes": map[string]string{"open": "one", "next": "two"},
	}}); err != nil {
		panic(err)
	}
	return s
}

func BenchmarkCloneJSONState(b *testing.B) {
	s := largeJSONState(200)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		s.Clone()
	}
}

func BenchmarkCloneTypedState(b *testing.B) {
	s := largeTypedState(200)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		s.Clone()
	}
}
