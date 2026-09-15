package engine

import (
	"context"
	"encoding/json"
	"math"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

// stateRoundTrip pushes state through a real checkpoint store and reads it
// back, which is the only way to see the values a resumed run holds. The
// hazard these tests are about cannot be reproduced in one process.
func stateRoundTrip(t *testing.T, s *State) *State {
	t.Helper()
	cp, err := OpenSQLite(":memory:")
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	t.Cleanup(func() { cp.Close() })

	ctx := context.Background()
	if _, err := cp.Save(ctx, &Checkpoint{ThreadID: "t1", Node: "n", State: s.Clone()}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	loaded, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	return loaded.State
}

// The bug itself. Past 2^53 consecutive integers share one float64, so a
// state that went through a decode into an any came back holding a
// neighbour of the number it saved, and nothing said so.
func TestSQLiteKeepsAnIntegerPast2To53Exact(t *testing.T) {
	const want = int64(9007199254740993)

	channels := []Channel{{Name: "receipt", Type: TypeInteger}}
	s := NewState(channels)
	if err := s.Merge(channels, map[string]Writes{"n": {"receipt": want}}); err != nil {
		t.Fatalf("seeding state: %v", err)
	}

	got, _ := stateRoundTrip(t, s).Get("receipt")
	if got != any(want) {
		t.Errorf("a run that saved %d resumed holding %v (%T)", want, got, got)
	}
}

// The second of the two regressions the decode-only attempt at this bug
// introduced, written as the test that would have caught it.
//
// The add reducer took the integer path or the floating point path
// depending on the Go type carrying the value, so a checkpoint that
// changed the type changed the arithmetic: a counter that stayed exact
// live drifted on the resumed run, or the resumed run became exact where
// the live one had rounded. Either way the same node produced two
// different totals depending on whether the run had been interrupted.
func TestAddIsTheSameBeforeAndAfterACheckpoint(t *testing.T) {
	for _, c := range []struct {
		name    string
		channel Channel
		seed    any
		delta   any
		want    string
	}{
		{
			name:    "whole float64 past 2^53",
			channel: Channel{Name: "total", Type: TypeNumber, Reducer: ReducerAdd},
			seed:    1e18,
			delta:   1,
			want:    "1000000000000000001",
		},
		{
			name:    "integer past 2^53",
			channel: Channel{Name: "total", Type: TypeInteger, Reducer: ReducerAdd},
			seed:    int64(9007199254740993),
			delta:   1,
			want:    "9007199254740994",
		},
		{
			name:    "float32",
			channel: Channel{Name: "total", Type: TypeNumber, Reducer: ReducerAdd},
			seed:    float32(1e15),
			delta:   1,
			want:    "1000000000000001",
		},
		{
			name:    "fraction",
			channel: Channel{Name: "total", Type: TypeNumber, Reducer: ReducerAdd},
			seed:    0.5,
			delta:   0.25,
			want:    "0.75",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			channels := []Channel{c.channel}

			// Built directly rather than merged, so the channel holds the
			// stated value in the stated type. A resumed run's channel is
			// filled in the same way, from the store.
			live := &State{values: map[string]any{"total": c.seed}}
			resumed := stateRoundTrip(t, live)

			step := map[string]Writes{"n": {"total": c.delta}}
			if err := live.Merge(channels, step); err != nil {
				t.Fatalf("live merge: %v", err)
			}
			if err := resumed.Merge(channels, step); err != nil {
				t.Fatalf("resumed merge: %v", err)
			}

			before, _ := live.Get("total")
			after, _ := resumed.Get("total")
			if got, want := number(t, after), number(t, before); got != want {
				t.Errorf("the next step totals %s live and %s after a resume", want, got)
			}
			// On a build whose int is 32 bits these values are past what
			// the integer path can hold, so both sides take the float path
			// instead and agree at lower precision. The equality above is
			// the invariant; this is the value it settles on.
			if strconv.IntSize >= 64 {
				if got := number(t, before); got != c.want {
					t.Errorf("the next step totals %s, want %s", got, c.want)
				}
			}
		})
	}
}

// The reducer sums in an int, so a value the build's int cannot hold has
// to be refused rather than truncated: the old code wrote int(n) and a
// 32-bit build turned a large counter into a small or negative number
// nobody wrote. modernc.org/sqlite is pure Go, so that build is a real
// target.
//
// On a 64-bit build every int64 fits an int and this states the obvious.
// It is written for the build where it does not.
func TestNarrowIntNeverTruncates(t *testing.T) {
	for _, n := range []int64{0, 1, -1, 1 << 40, -(1 << 40), math.MaxInt64, math.MinInt64} {
		got, ok := narrowInt(n)
		if ok && int64(got) != n {
			t.Errorf("narrowInt(%d) accepted the value as %d, which is a different number", n, got)
		}
		if !ok && strconv.IntSize >= 64 {
			t.Errorf("narrowInt(%d) refused a value this build's int holds", n)
		}
	}
}

// number renders a value the way the store writes it, so two totals are
// compared as numbers rather than as Go types.
func number(t *testing.T, v any) string {
	t.Helper()
	encoded, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("encoding %#v: %v", v, err)
	}
	return string(encoded)
}

// The decode's whole job, stated as the types it produces. A number is
// whatever its stored decimal names, and no threshold appears anywhere in
// the rule.
func TestDecodeChannelValueTypesNumbersByTheirStoredForm(t *testing.T) {
	for _, c := range []struct {
		raw  string
		want any
	}{
		{"0", int64(0)},
		{"5", int64(5)},
		{"-5", int64(-5)},
		{"9007199254740993", int64(9007199254740993)},
		{"1000000000000000000", int64(1000000000000000000)},
		{"9223372036854775807", int64(9223372036854775807)},
		// One past the int64 range, and so a float64.
		{"9223372036854775808", float64(9223372036854775808)},
		{"1e+21", 1e21},
		{"1.5", 1.5},
		{"1.0", 1.0},
		{`"5"`, "5"},
		{"true", true},
		{"null", nil},
	} {
		t.Run(c.raw, func(t *testing.T) {
			got, err := decodeChannelValue([]byte(c.raw))
			if err != nil {
				t.Fatalf("decodeChannelValue(%s): %v", c.raw, err)
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("decodeChannelValue(%s) = %#v, want %#v", c.raw, got, c.want)
			}
		})
	}
}

// A channel of counts is as ordinary as a bare count, and a json.Number
// reaching a node would be neither a number nor anything it handles.
func TestDecodeChannelValueConvertsNumbersAtEveryDepth(t *testing.T) {
	got, err := decodeChannelValue([]byte(`{"rows":[{"id":9007199254740993,"rate":0.5}],"n":2}`))
	if err != nil {
		t.Fatalf("decodeChannelValue: %v", err)
	}
	want := map[string]any{
		"rows": []any{map[string]any{"id": int64(9007199254740993), "rate": 0.5}},
		"n":    int64(2),
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("decoded %#v, want %#v", got, want)
	}
}

// Reading with a Decoder rather than json.Unmarshal takes one value and
// ignores whatever follows it, which would load half a corrupt row as a
// state to resume from. json.Unmarshal refused these, and so must this.
func TestDecodeChannelValueRejectsDataAfterTheValue(t *testing.T) {
	for _, raw := range []string{
		"1 2",
		`{"a":1}xyz`,
		"[1] junk",
		`"a" "b"`,
		"null null",
	} {
		t.Run(raw, func(t *testing.T) {
			var reference any
			if json.Unmarshal([]byte(raw), &reference) == nil {
				t.Fatalf("json.Unmarshal accepts %q, so there is nothing here to preserve", raw)
			}
			if _, err := decodeChannelValue([]byte(raw)); err == nil {
				t.Errorf("decodeChannelValue(%q) succeeded, and a stored value that is not one JSON document is a corrupt row", raw)
			}
		})
	}
}

// A number no float64 can hold was an error before and stays one. Reading
// it as an infinity would produce a state that could never be checkpointed
// again, since encoding/json cannot write one.
func TestDecodeChannelValueRejectsAnUnrepresentableNumber(t *testing.T) {
	if _, err := decodeChannelValue([]byte("1e999")); err == nil {
		t.Error("decodeChannelValue(1e999) succeeded, want the error json.Unmarshal gave")
	}
}

// The decode is reached through the store, not only in isolation.
func TestSQLiteRejectsACorruptStoredValue(t *testing.T) {
	ctx := context.Background()
	cp, err := OpenSQLite(":memory:")
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer cp.Close()

	channels := []Channel{{Name: "note", Type: TypeString}}
	s := NewState(channels)
	if err := s.Merge(channels, map[string]Writes{"n": {"note": "fine"}}); err != nil {
		t.Fatalf("seeding state: %v", err)
	}
	if _, err := cp.Save(ctx, &Checkpoint{ThreadID: "t1", Node: "n", State: s}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if _, err := cp.db.ExecContext(ctx, `UPDATE channel_values SET value = ?`, `"fine" and then some`); err != nil {
		t.Fatalf("corrupting the row: %v", err)
	}

	_, err = cp.Latest(ctx, "t1")
	if err == nil {
		t.Fatal("loading a channel whose stored value is not one JSON document should fail")
	}
	if !strings.Contains(err.Error(), "note") {
		t.Errorf("the error should name the channel, got: %v", err)
	}
}

// answerWrites saves an approval carrying writes and reads back what those
// writes became. Approve is how a person's decision reaches a parked run,
// and Writes is the part of it that lands in state, so this is the path an
// approved account number travels.
//
// Latest and List reach the answer column through separate decodes in the
// SQLite store, and a fix applied to one of them is not a fix. They are
// read here as one, so every case a caller writes covers both.
func answerWrites(t *testing.T, cp Checkpointer, w Writes) Writes {
	t.Helper()
	ctx := context.Background()
	if _, err := cp.Save(ctx, &Checkpoint{
		ThreadID: "t1",
		Status:   StatusAwaitingApproval,
		State:    NewState(nil),
		Next:     []string{"guarded"},
		Answer:   &Answer{Node: "guarded", Route: "approve", Writes: w},
	}); err != nil {
		t.Fatalf("Save: %v", err)
	}

	latest, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if latest.Answer == nil {
		t.Fatal("the answer was not stored")
	}

	listed, err := cp.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(listed) != 1 || listed[0].Answer == nil {
		t.Fatalf("List returned %d checkpoints, want one carrying the answer", len(listed))
	}
	if !reflect.DeepEqual(listed[0].Answer.Writes, latest.Answer.Writes) {
		t.Errorf("List read the writes as %#v and Latest read them as %#v", listed[0].Answer.Writes, latest.Answer.Writes)
	}
	return latest.Answer.Writes
}

// The bug, as the two stores disagreeing about it. A channel value went
// through a decode that keeps its digits and an approval's writes did not,
// so an integer past 2^53 survived one and was rounded to its neighbour by
// the other.
//
// Every case runs against both stores and is compared to one stated
// expectation rather than to the other store, so a later drift in either
// one fails here instead of the two moving together into a new agreement.
//
// The comparison is the decimal the store writes, not the Go type holding
// it, because which numeric type a value lands on is deliberately not a
// fact a reader may depend on: see decodeChannelValue. The types are
// pinned separately, below.
func TestCheckpointerKeepsAnswerWritesExact(t *testing.T) {
	for _, c := range []struct {
		name  string
		write any
		want  string
	}{
		{"integer past 2^53", int64(9007199254740993), "9007199254740993"},
		{"the largest int64", int64(math.MaxInt64), "9223372036854775807"},
		{"the smallest int64", int64(math.MinInt64), "-9223372036854775808"},
		{"whole float64 past 2^53", 1e18, "1000000000000000000"},
		{"fraction", 0.5, "0.5"},
		{"integer at depth in a map", map[string]any{"id": int64(9007199254740993)}, `{"id":9007199254740993}`},
		{"integer at depth in an array", []any{int64(9007199254740993)}, "[9007199254740993]"},
		{"digits that are a string", "9007199254740993", `"9007199254740993"`},
		{"bool", true, "true"},
		{"nothing", nil, "null"},
	} {
		t.Run(c.name, func(t *testing.T) {
			eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
				got := answerWrites(t, cp, Writes{"w": c.write})
				if rendered := number(t, got["w"]); rendered != c.want {
					t.Errorf("an approval writing %s resumed against %s", c.want, rendered)
				}
			})
		})
	}
}

// The rule for an approval's numbers has to be the channel rule rather
// than a second rule that looks like it, so the two are asserted against
// each other value for value.
//
// Rendering is not enough on its own here. A json.Number left in place
// would print the right digits and still be neither a number nor anything
// a node handles, and only the Go type says so.
func TestSQLiteAnswerWritesFollowTheChannelNumberRule(t *testing.T) {
	cp, err := OpenSQLite(":memory:")
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer cp.Close()

	writes := Writes{
		"id":    int64(9007199254740993),
		"rate":  0.5,
		"count": 2,
		"rows":  []any{map[string]any{"n": int64(1000000000000000000)}},
		"label": "9007199254740993",
		"ok":    true,
		"none":  nil,
	}
	got := answerWrites(t, cp, writes)

	for k, sent := range writes {
		raw, err := json.Marshal(sent)
		if err != nil {
			t.Fatalf("encoding %q: %v", k, err)
		}
		want, err := decodeChannelValue(raw)
		if err != nil {
			t.Fatalf("decodeChannelValue(%s): %v", raw, err)
		}
		if !reflect.DeepEqual(got[k], want) {
			t.Errorf("write %q read back as %#v, and the same stored bytes read back as %#v through a channel", k, got[k], want)
		}
	}
}

// An answer column holding nothing is not an error, which is what
// json.Unmarshal did with it before this decode existed. The schema
// defaults the column to the JSON literal null rather than to the empty
// string, so nothing writes one today, and a store that started refusing
// to open a database that has one would be a worse bug than the one this
// decode fixes.
func TestSQLiteReadsAnEmptyAnswerColumnAsNoAnswer(t *testing.T) {
	ctx := context.Background()
	cp, err := OpenSQLite(":memory:")
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer cp.Close()

	if _, err := cp.Save(ctx, &Checkpoint{
		ThreadID: "t1",
		Status:   StatusAwaitingApproval,
		State:    NewState(nil),
		Answer:   &Answer{Node: "guarded", Route: "approve"},
	}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if _, err := cp.db.ExecContext(ctx, `UPDATE checkpoints SET answer = ''`); err != nil {
		t.Fatalf("emptying the column: %v", err)
	}

	got, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if got.Answer != nil {
		t.Errorf("Answer = %+v, want nil", got.Answer)
	}
}

// json.Unmarshal refused anything following the value it read, and the
// answer column is loaded through a Decoder now, which by itself does not.
// Half a corrupt row is not an approval to resume against.
func TestSQLiteRejectsACorruptStoredAnswer(t *testing.T) {
	ctx := context.Background()
	cp, err := OpenSQLite(":memory:")
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer cp.Close()

	if _, err := cp.Save(ctx, &Checkpoint{
		ThreadID: "t1",
		Status:   StatusAwaitingApproval,
		State:    NewState(nil),
		Answer:   &Answer{Node: "guarded", Route: "approve"},
	}); err != nil {
		t.Fatalf("Save: %v", err)
	}

	for _, raw := range []string{
		`{"Node":"guarded"} junk`,
		`{"Node":"guarded"}{"Node":"other"}`,
		`null null`,
	} {
		t.Run(raw, func(t *testing.T) {
			var reference *Answer
			if json.Unmarshal([]byte(raw), &reference) == nil {
				t.Fatalf("json.Unmarshal accepts %q, so there is nothing here to preserve", raw)
			}
			if _, err := cp.db.ExecContext(ctx, `UPDATE checkpoints SET answer = ?`, raw); err != nil {
				t.Fatalf("corrupting the row: %v", err)
			}
			if _, err := cp.Latest(ctx, "t1"); err == nil {
				t.Errorf("loading an answer column that is not one JSON document should fail")
			}
		})
	}
}
