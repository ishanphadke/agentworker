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
