package functions

import (
	"math"
	"testing"
)

// A checkpoint round-trip turns every number into a float64, so an integer
// channel written as 3 comes back as 3.0 and has to keep working.
func TestArgIntAcceptsAnIntegralFloat(t *testing.T) {
	for _, v := range []any{3, int64(3), 3.0, float32(3)} {
		got, err := argInt(map[string]any{"n": v}, "n")
		if err != nil {
			t.Errorf("argInt(%#v): unexpected error: %v", v, err)
			continue
		}
		if got != 3 {
			t.Errorf("argInt(%#v) = %d, want 3", v, got)
		}
	}
}

// Truncating to the nearest int is worse than failing. The node routes on
// the truncated value and the run carries on as though the count were real.
func TestArgIntRejectsANumberAnIntCannotHold(t *testing.T) {
	for name, v := range map[string]any{
		"fraction":          2.5,
		"negative fraction": -2.5,
		"just under one":    0.9,
		"far above int64":   1e300,
		"far below int64":   -1e300,
		"two to the 63rd":   9223372036854775808.0,
		"nan":               math.NaN(),
		"positive infinity": math.Inf(1),
		"negative infinity": math.Inf(-1),
	} {
		t.Run(name, func(t *testing.T) {
			got, err := argInt(map[string]any{"n": v}, "n")
			if err == nil {
				t.Fatalf("argInt(%v) = %d with no error, want an error", v, got)
			}
		})
	}
}

func TestArgFloatRejectsANonFiniteNumber(t *testing.T) {
	for name, v := range map[string]any{
		"nan":               math.NaN(),
		"positive infinity": math.Inf(1),
		"negative infinity": math.Inf(-1),
	} {
		t.Run(name, func(t *testing.T) {
			got, err := argFloat(map[string]any{"n": v}, "n")
			if err == nil {
				t.Fatalf("argFloat(%v) = %v with no error, want an error", v, got)
			}
		})
	}
}

func TestFieldFloatRejectsANonFiniteNumber(t *testing.T) {
	item := map[string]any{"price": math.NaN()}
	got, err := fieldFloat(item, "price")
	if err == nil {
		t.Fatalf("fieldFloat = %v with no error, want an error", got)
	}
}

// A gate that opens because a count nobody wrote clamped to the largest int
// is the failure this whole file exists to prevent.
func TestAllChecksPassedRejectsACountThatIsNotACount(t *testing.T) {
	for name, passed := range map[string]any{
		"far above int64": 1e300,
		"fraction":        2.5,
		"infinity":        math.Inf(1),
	} {
		t.Run(name, func(t *testing.T) {
			w, route, err := allChecksPassed(map[string]any{"passed": passed, "required": 3})
			if err == nil {
				t.Fatalf("want an error, got writes=%v route=%q", w, route)
			}
		})
	}
}

func TestIncrementAttemptsRejectsACounterThatIsNotAWholeNumber(t *testing.T) {
	w, route, err := incrementAttempts(map[string]any{"attempts": 2.6, "limit": 3})
	if err == nil {
		t.Fatalf("want an error, got writes=%v route=%q", w, route)
	}
}

// A NaN price loses no comparison, so an unguarded scan keeps it and the
// vendor holding it wins on a price the graph then writes out as chosen.
func TestPickCheapestRejectsANonFinitePrice(t *testing.T) {
	quotes := []any{
		map[string]any{"vendor": "broken", "price": math.NaN()},
		map[string]any{"vendor": "good", "price": 10.0},
	}
	w, route, err := pickCheapest(map[string]any{"quotes": quotes})
	if err == nil {
		t.Fatalf("want an error, got writes=%v route=%q", w, route)
	}
	if _, ok := w["price"]; ok {
		t.Errorf("a failed pick must not write a price, got %v", w)
	}
}
