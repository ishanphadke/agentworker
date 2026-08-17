package functions

import (
	"fmt"
	"math"
)

// State values round-trip through JSON once a checkpoint has been saved and
// reloaded, which turns every number into a float64 regardless of the
// channel's declared type. The numeric helpers below accept int, int64, and
// float64 so a builtin behaves the same on a fresh run and a resumed one.

func argString(args map[string]any, name string) (string, error) {
	v, ok := args[name]
	if !ok {
		return "", fmt.Errorf("missing arg %q", name)
	}
	s, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("arg %q is %T, want a string", name, v)
	}
	return s, nil
}

func argFloat(args map[string]any, name string) (float64, error) {
	v, ok := args[name]
	if !ok {
		return 0, fmt.Errorf("missing arg %q", name)
	}
	f, ok := toFloat(v)
	if !ok {
		return 0, fmt.Errorf("arg %q is %T, want a number", name, v)
	}
	if !finite(f) {
		return 0, fmt.Errorf("arg %q is %v, want a finite number", name, f)
	}
	return f, nil
}

// argInt takes the same numbers argFloat does and additionally requires one
// an int holds exactly. Rounding 2.5 down to 2, or clamping 1e300 to the
// largest int, hands the builtin a count nobody wrote and the run carries on
// routing as though it were real.
func argInt(args map[string]any, name string) (int, error) {
	f, err := argFloat(args, name)
	if err != nil {
		return 0, err
	}
	if f != math.Trunc(f) {
		return 0, fmt.Errorf("arg %q is %v, want a whole number", name, f)
	}
	// The ceiling is exclusive: math.MaxInt rounds up when it converts to a
	// float64 for this comparison, so an inclusive bound would admit one
	// value no int can hold. Refusing a count at the very top of the range
	// costs nothing, since one that large is not a count.
	if f < math.MinInt || f >= math.MaxInt {
		return 0, fmt.Errorf("arg %q is %v, which is too large for an int", name, f)
	}
	return int(f), nil
}

func argSlice(args map[string]any, name string) ([]any, error) {
	v, ok := args[name]
	if !ok {
		return nil, fmt.Errorf("missing arg %q", name)
	}
	s, ok := v.([]any)
	if !ok {
		return nil, fmt.Errorf("arg %q is %T, want an array", name, v)
	}
	return s, nil
}

func argStringSlice(args map[string]any, name string) ([]string, error) {
	items, err := argSlice(args, name)
	if err != nil {
		return nil, err
	}
	out := make([]string, len(items))
	for i, it := range items {
		s, ok := it.(string)
		if !ok {
			return nil, fmt.Errorf("arg %q element %d is %T, want a string", name, i, it)
		}
		out[i] = s
	}
	return out, nil
}

// field reads one key out of an array element, which every reference to a
// channel of objects (files, quotes, line items) needs before it can pull
// out the specific field a builtin cares about.
func field(item any, key string) (any, error) {
	m, ok := item.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("element is %T, want an object", item)
	}
	v, ok := m[key]
	if !ok {
		return nil, fmt.Errorf("object has no field %q", key)
	}
	return v, nil
}

func fieldString(item any, key string) (string, error) {
	v, err := field(item, key)
	if err != nil {
		return "", err
	}
	s, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("field %q is %T, want a string", key, v)
	}
	return s, nil
}

func fieldFloat(item any, key string) (float64, error) {
	v, err := field(item, key)
	if err != nil {
		return 0, err
	}
	f, ok := toFloat(v)
	if !ok {
		return 0, fmt.Errorf("field %q is %T, want a number", key, v)
	}
	if !finite(f) {
		return 0, fmt.Errorf("field %q is %v, want a finite number", key, f)
	}
	return f, nil
}

func fieldBool(item any, key string) (bool, error) {
	v, err := field(item, key)
	if err != nil {
		return false, err
	}
	b, ok := v.(bool)
	if !ok {
		return false, fmt.Errorf("field %q is %T, want a bool", key, v)
	}
	return b, nil
}

func toFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	}
	return 0, false
}

// finite reports whether f is a number a builtin can compare against
// another. NaN and the infinities compare false against everything, so an
// unguarded scan for the lowest price keeps a NaN one and reports it as the
// winner, and a NaN total reports a mismatch it never measured.
func finite(f float64) bool {
	return !math.IsNaN(f) && !math.IsInf(f, 0)
}
