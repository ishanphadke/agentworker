package engine

import (
	"errors"
	"fmt"
	"sort"
)

// State holds the values of a run's channels. Nodes never call each other,
// so this is the only thing that passes between them.
//
// A State is not safe for concurrent use. Nodes in one super-step run
// together and each returns its writes, which Merge folds in afterwards.
// Nothing writes to shared State while nodes are running.
type State struct {
	values map[string]any
}

// NewState returns state with every declared channel at its zero value, so
// a node reading a channel nobody has written yet gets something of the
// right shape instead of nil.
func NewState(channels []Channel) *State {
	s := &State{values: make(map[string]any, len(channels))}
	for _, c := range channels {
		s.values[c.Name] = zeroValue(c.Type)
	}
	return s
}

func zeroValue(t ChannelType) any {
	switch t {
	case TypeString:
		return ""
	case TypeInteger:
		return 0
	case TypeNumber:
		return 0.0
	case TypeBoolean:
		return false
	case TypeArray:
		return []any{}
	case TypeObject:
		return map[string]any{}
	}
	return nil
}

// Get returns a channel's current value.
func (s *State) Get(channel string) (any, bool) {
	v, ok := s.values[channel]
	return v, ok
}

// Clone returns a deep enough copy that the original is unaffected by
// writes to the copy. Checkpointing takes one of these, so a resumed run
// cannot be corrupted by whatever the live run does next.
func (s *State) Clone() *State {
	out := &State{values: make(map[string]any, len(s.values))}
	for k, v := range s.values {
		out.values[k] = cloneValue(v)
	}
	return out
}

func cloneValue(v any) any {
	switch t := v.(type) {
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = cloneValue(e)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, e := range t {
			out[k] = cloneValue(e)
		}
		return out
	}
	return v
}

// Writes is what one node produced in a step, keyed by channel.
type Writes map[string]any

// Merge folds the writes from one super-step into state, applying each
// channel's reducer.
//
// writes is keyed by node id so conflicts can name who collided. Nodes are
// applied in a stable order, since a map would otherwise make the result
// depend on Go's randomized iteration and a run would not be reproducible.
//
// A channel written by more than one node in the same step is an error
// unless its reducer can combine the writes. replace cannot, because there
// is no principled way to pick a winner, and silently dropping one is how
// a voting graph loses two thirds of its samples.
func (s *State) Merge(channels []Channel, writes map[string]Writes) error {
	byName := make(map[string]Channel, len(channels))
	for _, c := range channels {
		byName[c.Name] = c
	}

	nodes := make([]string, 0, len(writes))
	for id := range writes {
		nodes = append(nodes, id)
	}
	sort.Strings(nodes)

	// writers records who has written each channel this step, so a
	// conflict can name the nodes involved.
	writers := map[string][]string{}
	var errs []error

	for _, node := range nodes {
		for _, name := range sortedWriteKeys(writes[node]) {
			value := writes[node][name]

			c, known := byName[name]
			if !known {
				errs = append(errs, fmt.Errorf("node %q wrote channel %q, which the graph does not declare", node, name))
				continue
			}

			if prior := writers[name]; len(prior) > 0 && c.Reducer == ReducerReplace {
				errs = append(errs, fmt.Errorf(
					"channel %q was written by %v and %q in one step, and its replace reducer cannot combine them",
					name, prior, node))
				continue
			}
			writers[name] = append(writers[name], node)

			merged, err := reduce(c, s.values[name], value)
			if err != nil {
				errs = append(errs, fmt.Errorf("node %q writing channel %q: %w", node, name, err))
				continue
			}
			s.values[name] = merged
		}
	}

	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return nil
}

func sortedWriteKeys(w Writes) []string {
	out := make([]string, 0, len(w))
	for k := range w {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// reduce combines an incoming write with the value already in a channel.
func reduce(c Channel, current, incoming any) (any, error) {
	switch c.Reducer {
	case ReducerReplace:
		return incoming, nil

	case ReducerAppend:
		existing, ok := current.([]any)
		if !ok {
			existing = []any{}
		}
		// Appending a list extends by its elements, and appending a
		// single value extends by one. Without this a node that produced
		// several items would nest them.
		if items, ok := incoming.([]any); ok {
			return append(append([]any{}, existing...), items...), nil
		}
		return append(append([]any{}, existing...), incoming), nil

	case ReducerAdd:
		return add(current, incoming)
	}
	return nil, fmt.Errorf("unknown reducer %v", c.Reducer)
}

// add sums numbers, staying with integers when both sides are integers so
// a counter does not drift into floating point.
func add(current, incoming any) (any, error) {
	ci, currentIsInt := toInt(current)
	ii, incomingIsInt := toInt(incoming)
	if currentIsInt && incomingIsInt {
		return ci + ii, nil
	}

	cf, currentIsNum := toFloat(current)
	if !currentIsNum {
		return nil, fmt.Errorf("cannot add to %T", current)
	}
	inf, incomingIsNum := toFloat(incoming)
	if !incomingIsNum {
		return nil, fmt.Errorf("cannot add %T", incoming)
	}
	return cf + inf, nil
}

func toInt(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	}
	return 0, false
}

func toFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case float64:
		return n, true
	case float32:
		return float64(n), true
	}
	return 0, false
}
