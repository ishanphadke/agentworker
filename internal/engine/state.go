package engine

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strconv"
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

// Clone returns a copy nothing can reach through the original: a write
// through one is invisible through the other, however deep it goes.
//
// Three things rest on that. Checkpointing takes a copy, so a resumed run
// cannot be corrupted by whatever the live run does next. Every node in a
// super-step reads a copy, so a node that changes what it was handed
// cannot reach what its siblings are reading. And a retry starts from a
// copy taken before the first attempt, so a failing attempt cannot hand
// its leftovers down to its own retry. Each is worth exactly as far as
// the copy reaches, which is why this reaches all the way.
func (s *State) Clone() *State {
	out := &State{values: make(map[string]any, len(s.values))}
	var c cloner
	for k, v := range s.values {
		out.values[k] = c.value(v)
	}
	return out
}

// cloner copies values, remembering what it has already copied.
//
// One cloner covers a whole State, so a value two channels both hold is
// one value in the copy too, and a value that reaches itself is copied
// once instead of forever. seen is made when the first such value is met,
// which is never for a state that has been through JSON.
//
// The two shapes value handles without reflection are not tracked, so a
// []any or a map[string]any holding itself still recurses until the stack
// runs out, which is what it did before any of this. Tracking them would
// cost the common path a lookup per container to catch a value neither
// store could ever have written back, since both encode channel values as
// JSON and JSON refuses a cycle.
type cloner struct {
	seen map[reference]reflect.Value
}

// reference identifies a value more than one path can reach. Type and
// address name a pointer or a map. A slice needs its length and capacity
// as well, since a sub-slice shares its array's address and is a
// different value.
type reference struct {
	typ      reflect.Type
	addr     uintptr
	len, cap int
}

// value copies v and everything v can reach.
//
// The type switch is the whole of it for a state that came out of a
// checkpoint, since JSON decodes into these shapes and nothing else. A
// live run is not confined to them: reduce's replace returns the incoming
// write verbatim, so a Runner returning a []string, a map[string]string
// or a struct pointer in Writes puts that value in a channel, where it
// stays until a resume decodes the state back into JSON shapes.
// Reflection is what copies those, and it costs nothing until one turns
// up.
//
// The alternative was a round trip through JSON, which reaches everything
// too. It was not taken because it does not copy a value, it replaces it:
// a Runner's []string comes back a []any and its ints come back float64s,
// so a Runner that wrote a value and read it back one step later would
// find a different one, and the reducer arithmetic toInt is careful about
// would change under a live run. Reflection returns what was put in.
func (c *cloner) value(v any) any {
	switch t := v.(type) {
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = c.value(e)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, e := range t {
			out[k] = c.value(e)
		}
		return out
	case nil, bool, string, int, int64, float64:
		return v
	}
	return c.reflected(reflect.ValueOf(v)).Interface()
}

// reflected copies a value of any other shape.
//
// A kind with nothing to share is returned as it is, which covers the
// numbers and strings as well as the three that have no copy: a channel,
// a function and an unsafe pointer are carried over. Nothing can put one
// of those in state and keep it, since both stores encode channel values
// as JSON and JSON refuses all three, so the value was not going to
// survive its own step either way.
//
// A struct is copied whole first and then field by field, so the
// unexported fields reflect cannot write are at least carried across.
// They keep whatever they shared, which is the one place this stops short
// of a full copy, and it is the price of not reaching into another
// package's invariants with unsafe.
func (c *cloner) reflected(v reflect.Value) reflect.Value {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return v
		}
		key := reference{typ: v.Type(), addr: v.Pointer()}
		if done, ok := c.seen[key]; ok {
			return done
		}
		out := reflect.New(v.Type().Elem())
		c.mark(key, out)
		out.Elem().Set(c.reflected(v.Elem()))
		return out

	case reflect.Slice:
		if v.IsNil() {
			return v
		}
		key := reference{typ: v.Type(), addr: v.Pointer(), len: v.Len(), cap: v.Cap()}
		if done, ok := c.seen[key]; ok {
			return done
		}
		out := reflect.MakeSlice(v.Type(), v.Len(), v.Cap())
		c.mark(key, out)
		for i := range v.Len() {
			out.Index(i).Set(c.reflected(v.Index(i)))
		}
		return out

	case reflect.Map:
		if v.IsNil() {
			return v
		}
		key := reference{typ: v.Type(), addr: v.Pointer()}
		if done, ok := c.seen[key]; ok {
			return done
		}
		out := reflect.MakeMapWithSize(v.Type(), v.Len())
		c.mark(key, out)
		// The key is carried over rather than copied. A map key is
		// comparable, so in every shape a channel can hold it is a
		// string, a number, a bool or an array or struct of those, none
		// of which anything can write through. Copying a pointer key
		// would make the copy a map the original's keys cannot look
		// anything up in.
		for it := v.MapRange(); it.Next(); {
			out.SetMapIndex(it.Key(), c.reflected(it.Value()))
		}
		return out

	case reflect.Array:
		out := reflect.New(v.Type()).Elem()
		for i := range v.Len() {
			out.Index(i).Set(c.reflected(v.Index(i)))
		}
		return out

	case reflect.Struct:
		out := reflect.New(v.Type()).Elem()
		out.Set(v)
		for i := range v.NumField() {
			if v.Type().Field(i).IsExported() {
				out.Field(i).Set(c.reflected(v.Field(i)))
			}
		}
		return out

	case reflect.Interface:
		if v.IsNil() {
			return v
		}
		out := reflect.New(v.Type()).Elem()
		// Back through value rather than straight on, so a []any or a
		// map[string]any inside a typed value takes the switch above
		// instead of being walked field by field.
		if inner := c.value(v.Interface()); inner != nil {
			out.Set(reflect.ValueOf(inner))
		}
		return out
	}
	return v
}

func (c *cloner) mark(key reference, copied reflect.Value) {
	if c.seen == nil {
		c.seen = map[reference]reflect.Value{}
	}
	c.seen[key] = copied
}

// Writes is what one node produced in a step, keyed by channel.
type Writes map[string]any

// Several is one node's several writes to one channel in one step, in the
// order it made them. Merge folds each through the channel's reducer in
// turn, as if each had been written on its own: append collects every one,
// replace keeps the last, and add sums them.
//
// It exists for an agent node, whose loop can call one tool several times
// before the node returns. A node returns one value per channel, and the
// loop cannot pick that value itself, since collecting the results is
// right for an append channel and keeping the last is right for a replace
// one, and a Runner is never shown the graph's reducers.
//
// It is still one node's write, so it does not count as a second writer
// of a replace channel in the same step. It never reaches the state
// itself: what Merge stores is what the reducer made of its elements.
type Several []any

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
	if several, ok := incoming.(Several); ok {
		for _, v := range several {
			merged, err := reduce(c, current, v)
			if err != nil {
				return nil, err
			}
			current = merged
		}
		return current, nil
	}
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

// toInt reports the integer v carries, whichever numeric type is carrying
// it.
//
// One value reaches this reducer as more than one Go type. A live run
// writes an int, a checkpoint reload hands back an int64 or a float64
// depending on what the stored digits name, and a model's tool call
// arrives as a float64. Keying the arithmetic on the type would make the
// same channel add differently before and after a resume, which is the
// hazard internal/engine/sqlite.go's decode comment describes: a counter
// that stayed exact live would drift into floating point once the run had
// been interrupted, or the other way around.
//
// A non-integral float64 is still not an integer. It falls through to the
// float path, where 1.5 belongs.
func toInt(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return narrowInt(n)
	case float64:
		return integerValue(n, 64)
	case float32:
		return integerValue(float64(n), 32)
	}
	return 0, false
}

// integerValue reports the integer a float stands for, and whether it has
// one. bits is the width the value was carried in, since that is what
// decides the decimal it is stored as.
//
// The integer is the one the shortest decimal that reproduces f names, not
// f's exact value, because that decimal is what encoding/json writes for
// it and therefore what a checkpoint reload reads back. 2^62 is stored as
// 4611686018427388000, so that, and not 4611686018427387904, is the number
// a resumed run adds to. The two differ by less than the float64's own
// spacing, so neither reading loses information the value held; only
// agreeing on one of them keeps a resumed counter equal to a live one.
func integerValue(f float64, bits int) (int, bool) {
	// A fraction has no integer form, and finding that out here is cheaper
	// than formatting and parsing it. NaN fails this comparison against
	// itself and the infinities fail to parse, so neither reaches the
	// conversion whichever way it goes.
	if f != math.Trunc(f) {
		return 0, false
	}
	n, err := strconv.ParseInt(strconv.FormatFloat(f, 'f', -1, bits), 10, 64)
	if err != nil {
		return 0, false
	}
	return narrowInt(n)
}

// narrowInt converts to the int the reducer sums in, refusing a value the
// build's int cannot hold rather than truncating to whatever fits.
// modernc.org/sqlite is pure Go, so a 32-bit build is a real target, and
// there a truncated counter would come back as a small or negative number
// nobody wrote. Refusing sends the addition down the float path instead,
// which loses precision the same way on both sides of a checkpoint and so
// keeps a live run and a resumed one in step.
func narrowInt(n int64) (int, bool) {
	if int64(int(n)) != n {
		return 0, false
	}
	return int(n), true
}

// toFloat is the fallback path's mirror of toInt, and needs no narrowing
// of its own: every conversion here widens. An int64 past 2^53 loses
// precision on its way to a float64, but it loses the same precision
// whichever type was carrying it, so the two sides of a checkpoint still
// agree.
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
