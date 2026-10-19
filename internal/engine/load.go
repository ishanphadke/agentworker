package engine

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/goccy/go-yaml"
)

// Load turns a definition into a graph that is ready to run.
//
// The three stages have to happen in order. Parsing produces a graph whose
// fields are individually legal. Inlining pastes in subgraphs, which is
// what makes their contents visible. Validation then checks the whole
// thing, including everything inlining just revealed. Running them out of
// order, or skipping one, produces a graph that looks fine and is not, so
// Load owns the sequence instead of leaving it to callers.
//
// r resolves the sources subgraph nodes name. It may be nil for a
// definition that has none, and a definition that has some gets a clear
// error rather than a panic.
// LoadStage names one of the three stages Load runs.
type LoadStage string

const (
	StageParse    LoadStage = "parse"
	StageInline   LoadStage = "inline"
	StageValidate LoadStage = "validate"
)

// LoadError reports which stage rejected a definition, so a caller can
// tell the three apart without running the stages itself. A tool that
// reports a bad definition wants to say whether the file is misspelled,
// names a subgraph it cannot find, or is wired wrongly, and those send a
// user to three different places. Reaching for the stages directly to
// learn that is what this exists to avoid: Load owns the sequence, and a
// caller that ran its own would keep accepting definitions the executor
// rejects the day the two drift apart.
//
// Error is the underlying stage's message unchanged, so a caller that does
// not care which stage failed reads exactly what it always did.
type LoadError struct {
	Stage LoadStage
	Err   error
}

func (e *LoadError) Error() string { return e.Err.Error() }

func (e *LoadError) Unwrap() error { return e.Err }

func Load(data []byte, r Resolver) (*Graph, error) {
	g, err := parse(data)
	if err != nil {
		return nil, &LoadError{Stage: StageParse, Err: err}
	}
	g, err = Inline(g, r)
	if err != nil {
		return nil, &LoadError{Stage: StageInline, Err: err}
	}
	if err := Validate(g); err != nil {
		return nil, &LoadError{Stage: StageValidate, Err: err}
	}
	return g, nil
}

// Parse reads a definition into a Graph without inlining its subgraphs or
// validating that it hangs together. It is what a Resolver needs: a
// subgraph is validated as part of whatever graph it gets pasted into, not
// on its own, so resolving one must stop short of Load's later stages.
//
// Reach for Load instead when the graph is meant to run or stand alone.
func Parse(data []byte) (*Graph, error) {
	return parse(data)
}

// parse reads a definition into a Graph without checking that it hangs
// together. It handles shape and spelling: unknown fields, unknown enum
// values, an unrecognized version, and the defaults the format documents.
//
// Every invalid enum is reported, joined into one error, so a user fixing a
// definition sees the whole list rather than one problem per attempt.
func parse(data []byte) (*Graph, error) {
	var w wireGraph
	if err := yaml.UnmarshalWithOptions(data, &w, yaml.Strict()); err != nil {
		return nil, fmt.Errorf("parsing definition: %w", err)
	}
	if w.Version != SchemaVersion {
		return nil, fmt.Errorf("version %q is not supported, this build reads %q", w.Version, SchemaVersion)
	}

	g := &Graph{
		Version:     w.Version,
		Name:        w.Name,
		Description: w.Description,
		Entry:       w.Entry,
		Retention:   DefaultRetention(),
	}
	var errs []error

	for _, name := range w.State.keys {
		c, err := w.State.channels[name].toChannel(name)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		g.Channels = append(g.Channels, c)
	}

	for _, id := range w.Nodes.keys {
		n, err := w.Nodes.nodes[id].toNode(id)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		g.Nodes = append(g.Nodes, n)
	}

	for _, from := range w.Edges.keys {
		e := Edge{From: from, Routes: map[string][]string{}}
		for label, t := range w.Edges.edges[from] {
			e.Routes[label] = t.targets
		}
		g.Edges = append(g.Edges, e)
	}

	if w.Retention != nil {
		if w.Retention.OnSuccess != "" {
			p, err := parseRetention(w.Retention.OnSuccess)
			if err != nil {
				errs = append(errs, fmt.Errorf("retention.on_success: %w", err))
			} else {
				g.Retention.OnSuccess = p
			}
		}
		if w.Retention.OnFailure != "" {
			p, err := parseRetention(w.Retention.OnFailure)
			if err != nil {
				errs = append(errs, fmt.Errorf("retention.on_failure: %w", err))
			} else {
				g.Retention.OnFailure = p
			}
		}
	}

	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return g, nil
}

// wireGraph mirrors the file format. It exists so the exported Graph types
// stay free of yaml tags and of the format's shorthands.
type wireGraph struct {
	Version     string         `yaml:"version"`
	Name        string         `yaml:"name"`
	Description string         `yaml:"description"`
	Entry       string         `yaml:"entry"`
	State       wireState      `yaml:"state"`
	Nodes       wireNodes      `yaml:"nodes"`
	Edges       wireEdges      `yaml:"edges"`
	Retention   *wireRetention `yaml:"retention"`
}

type wireRetention struct {
	OnSuccess string `yaml:"on_success"`
	OnFailure string `yaml:"on_failure"`
}

// wireState keeps key order, because document order has to survive a
// round-trip back to the file the user wrote and a plain map would lose it.
type wireState struct {
	keys     []string
	channels map[string]wireChannel
}

func (s *wireState) UnmarshalYAML(b []byte) error {
	var raw yaml.MapSlice
	if err := yaml.Unmarshal(b, &raw); err != nil {
		return err
	}
	s.channels = map[string]wireChannel{}
	for _, item := range raw {
		name := fmt.Sprint(item.Key)
		out, err := yaml.Marshal(item.Value)
		if err != nil {
			return err
		}
		var c wireChannel
		if err := yaml.Unmarshal(out, &c); err != nil {
			return fmt.Errorf("channel %q: %w", name, err)
		}
		s.keys = append(s.keys, name)
		s.channels[name] = c
	}
	return nil
}

// wireChannel accepts both forms the schema allows: a bare type string, or
// a mapping with an explicit reducer.
type wireChannel struct {
	Type    string `yaml:"type"`
	Reducer string `yaml:"reducer"`
}

func (c *wireChannel) UnmarshalYAML(b []byte) error {
	var shorthand string
	if err := yaml.Unmarshal(b, &shorthand); err == nil {
		c.Type = shorthand
		return nil
	}
	type plain wireChannel
	var p plain
	if err := yaml.UnmarshalWithOptions(b, &p, yaml.Strict()); err != nil {
		return err
	}
	*c = wireChannel(p)
	return nil
}

func (c wireChannel) toChannel(name string) (Channel, error) {
	t, err := parseChannelType(c.Type)
	if err != nil {
		return Channel{}, fmt.Errorf("channel %q: %w", name, err)
	}
	r := ReducerReplace
	if c.Reducer != "" {
		r, err = parseReducer(c.Reducer)
		if err != nil {
			return Channel{}, fmt.Errorf("channel %q: %w", name, err)
		}
	}
	return Channel{Name: name, Type: t, Reducer: r}, nil
}

type wireNodes struct {
	keys  []string
	nodes map[string]wireNode
}

func (n *wireNodes) UnmarshalYAML(b []byte) error {
	var raw yaml.MapSlice
	if err := yaml.Unmarshal(b, &raw); err != nil {
		return err
	}
	n.nodes = map[string]wireNode{}
	for _, item := range raw {
		id := fmt.Sprint(item.Key)
		out, err := yaml.Marshal(item.Value)
		if err != nil {
			return err
		}
		var node wireNode
		if err := yaml.UnmarshalWithOptions(out, &node, yaml.Strict()); err != nil {
			return fmt.Errorf("node %q: %w", id, err)
		}
		n.keys = append(n.keys, id)
		n.nodes[id] = node
	}
	return nil
}

type wireNode struct {
	Kind   string     `yaml:"kind"`
	Routes []string   `yaml:"routes"`
	Retry  *wireRetry `yaml:"retry"`
	Join   *wireJoin  `yaml:"join"`

	Fn   string            `yaml:"fn"`
	Args map[string]string `yaml:"args"`

	Tool string `yaml:"tool"`

	Model        string         `yaml:"model"`
	Prompt       string         `yaml:"prompt"`
	OutputSchema map[string]any `yaml:"output_schema"`

	Tools                []string    `yaml:"tools"`
	Budget               *wireBudget `yaml:"budget"`
	MaxConsecutiveErrors *int        `yaml:"max_consecutive_errors"`

	Expires string `yaml:"expires"`

	Source  string            `yaml:"source"`
	Inputs  map[string]string `yaml:"inputs"`
	Outputs map[string]string `yaml:"outputs"`
}

type wireRetry struct {
	PerEntry   int `yaml:"per_entry"`
	MaxEntries int `yaml:"max_entries"`
}

// wireJoin accepts the two forms a join declaration takes: a list of node
// ids to wait for, or the word "any".
type wireJoin struct {
	any  bool
	wait []string
}

func (j *wireJoin) UnmarshalYAML(b []byte) error {
	var s string
	if err := yaml.Unmarshal(b, &s); err == nil {
		if s != "any" {
			return fmt.Errorf("join %q must be a list of node ids or the word any", s)
		}
		j.any = true
		return nil
	}
	var ids []string
	if err := yaml.Unmarshal(b, &ids); err != nil {
		return fmt.Errorf("join must be a list of node ids or the word any: %w", err)
	}
	if len(ids) == 0 {
		return errors.New("join names no node ids")
	}
	j.wait = ids
	return nil
}

type wireBudget struct {
	Tokens int `yaml:"tokens"`
}

// allowedFields lists the config fields each kind accepts, beyond the ones
// every node has. The flat wireNode carries every kind's fields, so strict
// unmarshalling alone cannot tell that budget on a function node is a
// mistake. This table is what catches it.
var allowedFields = map[NodeKind]map[string]bool{
	KindFunction: {"fn": true, "args": true},
	KindTool:     {"tool": true, "args": true},
	KindModel:    {"model": true, "prompt": true, "inputs": true, "output_schema": true, "outputs": true},
	KindAgent:    {"model": true, "prompt": true, "tools": true, "budget": true, "max_consecutive_errors": true, "outputs": true},
	KindHuman:    {"prompt": true, "expires": true},
	KindSubgraph: {"source": true, "inputs": true, "outputs": true},
}

// setFields names the config fields this node actually carries.
func (w wireNode) setFields() []string {
	var out []string
	add := func(name string, set bool) {
		if set {
			out = append(out, name)
		}
	}
	add("fn", w.Fn != "")
	add("args", w.Args != nil)
	add("tool", w.Tool != "")
	add("model", w.Model != "")
	add("prompt", w.Prompt != "")
	add("output_schema", w.OutputSchema != nil)
	add("tools", w.Tools != nil)
	add("budget", w.Budget != nil)
	add("max_consecutive_errors", w.MaxConsecutiveErrors != nil)
	add("expires", w.Expires != "")
	add("source", w.Source != "")
	add("inputs", w.Inputs != nil)
	add("outputs", w.Outputs != nil)
	return out
}

func (w wireNode) toNode(id string) (Node, error) {
	kind, err := parseNodeKind(w.Kind)
	if err != nil {
		return Node{}, fmt.Errorf("node %q: %w", id, err)
	}

	allowed := allowedFields[kind]
	for _, f := range w.setFields() {
		if !allowed[f] {
			return Node{}, fmt.Errorf("node %q: field %q is not valid on a %s node", id, f, kind)
		}
	}

	// A subgraph node vanishes at inlining, replaced by the graph it
	// names. Whatever join means for it would have to survive that
	// rewrite, which the design leaves open, so v1 rejects it up front
	// rather than guessing.
	if w.Join != nil && kind == KindSubgraph {
		return Node{}, fmt.Errorf("node %q: join is not supported on a subgraph node yet", id)
	}

	// One attempt in one entry unless the node declares more, for every
	// kind. On an agent node a declaration is the author asserting the
	// node is safe to run again, which nothing here can check, so no
	// default may ever give one a second attempt (see RetryPolicy).
	n := Node{ID: id, Kind: kind, Routes: w.Routes, Retry: RetryPolicy{PerEntry: 1, MaxEntries: 1}}
	if w.Join != nil {
		n.Join = &Join{Any: w.Join.any, Wait: append([]string(nil), w.Join.wait...)}
	}
	if w.Retry != nil {
		if w.Retry.PerEntry > 0 {
			n.Retry.PerEntry = w.Retry.PerEntry
		}
		if w.Retry.MaxEntries > 0 {
			n.Retry.MaxEntries = w.Retry.MaxEntries
		}
	}

	switch kind {
	case KindFunction:
		n.Function = &FunctionNode{Fn: w.Fn, Args: w.Args}
	case KindTool:
		n.Tool = &ToolNode{Tool: w.Tool, Args: w.Args}
	case KindModel:
		n.Model = &ModelNode{Model: w.Model, Prompt: w.Prompt, Inputs: w.Inputs, OutputSchema: w.OutputSchema, Outputs: w.Outputs}
	case KindAgent:
		a := &AgentNode{Model: w.Model, Prompt: w.Prompt, Tools: w.Tools, Outputs: w.Outputs}
		if w.Budget != nil {
			a.Budget = Budget{Tokens: w.Budget.Tokens}
		}
		if w.MaxConsecutiveErrors != nil {
			// Zero is how the Go field spells "use the default", so a
			// zero written in the file would silently mean three. It is
			// refused here, where set and unset can still be told apart.
			if *w.MaxConsecutiveErrors < 1 {
				return Node{}, fmt.Errorf("node %q: max_consecutive_errors is %d, and must be a positive integer", id, *w.MaxConsecutiveErrors)
			}
			a.MaxConsecutiveErrors = *w.MaxConsecutiveErrors
		}
		n.Agent = a
	case KindHuman:
		e, err := parseExpiry(w.Expires)
		if err != nil {
			return Node{}, fmt.Errorf("node %q: %w", id, err)
		}
		n.Human = &HumanNode{Prompt: w.Prompt, Expiry: e}
	case KindSubgraph:
		n.Subgraph = &SubgraphNode{Source: w.Source, Inputs: w.Inputs, Outputs: w.Outputs}
	}
	return n, nil
}

type wireEdges struct {
	keys  []string
	edges map[string]map[string]wireTarget
}

func (e *wireEdges) UnmarshalYAML(b []byte) error {
	var raw yaml.MapSlice
	if err := yaml.Unmarshal(b, &raw); err != nil {
		return err
	}
	e.edges = map[string]map[string]wireTarget{}
	for _, item := range raw {
		from := fmt.Sprint(item.Key)
		out, err := yaml.Marshal(item.Value)
		if err != nil {
			return err
		}
		routes := map[string]wireTarget{}
		if err := yaml.Unmarshal(out, &routes); err != nil {
			return fmt.Errorf("edges from %q: %w", from, err)
		}
		e.keys = append(e.keys, from)
		e.edges[from] = routes
	}
	return nil
}

// wireTarget accepts one target id or a list of them. A list is a fork
// whose targets all activate in the next super-step.
type wireTarget struct {
	targets []string
}

func (t *wireTarget) UnmarshalYAML(b []byte) error {
	var one string
	if err := yaml.Unmarshal(b, &one); err == nil {
		t.targets = []string{one}
		return nil
	}
	var many []string
	if err := yaml.Unmarshal(b, &many); err != nil {
		return fmt.Errorf("target must be a node id or a list of node ids: %w", err)
	}
	t.targets = many
	return nil
}

func parseNodeKind(s string) (NodeKind, error) {
	switch s {
	case "":
		return KindInvalid, errors.New("missing kind")
	case "function":
		return KindFunction, nil
	case "tool":
		return KindTool, nil
	case "model":
		return KindModel, nil
	case "agent":
		return KindAgent, nil
	case "human":
		return KindHuman, nil
	case "subgraph":
		return KindSubgraph, nil
	}
	return KindInvalid, fmt.Errorf("unknown kind %q, want one of function, tool, model, agent, human, subgraph", s)
}

func parseReducer(s string) (Reducer, error) {
	switch s {
	case "replace":
		return ReducerReplace, nil
	case "append":
		return ReducerAppend, nil
	case "add":
		return ReducerAdd, nil
	}
	return ReducerReplace, fmt.Errorf("unknown reducer %q, want one of replace, append, add", s)
}

func parseChannelType(s string) (ChannelType, error) {
	switch s {
	case "":
		return TypeInvalid, errors.New("missing type")
	case "string":
		return TypeString, nil
	case "integer":
		return TypeInteger, nil
	case "number":
		return TypeNumber, nil
	case "boolean":
		return TypeBoolean, nil
	case "array":
		return TypeArray, nil
	case "object":
		return TypeObject, nil
	}
	return TypeInvalid, fmt.Errorf("unknown type %q, want one of string, integer, number, boolean, array, object", s)
}

// parseExpiry reads the human node's expires field. An empty value defers
// to the global default, which is what most nodes want.
func parseExpiry(s string) (Expiry, error) {
	switch s {
	case "":
		return Expiry{}, nil
	case "never":
		return Expiry{Never: true}, nil
	}

	unit := s[len(s)-1]
	n, err := strconv.Atoi(strings.TrimSuffix(s, string(unit)))
	if err != nil || n <= 0 {
		return Expiry{}, fmt.Errorf("expires %q must be a positive number followed by s, m, h, or d, or the word never", s)
	}
	var d time.Duration
	switch unit {
	case 's':
		d = time.Duration(n) * time.Second
	case 'm':
		d = time.Duration(n) * time.Minute
	case 'h':
		d = time.Duration(n) * time.Hour
	case 'd':
		d = time.Duration(n) * 24 * time.Hour
	default:
		return Expiry{}, fmt.Errorf("expires %q has unknown unit %q, want s, m, h, or d", s, string(unit))
	}
	return Expiry{After: d}, nil
}

func parseRetention(s string) (RetentionPolicy, error) {
	switch s {
	case "report_only":
		return RetainReportOnly, nil
	case "keep_all":
		return RetainKeepAll, nil
	}
	return RetainReportOnly, fmt.Errorf("unknown policy %q, want report_only or keep_all", s)
}
