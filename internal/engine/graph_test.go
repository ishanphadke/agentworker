package engine

import (
	"testing"
	"time"
)

func TestNodeKindZeroValueIsInvalid(t *testing.T) {
	var k NodeKind
	if k != KindInvalid {
		t.Fatalf("zero NodeKind = %v, want KindInvalid: a node with no kind must be rejected", k)
	}
	if k.Runtime() {
		t.Error("KindInvalid must not be runnable")
	}
}

func TestNodeKindString(t *testing.T) {
	tests := []struct {
		k    NodeKind
		want string
	}{
		{KindInvalid, "invalid"},
		{KindFunction, "function"},
		{KindTool, "tool"},
		{KindModel, "model"},
		{KindAgent, "agent"},
		{KindHuman, "human"},
		{KindSubgraph, "subgraph"},
		{NodeKind(99), "NodeKind(99)"},
	}
	for _, tt := range tests {
		if got := tt.k.String(); got != tt.want {
			t.Errorf("NodeKind(%d).String() = %q, want %q", int(tt.k), got, tt.want)
		}
	}
}

// Subgraph is the one kind the executor never sees, because inlining
// removes it at load.
func TestOnlySubgraphIsNotRuntime(t *testing.T) {
	runtime := []NodeKind{KindFunction, KindTool, KindModel, KindAgent, KindHuman}
	for _, k := range runtime {
		if !k.Runtime() {
			t.Errorf("%v should be a runtime kind", k)
		}
	}
	if KindSubgraph.Runtime() {
		t.Error("subgraph must not be a runtime kind: inlining removes it before execution")
	}
}

func TestReducerZeroValueIsReplace(t *testing.T) {
	var r Reducer
	if r != ReducerReplace {
		t.Fatalf("zero Reducer = %v, want ReducerReplace: a channel declaring no reducer replaces", r)
	}
}

func TestReducerString(t *testing.T) {
	tests := []struct {
		r    Reducer
		want string
	}{
		{ReducerReplace, "replace"},
		{ReducerAppend, "append"},
		{ReducerAdd, "add"},
		{Reducer(9), "Reducer(9)"},
	}
	for _, tt := range tests {
		if got := tt.r.String(); got != tt.want {
			t.Errorf("Reducer(%d).String() = %q, want %q", int(tt.r), got, tt.want)
		}
	}
}

func TestChannelTypeZeroValueIsInvalid(t *testing.T) {
	var c ChannelType
	if c != TypeInvalid {
		t.Fatalf("zero ChannelType = %v, want TypeInvalid", c)
	}
}

func TestChannelTypeString(t *testing.T) {
	tests := []struct {
		c    ChannelType
		want string
	}{
		{TypeInvalid, "invalid"},
		{TypeString, "string"},
		{TypeInteger, "integer"},
		{TypeNumber, "number"},
		{TypeBoolean, "boolean"},
		{TypeArray, "array"},
		{TypeObject, "object"},
		{ChannelType(42), "ChannelType(42)"},
	}
	for _, tt := range tests {
		if got := tt.c.String(); got != tt.want {
			t.Errorf("ChannelType(%d).String() = %q, want %q", int(tt.c), got, tt.want)
		}
	}
}

// The ceiling in DESIGN.md: three retries per entry with three entries
// allowed means a node runs at most nine times in a run.
func TestRetryPolicyAttempts(t *testing.T) {
	tests := []struct {
		name string
		p    RetryPolicy
		want int
	}{
		{"design example", RetryPolicy{PerEntry: 3, MaxEntries: 3}, 9},
		{"single attempt", RetryPolicy{PerEntry: 1, MaxEntries: 1}, 1},
		{"no entries allowed", RetryPolicy{PerEntry: 3, MaxEntries: 0}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.p.Attempts(); got != tt.want {
				t.Errorf("Attempts() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestExpiryDefault(t *testing.T) {
	var zero Expiry
	if !zero.Default() {
		t.Error("zero Expiry should defer to the global default")
	}
	if (Expiry{Never: true}).Default() {
		t.Error("an explicit never is not the default")
	}
	if (Expiry{After: 24 * time.Hour}).Default() {
		t.Error("an explicit duration is not the default")
	}
}

func TestRetentionPolicyString(t *testing.T) {
	if got := RetainReportOnly.String(); got != "report_only" {
		t.Errorf("RetainReportOnly = %q", got)
	}
	if got := RetainKeepAll.String(); got != "keep_all" {
		t.Errorf("RetainKeepAll = %q", got)
	}
}

// Failure keeps everything, so the two outcomes cannot share one zero
// value. Loading applies these explicitly.
func TestDefaultRetentionDiffersByOutcome(t *testing.T) {
	d := DefaultRetention()
	if d.OnSuccess != RetainReportOnly {
		t.Errorf("OnSuccess = %v, want report_only", d.OnSuccess)
	}
	if d.OnFailure != RetainKeepAll {
		t.Errorf("OnFailure = %v, want keep_all", d.OnFailure)
	}
}

func testGraph() *Graph {
	return &Graph{
		Version: "v1",
		Name:    "daily-briefing",
		Entry:   "check",
		Channels: []Channel{
			{Name: "query", Type: TypeString},
			{Name: "messages", Type: TypeArray, Reducer: ReducerAppend},
		},
		Nodes: []Node{
			{ID: "check", Kind: KindFunction, Routes: []string{"ok", "error"},
				Function: &FunctionNode{Fn: "validate_draft"}},
			{ID: "publish", Kind: KindTool, Tool: &ToolNode{Tool: "web_fetch"}},
		},
		Edges: []Edge{
			{From: "check", Routes: map[string][]string{
				"ok":       {"publish"},
				ErrorRoute: {"publish"},
			}},
		},
		Retention: DefaultRetention(),
	}
}

func TestGraphLookups(t *testing.T) {
	g := testGraph()

	n, ok := g.Node("check")
	if !ok || n.Kind != KindFunction {
		t.Fatalf("Node(check) = %v, %v", n, ok)
	}
	if _, ok := g.Node("missing"); ok {
		t.Error("Node should report missing ids")
	}

	c, ok := g.Channel("messages")
	if !ok || c.Reducer != ReducerAppend {
		t.Fatalf("Channel(messages) = %v, %v", c, ok)
	}
	if _, ok := g.Channel("nope"); ok {
		t.Error("Channel should report missing names")
	}

	e, ok := g.Edge("check")
	if !ok || len(e.Routes["ok"]) != 1 || e.Routes["ok"][0] != "publish" {
		t.Fatalf("Edge(check) = %v, %v", e, ok)
	}
	if _, ok := g.Edge("publish"); ok {
		t.Error("Edge should report nodes with no outgoing edge")
	}
}

// A label naming several targets is how the format expresses fan-out. One
// target is a branch, several are a fork that runs in one super-step.
func TestEdgeFanOut(t *testing.T) {
	branch := Edge{From: "route", Routes: map[string][]string{
		"simple": {"small_model"},
		"hard":   {"big_model"},
	}}
	if branch.FansOut() {
		t.Error("one target per label is a branch, not a fork")
	}

	fork := Edge{From: "start", Routes: map[string][]string{
		"go": {"sample_a", "sample_b", "sample_c"},
	}}
	if !fork.FansOut() {
		t.Error("a label with several targets is a fork")
	}
	targets, ok := fork.Targets("go")
	if !ok || len(targets) != 3 {
		t.Fatalf("Targets(go) = %v, %v, want 3 targets", targets, ok)
	}
	if _, ok := fork.Targets("missing"); ok {
		t.Error("Targets should report an undeclared label")
	}
}

// Lookups return pointers into the graph so callers can read node config
// without copying. Confirm they alias rather than copy.
func TestGraphNodeReturnsPointerIntoGraph(t *testing.T) {
	g := testGraph()
	n, _ := g.Node("check")
	n.Retry.PerEntry = 3
	if g.Nodes[0].Retry.PerEntry != 3 {
		t.Error("Node should return a pointer into the graph, not a copy")
	}
}

// Document order is preserved because the visual builder and the YAML file
// have to round-trip without reordering the user's nodes.
func TestGraphPreservesDocumentOrder(t *testing.T) {
	g := testGraph()
	if g.Nodes[0].ID != "check" || g.Nodes[1].ID != "publish" {
		t.Errorf("node order changed: %s, %s", g.Nodes[0].ID, g.Nodes[1].ID)
	}
	if g.Channels[0].Name != "query" || g.Channels[1].Name != "messages" {
		t.Errorf("channel order changed: %s, %s", g.Channels[0].Name, g.Channels[1].Name)
	}
}
