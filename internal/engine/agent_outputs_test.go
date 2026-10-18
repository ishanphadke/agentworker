package engine

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func agentOutputsDef(state, outputs string) string {
	return `
version: v1
name: agent-outputs
entry: work
state:
` + state + `
nodes:
  work:
    kind: agent
    model: smart
    prompt: Read the files.
    tools: [read_file, list_directory]
` + outputs + `
    budget:
      tokens: 1000
`
}

func TestAnAgentNodeLoadsItsOutputs(t *testing.T) {
	g, err := Load([]byte(agentOutputsDef("  doc: string", "    outputs:\n      read_file: doc")), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	n, _ := g.Node("work")
	if want := map[string]string{"read_file": "doc"}; !reflect.DeepEqual(n.Agent.Outputs, want) {
		t.Errorf("outputs = %v, want %v", n.Agent.Outputs, want)
	}
}

// Load refuses what the graph alone shows is wrong, before any runner is
// asked: a channel nobody declared, and two tools' results competing for
// one replace channel.
func TestAgentOutputsAreCheckedAtLoad(t *testing.T) {
	cases := []struct {
		name, state, outputs, want string
	}{
		{"undeclared channel", "  doc: string", "    outputs:\n      read_file: notes", `writes tool result "read_file" to channel "notes", which the graph does not declare`},
		{"two results on one replace channel", "  doc: string", "    outputs:\n      read_file: doc\n      list_directory: doc", `maps tool results "list_directory" and "read_file" to the same replace channel "doc"`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Load([]byte(agentOutputsDef(c.state, c.outputs)), nil)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("Load error = %v, want one containing %q", err, c.want)
			}
		})
	}
}

// An append channel is the supported way to collect several tools'
// results in one place, as it is for several writers in one super-step.
func TestTwoAgentOutputsMayShareAnAppendChannel(t *testing.T) {
	def := agentOutputsDef("  seen: { type: array, reducer: append }", "    outputs:\n      read_file: seen\n      list_directory: seen")
	if _, err := Load([]byte(def), nil); err != nil {
		t.Errorf("Load: %v", err)
	}
}

// Several is folded through the reducer one element at a time: what one
// node's several writes leave is what that many separate writes would.
func TestSeveralIsFoldedOneWriteAtATime(t *testing.T) {
	channels := []Channel{
		{Name: "last", Type: TypeString},
		{Name: "all", Type: TypeArray, Reducer: ReducerAppend},
		{Name: "total", Type: TypeInteger, Reducer: ReducerAdd},
		{Name: "untouched", Type: TypeString},
	}
	s := NewState(channels)
	if err := s.Merge(channels, map[string]Writes{"seed": {"last": "z", "all": []any{"z"}, "total": 1, "untouched": "kept"}}); err != nil {
		t.Fatalf("seeding: %v", err)
	}
	err := s.Merge(channels, map[string]Writes{"agent": {
		"last":      Several{"a", "b"},
		"all":       Several{"a", []any{"b", "c"}},
		"total":     Several{2, 3},
		"untouched": Several{},
	}})
	if err != nil {
		t.Fatalf("Merge: %v", err)
	}
	want := map[string]any{"last": "b", "all": []any{"z", "a", "b", "c"}, "total": 6, "untouched": "kept"}
	for name, w := range want {
		if got, _ := s.Get(name); !reflect.DeepEqual(got, w) {
			t.Errorf("%s = %#v, want %#v", name, got, w)
		}
	}
}

// An agent node inside a subgraph maps its tools' results onto the
// subgraph's channels, and inlining carries them to the parent's like any
// other channel reference. The key is the tool's own channel name, which
// inlining leaves alone.
func TestInlineAppliesChannelMappingToAnAgentNode(t *testing.T) {
	const sub = `
version: v1
name: reader
entry: read
state:
  doc: string
nodes:
  read:
    kind: agent
    model: smart
    prompt: Read it.
    tools: [read_file]
    outputs: { read_file: doc }
    budget: { tokens: 100 }
`
	const parent = `
version: v1
name: parent
entry: fetch
state:
  brief: string
nodes:
  fetch:
    kind: subgraph
    source: reader.yaml
    outputs: { doc: brief }
`
	g, err := Load([]byte(parent), mapResolver{"reader.yaml": sub})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	n, ok := g.Node("fetch.read")
	if !ok {
		t.Fatal("inlined node missing")
	}
	if want := map[string]string{"read_file": "brief"}; !reflect.DeepEqual(n.Agent.Outputs, want) {
		t.Errorf("outputs = %v, want %v", n.Agent.Outputs, want)
	}
}

// What an agent node maps changes what it writes, so it is part of the
// fingerprint. An agent node that maps nothing encodes exactly as it did
// before the field existed, so a run parked under an older build can
// still be answered.
func TestFingerprintCoversAgentOutputsAndOnlyWhenSet(t *testing.T) {
	g := mustGraph(t, fingerprintGraph)
	n, _ := g.Node("research")
	encoded, err := json.Marshal(identityOf(*n))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "Outputs") {
		t.Errorf("an agent node with no outputs encodes %s, which changes every fingerprint stored before the field existed", encoded)
	}

	base := g.Fingerprint()
	n.Agent.Outputs = map[string]string{"read_file": "notes"}
	if g.Fingerprint() == base {
		t.Error("mapping an agent node's tool result left the fingerprint unchanged")
	}
}
