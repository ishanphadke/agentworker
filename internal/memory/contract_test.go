package memory

import (
	"context"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// contractRegistry wraps the three memory tools in the dispatch table
// engine.ValidateContracts asks, which is the table a run would dispatch
// against.
func contractRegistry(t *testing.T, s *Store) *engine.Registry {
	t.Helper()
	tr := memToolRunner(t, s, &stubSearcher{}, mustDefaultRules(t, "research"), &toolSpyRecorder{})
	return engine.NewRegistry().Register(engine.KindTool, tr)
}

// Each memory tool declares the channels its handler writes, which is
// what a graph is checked against before it runs. The declaration is
// compared to what a real dispatch returns rather than to the constants
// alone, so a handler that grows a channel and forgets to declare it is
// caught here rather than by a run.
func TestMemoryToolsDeclareTheChannelsTheirHandlersWrite(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	if err := s.CreateGroup(ctx, "research"); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}

	cases := []struct {
		tool tools.Tool
		def  string
		seed map[string]any
		want []string
	}{
		{LoadMemoryTool(s), loadGraph, map[string]any{"group": "research"}, []string{ChannelBlocks, ChannelIndex}},
		{ReadMemoryTool(&stubSearcher{}), readGraph, map[string]any{"group": "research", "query": "q"}, []string{ChannelResults}},
		{UpdateMemoryTool(s, nil), updateBlockGraph, map[string]any{"group": "research", "tier": "block", "label": "alpha", "content": "first"}, []string{ChannelWrite}},
	}
	for _, c := range cases {
		t.Run(c.tool.Name, func(t *testing.T) {
			if !reflect.DeepEqual(c.tool.Channels, c.want) {
				t.Errorf("Channels = %v, want %v", c.tool.Channels, c.want)
			}

			// Dispatched through the executor rather than by calling the
			// handler directly, because a memory write needs the thread
			// id the engine puts in the context and there is no exported
			// way to put one there.
			tr := memToolRunner(t, s, &stubSearcher{}, mustDefaultRules(t, "research"), &toolSpyRecorder{})
			var got []string
			e, g, cp := memExecutor(t, c.def, tr)
			e.Runner = engine.RunnerFunc(func(ctx context.Context, n *engine.Node, st *engine.State) (engine.Result, error) {
				res, err := tr.Run(ctx, n, st)
				for name := range res.Writes {
					got = append(got, name)
				}
				return res, err
			})
			seedThread(t, cp, g, "t1", c.seed)
			if _, err := e.Run(ctx, "t1"); err != nil {
				t.Fatalf("Run: %v", err)
			}

			sort.Strings(got)
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("the call wrote %v, want the declared %v", got, c.want)
			}
		})
	}
}

// The acceptance case, over the real memory tools and the very graph
// TestUpdateMemoryFanOutOnReplaceChannelFailsRunAfterCommits pins the
// runtime failure of. That failure lands after both Dolt commits and
// bypasses either node's error route. Declaring the channels moves it to
// a diagnostic naming both writers and the channel, before anything runs.
func TestValidateContractsRejectsTheMemoryFanOutBeforeItRuns(t *testing.T) {
	s, _ := testStore(t)
	g, err := engine.Load([]byte(fanOutGraph("object")), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	var errs []engine.Diagnostic
	for _, d := range engine.ValidateContracts(g, contractRegistry(t, s)) {
		if d.Severity == engine.Error {
			errs = append(errs, d)
		}
	}
	if len(errs) != 1 {
		t.Fatalf("got %d errors, want 1: %v", len(errs), errs)
	}
	for _, want := range []string{"write_a", "write_b", ChannelWrite} {
		if !strings.Contains(errs[0].String(), want) {
			t.Errorf("diagnostic %q does not name %q", errs[0], want)
		}
	}
}

// The supported fan-out pattern has to keep validating, or the advice the
// channel docs give would produce a definition this refuses to load.
func TestValidateContractsAcceptsTheAppendMemoryFanOut(t *testing.T) {
	s, _ := testStore(t)
	g, err := engine.Load([]byte(fanOutGraph("{ type: array, reducer: append }")), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	for _, d := range engine.ValidateContracts(g, contractRegistry(t, s)) {
		if d.Severity == engine.Error {
			t.Errorf("append fan-out reported an error: %s", d)
		}
	}
}
