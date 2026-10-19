package agents

import (
	"fmt"
	"slices"
	"sort"

	"github.com/ishanphadke/agentworker/internal/engine"
)

var (
	_ engine.Contract  = (*Runner)(nil)
	_ engine.Diagnoser = (*Runner)(nil)
)

// keep files the results of one call that the node's outputs map names,
// under the graph's channel each is mapped to. A result it does not name
// stays out of state: it has already reached the model through the
// conversation and the operator through the transcript, and neither
// needs it checkpointed (see engine.AgentNode.Outputs).
//
// Every result is kept, in call order, rather than the last one per
// channel. Which of them the channel ends up holding is its reducer's to
// say, and the loop is never shown the reducer: see writes.
func (p *Park) keep(n *engine.Node, writes engine.Writes) {
	for _, written := range sortedChannels(writes) {
		channel, mapped := n.Agent.Outputs[written]
		if !mapped {
			continue
		}
		if p.Outputs == nil {
			p.Outputs = map[string][]any{}
		}
		p.Outputs[channel] = append(p.Outputs[channel], writes[written])
	}
}

// writes is what the node returns: each mapped channel's results as one
// engine.Several, so the merge folds them through the channel's reducer
// one at a time. An append channel collects every result and a replace
// channel holds the last, which is what each would have done had every
// call been merged on its own. Nil when nothing mapped was written.
func (p *Park) writes() engine.Writes {
	if len(p.Outputs) == 0 {
		return nil
	}
	out := make(engine.Writes, len(p.Outputs))
	for channel, results := range p.Outputs {
		out[channel] = engine.Several(slices.Clone(results))
	}
	return out
}

// RequiredArgs implements engine.Contract. An agent node maps no
// arguments, since its prompt is the whole of what its loop starts from,
// so this is empty for every agent node. It is non-nil anyway, because nil
// is how a Contract says it has no implementation for a node at all.
func (r *Runner) RequiredArgs(n *engine.Node) []string {
	if n == nil || n.Agent == nil {
		return nil
	}
	return []string{}
}

// Writes implements engine.Contract, naming the channels the node's
// outputs map onto and nothing else, which is exactly what keep lets
// through. Declaring them is what lets engine.ValidateContracts refuse a
// mapping onto a channel the graph does not declare, or onto an add
// channel, before the first node runs rather than at the merge after the
// loop has been paid for.
//
// Every write is absolute. A tool returns the value a channel should
// hold, never an amount to fold into a total (see tools.ToolRunner.Writes),
// and the loop passes it on unchanged.
//
// The Runner deliberately does not implement engine.CertainWriter. A
// mapped tool is one the model may call and may not, so nothing here is a
// write the node makes on every run.
func (r *Runner) Writes(n *engine.Node) map[string]engine.WriteKind {
	if n == nil || n.Agent == nil {
		return nil
	}
	out := make(map[string]engine.WriteKind, len(n.Agent.Outputs))
	for _, channel := range n.Agent.Outputs {
		out[channel] = engine.WriteAbsolute
	}
	return out
}

// Diagnose implements engine.Diagnoser, checking the node's outputs map
// against its tools (see diagnoseKeys) and the graph against the node
// (see diagnoseUnmapped).
func (r *Runner) Diagnose(g *engine.Graph, n *engine.Node, writers map[string][]string) []engine.Diagnostic {
	if n == nil || n.Agent == nil {
		return nil
	}
	return append(r.diagnoseKeys(n), r.diagnoseUnmapped(g, n, writers)...)
}

// diagnoseUnmapped warns about a channel the graph declares that one of
// the node's tools writes, that the node's outputs does not map, and that
// no node declares writing. That is the shape of a graph written before
// agent nodes stopped storing unmapped tool results: it declared the
// channel because the loop used to fill it. Now nothing does, and the
// state's zero value reaches whoever reads it as though it were data.
//
// A warning rather than an error, since the channel may be filled some
// way no Contract declares, such as --set or an undescribed builtin.
func (r *Runner) diagnoseUnmapped(g *engine.Graph, n *engine.Node, writers map[string][]string) []engine.Diagnostic {
	if g == nil {
		return nil
	}
	mapped := map[string]bool{}
	for key := range n.Agent.Outputs {
		mapped[key] = true
	}
	var out []engine.Diagnostic
	seen := map[string]bool{}
	for _, name := range n.Agent.Tools {
		t, ok := r.Tools.Tools.Get(name)
		if !ok {
			continue
		}
		for _, channel := range t.Channels {
			if seen[channel] || mapped[channel] || len(writers[channel]) > 0 {
				continue
			}
			seen[channel] = true
			if _, declared := g.Channel(channel); !declared {
				continue
			}
			out = append(out, engine.Diagnostic{Severity: engine.Warning, Node: n.ID, Message: fmt.Sprintf(
				"calls %s, which writes %q, and the graph declares channel %q, which no node writes: an agent node no longer stores a tool result its outputs does not map, so the channel keeps its zero value. Add \"outputs: {%s: %s}\" to the node to store it, or drop the channel if nothing needs it",
				name, channel, channel, channel, channel)})
		}
	}
	return out
}

// diagnoseKeys checks each key of the node's outputs map is a channel one
// of the node's tools writes, or the mapping would never fill anything and
// the run would succeed with the channel empty.
//
// A key no tool this registry can see writes is an error when every tool
// the node declares is registered and declares its channels, since then
// the answer is known. It is a warning when one is not: "agent validate"
// mounts no MCP servers, so a mounted tool is missing from the registry it
// checks against, and a tool that declares no channels says nothing about
// what it writes. Neither can be held against the graph.
func (r *Runner) diagnoseKeys(n *engine.Node) []engine.Diagnostic {
	if len(n.Agent.Outputs) == 0 {
		return nil
	}
	written := map[string]bool{}
	var unknown []string
	for _, name := range n.Agent.Tools {
		t, ok := r.Tools.Tools.Get(name)
		if !ok || len(t.Channels) == 0 {
			unknown = append(unknown, name)
			continue
		}
		for _, channel := range t.Channels {
			written[channel] = true
		}
	}

	keys := make([]string, 0, len(n.Agent.Outputs))
	for key := range n.Agent.Outputs {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	var out []engine.Diagnostic
	for _, key := range keys {
		if written[key] {
			continue
		}
		channel := n.Agent.Outputs[key]
		if len(unknown) > 0 {
			out = append(out, engine.Diagnostic{Severity: engine.Warning, Node: n.ID, Message: fmt.Sprintf(
				"maps tool result %q to channel %q, which no tool registered here writes, but %v are not registered here or declare no channels, so whether one of them writes it cannot be checked",
				key, channel, unknown)})
			continue
		}
		msg := fmt.Sprintf("maps tool result %q to channel %q, but none of its tools %v writes %q, so the channel would never be filled", key, channel, n.Agent.Tools, key)
		if t, ok := r.Tools.Tools.Get(key); ok && slices.Contains(n.Agent.Tools, key) {
			msg += fmt.Sprintf(". The key is the channel a tool writes rather than the tool's name, and %s writes %v", key, t.Channels)
		}
		out = append(out, engine.Diagnostic{Severity: engine.Error, Node: n.ID, Message: msg})
	}
	return out
}

func sortedChannels(w engine.Writes) []string {
	out := make([]string, 0, len(w))
	for k := range w {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
