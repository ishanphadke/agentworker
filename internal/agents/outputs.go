package agents

import (
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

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
// (see diagnoseUnmapped and diagnoseUnused).
func (r *Runner) Diagnose(g *engine.Graph, n *engine.Node, writers map[string][]string) []engine.Diagnostic {
	if n == nil || n.Agent == nil {
		return nil
	}
	out := r.diagnoseKeys(n)
	if g == nil {
		return out
	}
	readers := engine.Readers(g)
	out = append(out, r.diagnoseUnmapped(g, n, writers, readers)...)
	return append(out, r.diagnoseUnused(g, n, writers, readers)...)
}

// unmappedResult is one tool the node calls and one channel it writes.
type unmappedResult struct {
	tool, channel string
}

// unmapped lists each channel the graph declares that one of the node's
// tools writes, that the node's outputs does not map, and that no node
// declares writing. That is the shape of a graph written before agent
// nodes stopped storing unmapped tool results: it declared the channel
// because the loop used to fill it, and now nothing does.
func (r *Runner) unmapped(g *engine.Graph, n *engine.Node, writers map[string][]string) []unmappedResult {
	var out []unmappedResult
	seen := map[string]bool{}
	for _, name := range n.Agent.Tools {
		t, ok := r.Tools.Tools.Get(name)
		if !ok {
			continue
		}
		for _, channel := range t.Channels {
			_, mapped := n.Agent.Outputs[channel]
			if seen[channel] || mapped || len(writers[channel]) > 0 {
				continue
			}
			seen[channel] = true
			if _, declared := g.Channel(channel); declared {
				out = append(out, unmappedResult{tool: name, channel: channel})
			}
		}
	}
	return out
}

// diagnoseUnmapped warns about each unmapped channel (see unmapped) that
// some node reads. The state's zero value reaches that reader as though
// it were data, so the warning names the outputs line that restores the
// write.
//
// A warning rather than an error, since the channel may be filled some
// way no Contract declares, such as --set or an undescribed builtin.
func (r *Runner) diagnoseUnmapped(g *engine.Graph, n *engine.Node, writers, readers map[string][]string) []engine.Diagnostic {
	var out []engine.Diagnostic
	for _, u := range r.unmapped(g, n, writers) {
		read := readers[u.channel]
		if len(read) == 0 {
			continue
		}
		verb := "reads"
		if len(read) > 1 {
			verb = "read"
		}
		out = append(out, engine.Diagnostic{Severity: engine.Warning, Node: n.ID, Message: fmt.Sprintf(
			"calls %s, which writes %q, and the graph declares channel %q, which %s %s and no node writes: an agent node no longer stores a tool result its outputs does not map, so the channel keeps its zero value. Add \"outputs: {%s: %s}\" to the node to store it",
			u.tool, u.channel, u.channel, quoteList("node", read), verb, u.channel, u.channel)})
	}
	return out
}

// diagnoseUnused says, once for the whole graph, which unmapped channels
// (see unmapped) no node reads either. Such a channel is declared, never
// written and never read, so it harms nothing and can simply be removed.
// One line rather than one per node and tool, because a graph written
// before agent nodes stopped storing unmapped results declared a channel
// per tool, and every agent calls most of them: the per-node form was
// dozens of lines saying one thing.
//
// The line is attached to the first agent node with such a channel, so
// the contract pass, which asks every node in turn, says it once.
func (r *Runner) diagnoseUnused(g *engine.Graph, n *engine.Node, writers, readers map[string][]string) []engine.Diagnostic {
	first := ""
	unused := map[string]bool{}
	for i := range g.Nodes {
		m := &g.Nodes[i]
		if m.Agent == nil {
			continue
		}
		for _, u := range r.unmapped(g, m, writers) {
			if len(readers[u.channel]) > 0 {
				continue
			}
			unused[u.channel] = true
			if first == "" {
				first = m.ID
			}
		}
	}
	if first != n.ID {
		return nil
	}
	channels := make([]string, 0, len(unused))
	for c := range unused {
		channels = append(channels, c)
	}
	sort.Strings(channels)
	pronoun := "it"
	if len(channels) > 1 {
		pronoun = "they"
	}
	return []engine.Diagnostic{{Severity: engine.Warning, Node: n.ID, Message: fmt.Sprintf(
		"calls tools whose results agent nodes used to store in %s, which the graph declares and no node writes or reads: an agent node no longer stores a tool result its outputs does not map, so %s can be removed. Said once for the whole graph",
		quoteList("channel", channels), pronoun)}}
}

// quoteList names items after noun, made plural when there is more than
// one: node "a", or channels "a", "b" and "c".
func quoteList(noun string, items []string) string {
	quoted := make([]string, len(items))
	for i, item := range items {
		quoted[i] = strconv.Quote(item)
	}
	if len(quoted) == 1 {
		return noun + " " + quoted[0]
	}
	return noun + "s " + strings.Join(quoted[:len(quoted)-1], ", ") + " and " + quoted[len(quoted)-1]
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
