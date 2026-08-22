package tools

import (
	"github.com/ishanphadke/agentworker/internal/engine"
)

var _ engine.Contract = (*ToolRunner)(nil)

// RequiredArgs implements engine.Contract, naming the parameters the tool
// a node calls cannot be called without. They are read off the tool's own
// JSON Schema rather than declared a second time, so a tool says which of
// its parameters are optional in one place and the check cannot drift
// from what the model layer is told.
//
// A node naming a tool this registry does not hold returns nil, which is
// how a Contract says it has no implementation for the node at all. A
// registered tool that requires nothing returns an empty slice instead,
// because it does exist. engine.ValidateContracts tells the two apart,
// which is what lets it warn about the tool nobody implements without
// warning about the one that takes no required arguments.
func (tr *ToolRunner) RequiredArgs(n *engine.Node) []string {
	tool, ok := tr.declared(n)
	if !ok {
		return nil
	}
	required, _ := tool.Parameters["required"].([]any)
	// Built rather than returned, so a tool with no required parameters
	// comes back empty and non-nil. Writes does the same.
	out := make([]string, 0, len(required))
	for _, r := range required {
		if name, ok := r.(string); ok {
			out = append(out, name)
		}
	}
	return out
}

// Writes implements engine.Contract from the tool's Channels declaration.
//
// Every write is absolute. A tool returns the value a channel should
// hold, never an amount to fold into what is already there, so nothing
// here can be a delta and a tool cannot ask for the add reducer by
// writing one.
func (tr *ToolRunner) Writes(n *engine.Node) map[string]engine.WriteKind {
	tool, ok := tr.declared(n)
	if !ok {
		return nil
	}
	out := make(map[string]engine.WriteKind, len(tool.Channels))
	for _, channel := range tool.Channels {
		out[channel] = engine.WriteAbsolute
	}
	return out
}

// declared returns the registered tool a node names. A node that is not a
// tool node, and one naming a tool this registry does not hold, both come
// back as nothing to say.
func (tr *ToolRunner) declared(n *engine.Node) (Tool, bool) {
	if n == nil || n.Tool == nil || tr.Tools == nil {
		return Tool{}, false
	}
	return tr.Tools.Get(n.Tool.Tool)
}
