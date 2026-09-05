package tools

import (
	"fmt"

	"github.com/ishanphadke/agentworker/internal/engine"
)

var (
	_ engine.Contract      = (*ToolRunner)(nil)
	_ engine.CertainWriter = (*ToolRunner)(nil)
)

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
	// The error cannot arrive here. Registry.Register reads the same list
	// and refuses a tool whose "required" it cannot make sense of, so a
	// registered tool's schema has already been read once without one.
	required, _ := requiredParams(tool.Parameters)
	// Built rather than returned, so a tool with no required parameters
	// comes back empty and non-nil. Writes does the same.
	return append(make([]string, 0, len(required)), required...)
}

// requiredParams reads the parameter names under a JSON Schema's
// "required" key.
//
// Both spellings a Go literal takes are read. []any is what decoding a
// schema from JSON produces, and []string is what someone writing one out
// in Go reaches for, and the two marshal to the same JSON, so the model
// layer cannot tell them apart either. Reading only the first would leave
// a tool that spelled it the other way declaring requirements that
// nothing checks, and saying so to nobody.
//
// Anything else under that key is a malformed schema rather than a schema
// requiring nothing, so it is an error and Tool.validate refuses to
// register it. Quietly reading no names out of it would add a third state
// to the two engine.Contract is built to tell apart: a declaration that
// exists, says something, and is checked against nothing.
func requiredParams(params map[string]any) ([]string, error) {
	raw, ok := params["required"]
	if !ok {
		return nil, nil
	}
	switch list := raw.(type) {
	case []string:
		return append(make([]string, 0, len(list)), list...), nil
	case []any:
		out := make([]string, 0, len(list))
		for _, entry := range list {
			name, ok := entry.(string)
			if !ok {
				return nil, fmt.Errorf(`"required" holds a %T, and a schema requires parameters by name`, entry)
			}
			out = append(out, name)
		}
		return out, nil
	default:
		return nil, fmt.Errorf(`"required" holds a %T, not a list of parameter names`, raw)
	}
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

// AlwaysWrites implements engine.CertainWriter, and for a tool it is the
// whole declared set.
//
// Tool.Channels is explicit that only a tool whose Handler writes the
// same channels on every call may fill it in, and that one choosing
// channels from its arguments has to leave it empty and stay unchecked.
// So a channel a tool names is one it writes, not one it might, which is
// what lets a fan-out putting two of them on a replace channel be
// reported as a collision rather than a possibility.
func (tr *ToolRunner) AlwaysWrites(n *engine.Node) map[string]engine.WriteKind {
	return tr.Writes(n)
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
