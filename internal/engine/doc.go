// Package engine holds the agent graph: its types, its serialized form, and
// the executor that runs it.
//
// A graph is data. The same structure is produced by a YAML definition in
// agents/, by code, and eventually by the visual builder, and it round-trips
// back to the file the user wrote. That constraint shapes the types here:
// nothing in a graph is a Go callable, because a callable cannot be
// serialized. Branching works by having a node emit a route label while the
// edge maps labels to targets.
//
// See DESIGN.md in this directory for the decisions behind the model and the
// reasoning that produced them.
package engine
