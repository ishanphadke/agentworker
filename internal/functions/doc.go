// Package functions is the built-in library that backs kind: function
// nodes.
//
// A function node names one built-in by string (engine.FunctionNode.Fn) and
// maps its arguments onto channels (engine.FunctionNode.Args). Runner reads
// those channels out of the state the executor hands it, calls the named
// builtin, and turns what comes back into an engine.Result.
//
// Function nodes are pure by design: no I/O, no clock, no model call. That
// is what lets the executor retry them for free and skip the permission
// engine entirely, and it is why this package imports nothing from
// internal/permissions or internal/observability. A builtin that needs
// either of those belongs in a tool node instead.
package functions
