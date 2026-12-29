// Package mcp speaks the Model Context Protocol in both directions, over
// stdio only, and in neither direction does it dispatch a tool call
// itself.
//
// The client half (client.go) mounts the servers a machine's mcp.yaml
// names and presents each remote tool as a tools.Tool value: the name and
// description the server advertised, its inputSchema as Parameters, a
// Surface built from the call's arguments, and a Handler that forwards
// tools/call. Those values go into the same tools.Registry as the
// builtins, so a remote tool is dispatched through tools.ToolRunner
// exactly as a compiled-in one is: permission-checked against the same
// rules, bounded by the same timeout, and spanned whatever the verdict.
// There is no second dispatch path, which is the constraint
// agentworker-rpn was filed to record. A server's process gets a short
// list of basic variables (env.go) rather than this process's environment,
// which holds model API keys.
//
// The server half (server.go) is the other direction: agentworker's own
// memory store served to an MCP client. Embedded Dolt takes an exclusive
// lock on the store's directory, so whichever process holds it is the
// memory system, and this server is built to be that process. It
// registers the existing memory tools, builds a ToolRunner over the
// operator's rules and a span recorder, and turns every tools/call into
// ToolRunner.Dispatch. A handler that reached into the store directly
// would be the second path the design (issue #111) rules out.
//
// The protocol itself comes from the official Go SDK,
// github.com/modelcontextprotocol/go-sdk, chosen over a hand-written
// framing because it resolves on the module path at a stable tag
// (v1.6.0) and already carries the one feature the server needs beyond
// tools/list and tools/call: elicitation, which is how a permission ask
// reaches the person behind the client mid-request. Resources, prompts,
// sampling and HTTP transports are out of scope in both directions.
package mcp
