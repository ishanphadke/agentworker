// Package permissions is agentworker's security boundary: a pure rules
// engine that decides, for every tool call, whether it runs, is blocked,
// or waits for human approval.
//
// The package is deliberately free of I/O, clocks, and goroutines. It is
// a function from (RuleSet, ToolCall) to Decision. Callers own everything
// stateful: merging durable rules with session grants into the RuleSet
// they pass in, parking runs when the verdict is Ask, and persisting
// approvals.
//
// Rules are written as strings: a bare tool name ("shell") or a tool
// name scoping a glob pattern over the call's surface ("shell(rm *)").
// Precedence is deny, then ask, then allow; deny always wins. A call
// matching no rule defaults to Ask.
package permissions
