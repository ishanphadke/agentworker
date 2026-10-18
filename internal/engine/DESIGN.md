# The agent graph

Settled design for the graph representation: five node kinds, per-channel state, and the durability rules that follow from checkpointing every agent step. Supports mixed code-and-agent workflows alongside purely agentic ones. Sources are linked inline.

## 1. Node kinds

Two questions decide everything a node needs from the runtime. **Who picks the next step**, code or a model. And **what does re-running it cost**. Those answers set the retry policy, the permission treatment, and the shape of the trace, which is why they are worth putting in the type system.

| Kind | Picks next step | Re-run cost | Permission check |
| --- | --- | --- | --- |
| `function` | Code | Free. Pure. | None needed |
| `tool` | Code | Side effects. Needs idempotency. | Every call |
| `model` | Code | Tokens. Bounded, one call. | None. No tools. |
| `agent` | Model | Unbounded until budget stops it. | Per inner tool call |
| `human` | Person | Waits. May wait days. | Is the approval |

### `function`

Built-in Go from a fixed library: extract a JSON path, match a regex, compare values, count. No I/O, no model, no clock. Free to retry, so it carries no retry policy. Validators live here.

Users cannot author new `function` nodes without recompiling, and that is deliberate. Custom logic goes in a `tool` node running in the sandbox, which keeps `function` genuinely pure.

### `tool`

Calls one registered tool through the dispatch chokepoint, with arguments the graph supplies rather than a model. Covers native tools, MCP tools, and user-authored scripts in the sandbox. Control flow is fixed and the effect is real, so this kind carries the idempotency discipline.

User-authored scripts pass the permission engine like anything else. Authoring a script does not vouch for what it tries to do, so a script reaching for a tool the workflow does not allow still raises.

### `model`

Exactly one model call with structured output. No tool access and no loop. This is the unit that [prompt chaining composes: sequential LLM calls with programmatic gates between them](https://www.anthropic.com/research/building-effective-agents).

Separate from `agent` because the difference is bounded against unbounded, and four subsystems act on it. Cost is knowable before the call. The permission surface is empty. The trace is a single span. Output can be schema-checked because the shape was declared.

### `agent`

The full loop: model call, tool calls, iterate until done. The only kind where a model chooses what happens next, which is why it is the only kind that requires a budget. Checkpoints on every step.

Parallel `agent` nodes are rejected at load time in v1. Section 4 explains why.

### `human`

A pause the graph author placed deliberately, as distinct from a permission `ask`, which is a runtime verdict on a specific call. Both use one pause mechanism and one inbox. Any graph containing a `human` node can park indefinitely, so the CLI needs a story for a run that stops and waits.

### Not node kinds

**Branch** is an edge. **Parallel** is a property of a super-step, since [Pregel](https://research.google/pubs/pub37252/) already runs everything scheduled in a step together, making fan-out just two edges. **Loop** is a cycle plus a counter in state. **Subgraph** is a file-format construct that is gone before execution starts, covered in section 6.

## 2. State: channels and reducers

Nodes never call each other. They read and write one shared object, and [that is the only channel between them](https://docs.langchain.com/oss/python/langgraph/use-graph-api). State decomposes into named channels, each declaring a type and a reducer. The reducer is the rule for combining an incoming write with the existing value.

```yaml
state:
  query:    string          # no reducer given, so: replace
  draft:    string
  messages: { type: array,   reducer: append }
  scores:   { type: array,   reducer: append }
  attempts: { type: integer, reducer: add }
```

Three built-in reducers ship in v1 and the set is closed. `replace` is the implicit default, `append` concatenates, and `add` accumulates. No plugins and no expression language.

A single whole-object schema would be simpler and would break as soon as two nodes write the same field, which super-steps make routine. [Two parallel nodes writing one key without a reducer raises `InvalidUpdateError`](https://reference.langchain.com/python/langgraph/types/Overwrite), so voting would be inexpressible. Channels also let a validator return only `{valid, errors}` instead of echoing all of state, and they give the future visual builder typed ports it can check before a run starts.

Editing a graph's channels invalidates checkpoints taken under the old shape. Resuming across a schema change is refused with a clear message rather than migrated. Users cancel and restart.

## 3. Edges, routing, and failure

### Route labels, not predicates

The graph is data that round-trips to the file the user wrote, so an edge cannot hold a callable the way [LangGraph](https://docs.langchain.com/oss/python/langgraph/persistence) allows. Branching works by having a node emit a route label while the edge acts as a lookup table.

```yaml
nodes:
  check:
    kind: function
    fn: validate_draft
    routes: [ok, retry, error]   # declared, and validated against edges
edges:
  check:
    ok:    publish
    retry: rewrite
    error: notify_me
```

A node's emittable labels are declared as an enum in its output schema. Load-time validation checks that every label a node can emit has a matching edge, so a typo fails at `agentworker agent validate` instead of mid-run. This is one reason structured output is required on any `model` node that routes.

### Fan-out and joins

A label may name more than one target. All of them activate in the next super-step, which is how the format expresses parallelism without a separate node kind for it:

```yaml
edges:
  split:
    go: [research_market, research_tech, research_pricing]
```

A super-step has a merge barrier, since every node in it observes the same input state and their writes fold together at the end through each channel's reducer. It has no arrival barrier of its own. A node several branches converge on has no way to say "not yet" unless the branches happen to take the same number of steps, and nothing about a fork guarantees that: a model call retries, a tool call takes an extra normalization step, and the branches drift apart. Left alone, the shared node runs as soon as the fastest branch lands, once per arrival, on whatever state existed at each moment. Two shipped samples ran into exactly this before `join` existed to say otherwise.

`join` is how a node states what it does about that, and it is required on any node more than one fork branch can reach:

```yaml
compare:
  kind: function
  fn: pick_cheapest
  join: [vendor_a, vendor_b, convert_currency]   # wait for every predecessor named
```

```yaml
block:
  kind: function
  fn: record_blocked_release
  join: any                                       # run on the first arrival, absorb the rest
```

A named predecessor settles by resolving at all, not only by routing to the join: a check that fails and routes to a rejection path has decided just as definitely as one that passes and routes onward. A wait list is an AND, so the moment one named predecessor settles somewhere else, the join can never fire in this run, and everything downstream that was waiting on it is simply never entered, the same as any other branch not taken. If a predecessor never runs at all, neither arriving nor visibly resolving elsewhere, the run fails rather than reporting success with the join silently skipped.

`join` does not support sitting inside a cycle in v1. Resetting a join's arrivals for a second pass through the loop, and proving a predecessor will never come back around, are both open questions.

### Failure and retries

Two levels, both bounded, so a graph cannot spin forever.

- **Per-entry retries** handle transient failures invisibly. A node fails only after exhausting them.
- **The `error` route** is what happens once retries are spent. It may route anywhere, including back to the failed node, which gives a slower outer backoff around the fast inner retries.

Both counters are scoped to the run rather than to a node entry. A per-entry counter would reset each time the error route came back around, and the ceiling would not be real. With three retries per entry and three entries allowed, a node is attempted at most nine times in a run. A node with no `error` edge fails the run when its retries are spent.

A node that declares no `retry` gets one attempt in one entry, so it does not retry at all. An error route leading back to it finds it out of attempts and takes the error route again without running it. For an `agent` node that default is a rule (#128). Its tools can have side effects the framework cannot see into, so running it again is a non-idempotent operation, and declaring `retry` on one is the author asserting it is safe to repeat. With correctable tool failures already shown to the model inside the loop, a node-level retry is the rare path.

A retry does not start blind. Every checkpoint carries, for each node whose last attempt failed, that attempt's number, entry and bounded error (`Checkpoint.Failures`). A failed attempt sets it and a succeeded one clears it, so the executor can tell each attempt which failed attempt it follows, if any (`engine.PreviousAttempt`), the same way inside an entry, through the error route, and after a park or a restart. A park keeps the step's records with its counts, a rewind restores the target's with its counts, and a fork, which has a budget and a span session of its own, starts with none. An agent retry opens with the node's prompt and then that attempt's error, the last call recorded as failing on it, and the tool calls that succeeded on it, the calls read from the spans by node, entry and attempt. They are worded as facts to verify, not work to skip: a call that ran means its effect landed, not that it was right, and the disk can change between attempts.

## 4. Durability and threads

### Nodes need not be deterministic

[Temporal requires deterministic workflow code because it rebuilds state by replaying history and re-executing the workflow function.](https://docs.temporal.io/workflow-definition) agentworker works differently. State is checkpointed per step, matching how [LangGraph snapshots state per super-step keyed by thread](https://docs.langchain.com/oss/python/langgraph/persistence). A snapshot is not an event log, so resume loads the last one and runs the next node without re-running earlier ones. A model call inside a node is therefore fine.

The constraint that does survive lives inside a single node. A node performing several side effects that fails partway will repeat the earlier ones on retry, so [retry policies apply per node attempt and side effects are wrapped individually](https://www.langchain.com/blog/fault-tolerance-in-langgraph). The axis worth encoding is retry safety. Determinism is not required.

### A parked tool node reruns its super-step

The same rerun discipline reaches across a super-step when a `tool` node parks on a permission `ask`. The node discovers the ask from inside its own run, after siblings earlier in the step may already have executed, and a step's writes fold together only at its end. So a park discards the step, and the resume runs the whole step again, the asking node included. Every `tool` node must tolerate a rerun, which keeps this within contract. It does mean a sibling with a real side effect, forked alongside a node that can ask, sees that side effect happen twice: once before the park and once on resume.

`validateHumanForks` rejects a `human` node sharing a fork with anything else for a related reason, and no load-time rule does the same for a `tool` node that can ask. One is not straightforward: whether a given tool node will ask depends on the permission rules in force at run time, not on the graph, so the loader cannot tell an asking tool node from one whose call will be allowed outright.

This is a stated limitation, not a planned fix. No real workflow has hit it. If one does, the two candidates on record are a conservative load-time rule that forbids any `tool` node from sharing a fork with a side-effecting sibling regardless of rules, which may reject reasonable graphs, and narrowing resume so siblings that completed before the park are not rerun, which changes super-step semantics. Tracked as agentworker-6js.

### Checkpoint granularity

`agent` nodes checkpoint every step, so a crash resumes at the last tool call instead of the top of the loop. Every checkpoint carries its owning node and a depth, which lets the dashboard collapse a hundred inner steps under their agent and lets rewind address graph steps by name.

### Threads

Agent inner steps share the parent thread id, because they are part of the parent's work. Resume becomes a single operation with no special case for stopping inside a loop, and an approval raised mid-loop resumes the same thread as everything else.

A thread is a durability key and nothing more. Context scoping happens at the channel level. If threads also scoped context, a shared thread would hand a subagent the parent's whole window and defeat the reason to spawn one.

### Why parallel agent nodes are rejected in v1

Checkpoints normally align to super-step boundaries, which is what makes one a coherent snapshot of the whole graph. Checkpointing inside an agent loop breaks that alignment. A single agent stays linear and loses nothing. Two agents fanned out in one super-step, both writing to one thread, interleave with no single checkpoint representing a consistent state of both.

Load-time rejection is the v1 answer. Because subgraphs are inlined before execution, an agent hidden inside a subgraph that gets fanned out is caught by the same check. The eventual answer is to resume both agents from the super-step boundary, accepting the lost inner progress.

## 5. Retention and the run report

Two stores with different jobs. **Checkpoints** hold state so a run can resume, which makes them operational and disposable once a run finishes. **Spans** record what happened, which makes them analytical. The report describes the second, not the first. Checkpoints do not carry timings, and pruning spans by mistake would end the permission advisor in [issue #7](https://github.com/ishanphadke/agentworker/issues/7) before it starts.

### The after-action report

Computed once when a run reaches a terminal state and stored as its own row, so it outlives both raw stores.

- Tools invoked, with call counts and the allow, ask, and deny split.
- Step count and wall-clock duration, with time spent waiting on a human broken out separately.
- Token usage per model alias, and cost when a priced provider was used.
- Iterations used against budget for each `agent` node.
- Terminal status, and on failure the node that failed and why.

### Checkpoint retention, by outcome

| Run ends | Checkpoints | Reasoning |
| --- | --- | --- |
| Success | Prune intermediate, keep the last | The report captures what happened. The final checkpoint stays so the thread can be continued or forked. |
| Failure | Keep all, 7-day TTL | Failure is when someone wants to rewind and inspect. Optional zip export before expiry. |
| Cancelled | Treated as failure | Cancelling usually means something looked wrong, and forking from an earlier good step is the point. |
| Budget exhausted | Treated as failure | Often a logic loop worth fixing, so the evidence is worth keeping. |
| Approval abandoned | Treated as failure after 3 days | Without expiry, parked runs accumulate forever and hold full history. |

Retention is configured per agent, so an experiment can keep everything while a nightly job keeps nothing. Users may opt into keeping all checkpointed steps on success for deeper analysis.

### Spans and rollups

Spans expire on a user-configured TTL, defaulting to 7 days. Before deletion they fold into durable per-day, per-tool aggregates holding call counts, verdict splits, and token totals. Aggregates are small and keep the advisor's input available indefinitely, which a 7-day raw window alone would not.

The report and the rollup are the same pipeline at two granularities, one per run and one per day. They share a format for readability and are built once so they cannot drift.

## 6. Composition

A subgraph is inlined at load time. The sub-flow is pasted into the parent before execution, so the executor never sees one. Node kinds, the two-axis table, checkpointing, threading, and budgets are all untouched by it, which is the reason to do it this way instead of as a runtime node.

This does not reopen the decision to defer dynamic subgraphs. Static composition is a paste at load time. Dynamic subgraphs spawn at runtime, and a graph that rewrites itself no longer round-trips to the file the user wrote.

The work sits in the composition interface:

- A subgraph declares its input and output channels, and the parent maps its own channels onto them. Without that mapping, a reusable flow either collides with parent channel names or reads state it should not see.
- Node ids are namespaced on inline, so two uses of the same subgraph do not collide. So are the channels the subgraph declares and the parent does not map, which is what makes them private rather than shared with whatever the parent happened to name the same.
- A channel a node references that its subgraph does not declare is left as written and means the parent's. That is the escape hatch for a tool or builtin whose handler writes a hardcoded channel name, which is a Go string no rewrite at load time can see.
- Cycle detection runs at load, so a subgraph including itself reports a clear error instead of inlining forever.
- Declared exit labels feed the parent's edges, using the same route-label mechanism as any other node.

## 7. Budgets and limits

`agent` nodes take a required token budget. Tokens are hardware-independent, so a shared agent definition behaves the same on a fast desktop and a slow laptop. Wall-clock budgets were considered and rejected for that reason: the same graph would do fifty iterations on one machine and six on another.

Reflection-loop guidance is explicit that [stopping criteria are mandatory to avoid infinite loops and runaway cost](https://www.labo-llm.fr/en/techniques/reflection-auto-critique/), which is why the budget is required instead of optional. Exhausting it is a failure, not a completion.

A token budget only counts time spent generating, so it cannot catch a tool that hangs. **Per-tool timeouts** cover that case and live in the tool layer, which needs them anyway for MCP servers and sandboxed code.

Approvals expire after 3 days by default, globally, for permission asks. A `human` node can override its own expiry, including never, so a weekly review step is not killed by a default meant for unattended prompts.

## 8. The two required shapes

### Mixed code and agent steps

A graph of `model` and `agent` nodes with `function` and `tool` nodes between them. The code steps are what make the workflow trustworthy, being the only steps whose output is predictable.

The hard part is the seam. A `function` node wants typed input while a model emits text, and on small local models that boundary is the dominant failure mode. The answer is to never parse prose. Constrained decoding at the call means [the server restricts sampling to schema-permitted tokens, making malformed output mechanically impossible](https://llmconfigurator.com/en/guides/llm-json-structured-output). Structured output is therefore required for any model feeding a code node, recorded as a capability in `internal/models`.

Symbolic math belongs in a `tool` node instead of generated code. The author of [sympy-mcp](https://github.com/sdiehl/sympy-mcp) notes that [transformers cannot perform the arbitrary computation symbolic work requires, and return "confident answers, beautiful LaTeX formatting," and wrong results](https://www.stephendiehl.com/posts/computer_algebra_mcp/). The reasoning matches how the glob matcher was chosen: prefer the mechanism whose failure modes can be enumerated.

A validator that checks the previous step and routes failures back is the [programmatic gate in prompt chaining](https://www.anthropic.com/research/building-effective-agents), and the same idea appears as [guardrails in the OpenAI Agents SDK, which may be plain rule-based functions](https://openai.github.io/openai-agents-python/guardrails/). The starter agent ships with one so the shape is obvious on first run.

### Purely agentic

One `agent` node, or a small supervisor topology. The model picks every step, and the graph contributes durability, limits, and a trace instead of structure. [Anthropic's guidance is to add agentic control only when simpler solutions fall short](https://www.anthropic.com/research/building-effective-agents), so this is the shape users should grow into rather than start from.

With no fixed path, spend is the only control surface, which is what makes the token budget load-bearing. Permissions carry the rest of the safety. Nobody can enumerate an autonomous agent's calls ahead of time, so default-ask plus tool-level rules is the whole story, and the merged permission engine is what makes this shape tolerable to run unattended.

### Patterns both shapes get for free

- **Routing.** A cheap `model` classifies and an edge dispatches. [Sending easy questions to small models and hard ones to capable models](https://www.anthropic.com/research/building-effective-agents) matters more locally, where the small model is the one that fits alongside everything else.
- **Voting.** Fan out one `model` N times and aggregate in a `function`, using an `append` reducer. Three cheap samples from a small local model can beat one.
- **Evaluator-optimizer.** Generator and critic in a cycle, with the critic as a separate node, because [a model asked to critique what it just produced tends to validate it](https://www.labo-llm.fr/en/techniques/reflection-auto-critique/). Give it a rubric instead of asking whether the output is good.
- **Zero-model graphs.** A pipeline of `function` and `tool` nodes is a legitimate automation, and it is how someone tests wiring without spending a token. Possible only because the executor treats `model` as one kind among several and never assumes a graph contains one.
- **Scheduled and sleep-time graphs.** The scheduler means a graph can be triggered instead of invoked. Memory consolidation is a graph whose whole purpose is to run while the machine is idle.

## 9. Deferred

Deferred on purpose, and tracked as agentworker-y87 so a deferred item has a home in the tracker when one of them is asked for.

- **Dynamic subgraphs**, and with them orchestrator-workers. Static composition covers reuse. Runtime graph mutation breaks round-tripping.
- **Delta storage for append channels.** Per-channel versioning already avoids rewriting unchanged channels, and it does nothing for a channel that grows every step. Delta storage would fix that, at the cost of reconstruction on resume. Retention already prunes the common case, so this waits until storage becomes a real complaint.
- **User-defined reducers.** The three built-ins cover every pattern here. Custom reducers need either Go plugins or an expression language.
- **Parallel `agent` nodes.** Rejected at load in v1, revisited when the super-step restart semantics are worth building.
- **`join` inside a cycle.** Rejected at load in v1. Resetting a join's arrivals for a second pass through the loop, and proving a named predecessor will never come back around a second time, are open questions the design defers.

## Next

The serialization schema, which is the contract binding the YAML loader, the executor, and the eventual visual builder. It needs the node kinds and their required fields, channel and reducer declarations, route labels and edges, retry and error routes, budgets, and the retention block. Same discipline as the permission rule strings: publish a JSON Schema, version it from the first commit, and make the file the user wrote round-trip exactly.
