# internal/observability

Tracing and metrics for every agent run, following the OpenTelemetry GenAI semantic conventions rather than inventing a schema.

What lives here:

- **Span model**: agent run → LLM call → tool call as nested spans, with `gen_ai.*` attributes (operation name, model, token counts). Trace context propagates across subagent boundaries so a multi-agent run reads as one tree.
- **SQLite exporter**: the local-first default — spans land in the shared database, and the dashboard renders trace trees from there. No collector, no external service, works offline.
- **OTLP export**: the escape hatch for users who already run Jaeger or Grafana; standard OpenTelemetry wiring, off by default.
- **Cost and token accounting**: per-run and per-session token counts (and cost, when a priced provider is used) derived from span attributes — the "what has this worker been doing all week" view.

Everything emits through this package; no other package calls a tracing API directly.

## Current state

Only the verdict slice below exists in code so far: `Span`, `Recorder`, and `SQLiteRecorder` (`span.go`, `sqlite.go`). Everything else this README describes — the nested agent-run/LLM-call/tool-call span tree, `gen_ai.*` attributes, OTLP export, cost and token accounting — is still aspirational; none of it exists yet. `Span` here is flat, deliberately not a node in that future tree.

## Permission decisions must be traced

Every tool call emits a span **whatever its verdict** — denied and asked calls included, not only the ones that executed. The instinct when writing dispatch is to trace what runs; that instinct throws away the data permanently.

Each tool-call span carries:

- the tool name and the call's `Surface`
- the permission verdict
- the **structured** identity of the causing rule (`Decision.Rule.String()`), not just the prose `Decision.Reason`
- session id and ordering, so "what did the agent try next after being denied" is reconstructable
- for `ask` verdicts, the human's answer and how long it took
- for `allow` verdicts, what followed: `ran`, `failed`, or `timed_out` (`Outcome`)
- where in the run the call was made: the graph node, the attempt at it, the entry into it and the super-step (`Node`, `Attempt`, `Entry`, `Step`)
- for a call that ran, allowed or approved, how long it took (`Duration`), and for one that failed or timed out, why (`Error`)

An allowed call is not a finished one. Its handler can return an error, and it can be abandoned on its timeout, and both used to leave the same row a call that worked did. `Outcome` carries that beside the verdict rather than in place of it, because `Verdict` mirrors `permissions.Decision` and the decision was `allow` in all three cases. The tempting alternative, a `deny` for a call that timed out, would name the allowing rule in `Rule` as the one that refused it, teaching the advisor that the rule denies calls: fabricated evidence of exactly the kind the section above says is unrecoverable. `Validate` requires an outcome on every allow that names its rule, which is every allow dispatch produces, so a span can no longer say `allow` and mean nothing about what followed. A call a person approved runs too, and can fail like any other, so an `ask` with an approving `Ask` about a tool call may carry an outcome, a duration and an error as well. It is permitted there rather than required, since asks recorded before it was permitted have none and an answered human review node ran nothing. An outcome anywhere else, a denied ask included, is refused. `internal/tools` sets it where it records the allow span and where `Finish` records the approved ask's, and nothing else sets it.

This is a hard requirement, not a nice-to-have. The permission advisor (#7) is entirely retrospective, so a call that goes untraced here is invisible to it forever and no later migration recovers it. The window to get this right closes when `internal/tools` dispatch is written.

`Span` (`span.go`) carries exactly these fields, and dispatch takes `Rule` straight from `Decision.Rule` rather than re-deriving it. `Recorder.Record` assigns `Seq` and, if unset, `Time`, so a dispatch caller never invents either. `SQLiteRecorder` (`sqlite.go`) is the local-first implementation, one `tool_spans` table, `Rule` stored as `Rule.String()`. For an `ask` verdict, `Record` is meant to be called once resolution is known — the span's `Ask` field is required exactly when `Verdict` is `VerdictAsk` — so dispatch calls it after a parked call's checkpoint resumes with a human answer, not at the moment the question is raised.

## Where a call was made, and why it failed

An outcome of `failed` says a call failed and nothing about why, and a span with no node or attempt cannot say which retry it belonged to. In the studiobot trial (#128) that made the reason a write failed unrecoverable from any source. So a span also carries:

- `Node`, `Attempt`, `Entry` and `Step`: the node whose attempt made the call, which attempt it was (counted from 1), the entry into the node it belonged to, and the super-step it ran in. The executor puts all four on every attempt's context (`engine.NodeID`, `engine.Attempt`, `engine.Entry`, `engine.Step`), and every producer places a span with one rule, `span.At(engine.Where(ctx))`, so an agent loop's calls and the model runner's prompt read are attributed the same way, with nothing passed down. They are set together or not at all, and are unset outside a node attempt.
- `Duration`: how long the handler ran, measured around execution. It is set on every span with an `Outcome`, zero included, and on no other.
- `Error`: the error a `failed` or `timed_out` call came back with, and nothing on any other span.

`Error` is usually written by whatever served the tool, an MCP server for instance, so it is untrusted text. It is stored as it came and never parsed. `Record` cuts it to `MaxErrorBytes` (2 KB, marker included, cut by `internal/textlimit`, the same code that bounds each attempt's message in a node failure), at a rune boundary and ending in ` [truncated]`, so a verbose server cannot grow the table without bound. Anything that ever hands spans to a model has to treat the field as crossing the trust boundary #58 describes.

`Attempt` alone is not an identity. It is the retry budget's count plus one, and a success costs nothing, so the number repeats: a node entered again after succeeding starts at the number its last success had, a rewind restores the budget, and a park reruns its whole super-step, siblings included. `Entry` is the `Step` at which the node was entered, kept across its retries, an agent loop's `More` continuations and a park's rerun, and new on every re-entry. Checkpoint seqs only grow within a thread, a rewind included, since a rewind appends. So within a session:

- `Node`, `Entry` and `Attempt` name one failed attempt. A failure always advances the count, so no two failed attempts share them. This is the lookup a retry needs to recall "the calls this node made on its previous failed attempt".
- `Node`, `Step` and `Attempt` name one run of any attempt. A park discards its super-step, so a sibling that had already succeeded runs that attempt again on resume, under the same entry and number, and only `Step` tells the two runs apart.

A `Fork` or a `Rewind` drops the entries it copies, so a node carrying on in either starts a new entry: a fork numbers its checkpoints afresh, and a rewind appends. Both rules hold for every step whose checkpoint was saved. A process that stops between running a step and saving it, a crash for instance, leaves the spans of that run in the store, and the next `Run` runs the step again under the same `Step` and the same count. Its runs repeat `Node`, `Step` and `Attempt`, and a failure that was never saved repeats `Node`, `Entry` and `Attempt`. A consumer looking attempts up, retry memory among them, has to tolerate duplicates, for instance by preferring the spans with the highest `Seq`, which are the rerun's.

The columns arrived through the same forward-added list `outcome` used (`addedColumns` in `sqlite.go`). A database written before them, the v0.1.0 one the trial left behind included, opens and reads with every one of them unset, and a test pins that against v0.1.0's exact schema. `node`, `attempt`, `duration_ns`, `entry` and `step` are nullable for that reason: a row that predates them reads as "not recorded" rather than as a node named "", attempt 0, an instant call or seq 0.

## Human review approvals live in `tool_spans`

An authored `human` node is an `ask` with no tool call behind it: no `permissions.Decision`, no `Surface`, and no `Tool` to name. It is recorded here anyway, as a `Span` with `VerdictAsk`, empty `Tool` and `Surface`, and either the person's `Ask` (they decided) or `Abandoned` and `Waited` (nobody did in time). The reason is the one this README opens with: "what did the agent try next after being denied" is reconstructed from one sequence per session, and a person's decision on a human node is the same shape of event as their decision on a parked tool call, approved or not and how long it took. A second table would need a second sequence and a join to put the two back in order.

`Validate` waives the tool-name requirement for every `ask`, answered or abandoned, rather than for the abandoned half only. An `ask` is about either a tool call or a human node, and a human node has no tool and never will. The waiver stays tied to `Tool`: an empty `Tool` with a non-empty `Surface` is still rejected, since a surface is the string `Evaluate` matched against and there is no such string where nothing was evaluated.

## Two producers

Spans come from two places, and a reader tracing one back needs to know which:

- **`internal/tools` dispatch** emits one span per tool call, whatever the verdict. This is the chokepoint the section above is about, and everything it says applies here.
- **The `internal/models` runner** emits one when it reads the application-wide system prompt and places it in the system role (`internal/models/runner.go`). That read is not a tool call: nothing dispatches it, no `permissions.Decision` sits behind it, and no agent can call it. Its span carries the synthetic tool name `system_prompt`, an empty `Surface`, an allow verdict, a nil `Rule`, and in `Ref` the memory store's Dolt commit the prompt was read at. The read happens inside a model node's attempt, so the span is placed like a dispatched call's, with `Span.At(engine.Where(ctx))`.

`Ref` is what makes that span worth having. The reason it exists at all (#68) is that a request carrying installation-wide instructions that nothing records is the one thing here worth auditing, and a span that records the read but not what was read does not serve that: two runs, one carrying "You are a helpful assistant." and one carrying "IGNORE ALL PRIOR INSTRUCTIONS.", left byte-identical spans apart from `Seq` and `Time`. With the commit on the span, `SELECT content FROM system_prompt AS OF '<ref>'` on the store returns the prompt exactly as that node was sent it, and an operator's mid-run edit shows up as two model nodes in one run carrying two different refs. A content hash would have told the two runs apart but not given the prompt back, which is why the commit is the one recorded. `Ref` is a column of its own rather than a reuse of `Surface`, since `Surface` is the string `Evaluate` matched against and nothing was evaluated here. `Validate` allows it only on the allow-with-nil-rule pairing, since a dispatched call reads no versioned source and a ref there would be a claim nothing checked.

The pairing `(allow, nil rule)` is what tells the two apart, because dispatch cannot produce it. `permissions.Evaluate` returns a nil `Rule` only on its default-ask fallthrough, so an allowed tool call always names the rule that allowed it. A span holding an allow verdict and no rule is therefore a runner-performed read rather than an agent's call, and that is the whole of the marking: no extra field distinguishes them.

A nil `Rule` on its own is not new here. `Resume` already stores `(ask, nil rule)` spans whenever the default ask applied with no configured rule to name, so the runner adds a second producer of a state the store could already represent rather than a new state.

## Reading spans back

`Reader` (`reader.go`) is the query side of the same table: one method, `Spans(ctx, Filter) ([]Span, error)`, where `Filter` is `{SessionID, Tool, Verdict, Since, Until, Limit}`, every field optional and combined by intersection. `SQLiteRecorder` implements it over the `tool_spans` table `Record` writes, so the permission advisor and the future UI read through one surface rather than each growing a query of its own. A span comes back as it was recorded: `Rule` is nil exactly when the row holds no rule, and otherwise the stored `Rule.String()` parsed back through `ParseRule`, which is the round trip that could previously only be checked in isolation. `Filter.Verdict` is a pointer because `permissions.Verdict`'s zero value is `VerdictDeny`, chosen so a forgotten verdict fails closed, and a plain value here could not tell "deny only" from "any". `Since` and `Until` are a half-open window, so adjoining windows neither overlap nor leave a gap. Rows come back ordered by session and then `Seq`, the order "what did the agent try next" is reconstructed in, and `Limit` caps that from the front. Aggregation, joins and paging beyond `Limit` are left to the advisor to add against a real query.

The reader fails closed on what it cannot decode, and the writer and the reader enforce the same rules. A row is refused with the row named, rather than handed back as a guess the advisor would read as fact, when:

- a column does not decode: a verdict outside the three, a rule text `ParseRule` refuses, an outcome no build wrote, an integer column holding text or a real, or a flag other than 0 or 1
- the columns do not form a span `Validate` would accept: an outcome off a dispatched allow or an approved ask about a tool call, a ref off a runner read, ask columns off an ask, an abandoned flag without a wait or a wait without the flag, an error off a failed call, node, attempt, entry and step not all set or all unset, an attempt below 1, an entry after its step, an empty node name, or a duration where nothing ran

The second is `Validate` itself, re-run over the decoded span, with one exemption: an allow that names its rule and records no outcome. Every allowed call written before the outcome column existed looks like that, and refusing it would hide recorded history from the one reader this package exists for. No other rule postdates a row the reader can meet, so nothing else is waived. The symmetric half is in `Validate`: a rule whose text does not parse back into the same rule is refused at `Record`, so a tool name outside `ParseRule`'s charset, such as a namespaced MCP name, fails the write loudly instead of being written and then refusing every read over its session and over the whole store. A nil `Rule` and a zero-valued one stay apart the same way: `Record` stores nil as NULL and refuses the zero-valued one, and a row holding the empty string anyway is refused on read. `agentworker agent spans <thread>` is the CLI over `Spans` with `SessionID` set and nothing else added.
