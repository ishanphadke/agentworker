# internal/models

The provider layer. agentworker speaks exactly one protocol — the OpenAI-compatible chat completions API — and lets Ollama, LocalAI, vLLM, and cloud providers meet it there.

What lives here:

- **Client**: a single OpenAI-compatible HTTP client with streaming (SSE), tool-call parsing, and structured-output (JSON schema) support. Provider differences are handled by configuration, not by per-provider adapters.
- **Capability registry**: which model supports tool calling, vision, structured output, and what context window it has. Small local models vary wildly here; the registry is what lets `init` warn "tinyllama can't do tool calling — agents will be chat-only" instead of failing mysteriously mid-run.
- **Routing**: named model aliases (`fast`, `smart`, `embed`) that agent definitions reference, with fallback chains.

The tool list advertised to a model must be built through `permissions.VisibleTools`, never straight from the registry: a bare deny rule hides its tool from the agent entirely, and reading the registry directly would leak a hidden tool into the model's context.

## The system role

The system role is the runner's, not the graph's. `Runner.SystemPrompt`, when set, is read once per `Run` and placed in the system role ahead of every message the graph supplies; the graph's own prompt and inputs stay user turns in the order `initialMessages` built them. Leaving it unset is the unconfigured installation: no read, no span, and exactly the request this package built before a memory store existed.

The prompt arrives this way rather than through a channel on purpose. Channel content reaches a model node as data and is labelled as such, and a system prompt is instructions, so routing one through the data path would either demote it to data or make the exception that voids the labelling for everything else. `internal/memory/prompt.go` owns the other half of that boundary.

The read is traced, so `Recorder` is required whenever `SystemPrompt` is set and `Run` fails rather than reading untraced. The span it writes is not a tool call: it carries the synthetic name `system_prompt`, an empty `Surface`, an allow verdict, and a nil rule, a pairing the tool chokepoint cannot produce. See `internal/observability/README.md`.

A read that fails fails the node, before the model is called. With a prompt source configured that applies to every model node, including nodes that reference no memory. Failing closed is the point: an installation-wide instruction that silently goes missing is a worse outcome than a run that stops.

## Streaming

`Runner.Stream`, when set, asks the server for the answer in chunks and receives the assistant's text as it arrives, one fragment per call, in order, before the call it belongs to has returned. Each fragment is a `Delta`: the text, and `Start` on the first fragment of one model call. That boundary is what lets a consumer tell one call's output from the next, which matters because one node makes several calls into one consumer with nothing between them — `repair.go` re-prompts within a single model node, and an agent loop takes a turn at a time, so a watcher without it renders a rejected answer and the answer that replaced it as one run of text. It marks where a call began and not whether the call was kept: which attempt survived is decided above the transport, after the last fragment. Unset is every call this package made before streaming existed, down to the bytes of the request body: the two fields it adds to the request carry `omitempty`, so a call with no consumer sends what it always sent.

It is one mechanism and not two. `complete` sets `stream` and `stream_options` on a request a builder already finished, so the streaming path shares the request builder, the `permissions.VisibleTools` filter and the alias table with the whole-response path. What comes back off the wire is assembled into the same envelope a whole response decodes into, so the reply is read by the same code: whether empty content is a failure, what a refusal means, how tool calls decode, and when usage counts are decided once, below the transport. Only the reader differs.

Three consequences are worth stating because they are what a caller depends on:

- **Tool calls assemble.** A provider streams a call as fragments, whole in the one that opens it apart from the arguments, which arrive as text split anywhere, often mid-JSON. The fragments are joined and decoded through the same `decodeArguments` a whole response uses, so a streamed turn yields the same `ToolCall` values a whole one does for the same logical answer.
- **Usage is asked for.** A streamed answer carries no usage unless the request asks, and a caller counting a budget has to get the same number either way, so the streaming path always sets `include_usage`. A server that ignores it reports nothing, which `completion` already reads as a server that does not count.
- **A stream that does not finish fails the call.** The `[DONE]` that closes a stream is required, not merely recognised: without it a stream that was cut and a stream that finished are the same body that stopped arriving, and the partial text would come back as though the model had finished saying it. The consumer will have seen the fragments that did arrive, which is what watching a stream means, but the caller gets an error and no content, so nothing part-said is written as a node's result. A stream that carried an error chunk is the exception, because the server has already said why it stopped and closes the body rather than closing the stream: that reason is the failure the caller is told, the same words the same failure gives whole. A body with no `data:` line in it is refused as what it is instead: a server that took `stream: true` and answered with the whole completion anyway is not a cut connection, and saying the sentinel is missing would point whoever reads the failure at a connection that is fine.

`MaxResponseBytes` bounds a stream as it bounds a whole body, counting bytes off the wire. A streamed answer is far more wire than the same answer whole, because every token is its own SSE event carrying a JSON envelope: against the default Ollama, 182 completion tokens of prose measured 1,143 bytes whole and 38,593 streamed, about 210 bytes per token. The default cap is therefore about 150,000 streamed tokens rather than the million `DefaultMaxResponseBytes` reasons about for a whole body. Wire bytes and not decoded content, because a stream of near-empty chunks decodes to nothing and arrives for ever, and the wire counter is the only thing that ends it.

One thing a stream cannot put back together: a character split across two chunks. The accumulator joins strings `encoding/json` has already decoded, and half a character is not a string, so each half becomes U+FFFD with no error reported and `hi 😀!` sent as `"\ud83d"` then `"\ude00"` arrives as `hi ??!`. Both shapes of split are a server sending a chunk that is not a valid JSON document, since a chunk is one whole document and neither half of a character is a valid JSON string, so the fix is to decode JSON strings by hand on the hottest path here in order to be bug-compatible with a server that has left the format. Not done. Measured against the default Ollama, 38 emoji arrived as 38 whole chunks with no lone surrogate on the wire, and `TestACharacterSplitAcrossChunksIsLost` holds the limit so a later fix changes it deliberately.

Two consumers exist. `agentworker up` publishes a run's fragments over the daemon's SSE endpoint (`cmd/agentworker/broker.go`), and `agentworker chat` prints them to the terminal as the model writes them. Both reach the model through `Converse` and dispatch through the one tool chokepoint, so neither is a second path.

Only text reaches a consumer. A tool call arriving in fragments is arguments nothing has finished choosing yet, and handing that on would be offering a decision the model has not made.

Design rule: keep the abstraction thin. Provider-specific extras (prompt caching, thinking budgets) stay reachable through escape hatches rather than being averaged away.
