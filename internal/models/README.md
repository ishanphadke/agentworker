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

`Runner.Stream`, when set, asks the server for the answer in chunks and receives the assistant's text as it arrives, one fragment per call, in order, before the call it belongs to has returned. Each fragment is a `Delta`: the text, and `Start` on the first fragment of one model call. That boundary is what lets a consumer tell one call's output from the next, which matters because one node makes several calls into one consumer with nothing between them — `repair.go` re-prompts within a single model node, and an agent loop takes a turn at a time, so a watcher without it renders a rejected answer and the answer that replaced it as one run of text. It marks where a call began and not whether the call was kept: which attempt survived is decided above the transport, after the last fragment. Unset leaves a model node's request the bytes it was before streaming existed: the two fields streaming adds carry `omitempty`, so a model node with no consumer sends what it always sent.

Agent turns stream whether or not a consumer is set. `Converse` asks for every turn in chunks, so the turn is bounded by phase rather than by one deadline on the whole response (see Timeouts below), and with no consumer nobody is handed the text. A server that takes `stream: true` and answers whole anyway is read whole when nobody is watching, which is how it was read before agent turns streamed. The one caller still sending a request whole is a model node with no consumer: its answer is one structured value, read once, and it is bounded by the first-token bound, since its first byte is its whole answer.

It is one mechanism and not two. `complete` sets `stream` and `stream_options` on a request a builder already finished, so the streaming path shares the request builder, the `permissions.VisibleTools` filter and the alias table with the whole-response path. What comes back off the wire is assembled into the same envelope a whole response decodes into, so the reply is read by the same code: whether empty content is a failure, what a refusal means, how tool calls decode, and when usage counts are decided once, below the transport. Only the reader differs.

Three consequences are worth stating because they are what a caller depends on:

- **Tool calls assemble.** A provider streams a call as fragments, whole in the one that opens it apart from the arguments, which arrive as text split anywhere, often mid-JSON. The fragments are joined and decoded through the same `decodeArguments` a whole response uses, so a streamed turn yields the same `ToolCall` values a whole one does for the same logical answer.
- **Usage is asked for.** A streamed answer carries no usage unless the request asks, and a caller counting a budget has to get the same number either way, so the streaming path always sets `stream_options: {"include_usage": true}`. OpenAI and Ollama both answer it with a last chunk carrying no choices and the usage, and send none without it. A server that ignores it reports nothing, which `completion` already reads as a server that does not count, and the agent loop's budget refuses such a turn rather than counting it as free.
- **A stream that does not finish fails the call.** The `[DONE]` that closes a stream is required, not merely recognised: without it a stream that was cut and a stream that finished are the same body that stopped arriving, and the partial text would come back as though the model had finished saying it. The consumer will have seen the fragments that did arrive, which is what watching a stream means, but the caller gets an error and no content, so nothing part-said is written as a node's result. A stream that carried an error chunk is the exception, because the server has already said why it stopped and closes the body rather than closing the stream: that reason is the failure the caller is told, the same words the same failure gives whole. A body with no `data:` line in it is refused as what it is instead: a server that took `stream: true` and answered with the whole completion anyway is not a cut connection, and saying the sentinel is missing would point whoever reads the failure at a connection that is fine.

`MaxResponseBytes` bounds a stream as it bounds a whole body, counting bytes off the wire. A streamed answer is far more wire than the same answer whole, because every token is its own SSE event carrying a JSON envelope: against the default Ollama, 182 completion tokens of prose measured 1,143 bytes whole and 38,593 streamed, about 210 bytes per token. The default cap is therefore about 150,000 streamed tokens rather than the million `DefaultMaxResponseBytes` reasons about for a whole body. Wire bytes and not decoded content, because a stream of near-empty chunks decodes to nothing and arrives for ever, and the wire counter is the only thing that ends it.

## Timeouts

A chat completion is bounded by phase, not by a total (`Runner.Timeouts`). A single total cannot tell a slow model from a dead one: a long conversation on a large local model can spend minutes processing the prompt before its first token and minutes more generating, and a total long enough for that hides a server that stopped answering. This was agentworker-np1: an agent turn at about 29k tokens on a 35B local model failed with `Client.Timeout exceeded while awaiting headers` under the old five-minute total, because a turn sent whole sends no headers until its last token.

| Bound | Default | Environment variable | What it bounds |
|---|---|---|---|
| First token | 10m | `AGENTWORKER_MODEL_FIRST_TOKEN_TIMEOUT` | From sending the request to the first SSE `data:` line, or to the first byte of a body answered whole. This is prompt processing. |
| Idle | 5m | `AGENTWORKER_MODEL_IDLE_TIMEOUT` | Each gap between `data:` lines once they are arriving. |

The values are Go durations (`15m`, `90s`). Nothing in this package reads them on its own: `cmd/agentworker` calls `TimeoutsFromEnv` where it builds the runner, the way it chooses the endpoint. A value that is not a positive duration fails the command rather than falling back to the default.

The first-token default is sized from measurement: cold, at 16k tokens of context, bench-ornith-35b took 8.8 s to its first token and bench-gemma-4-31b took 68 s. Prefill grows at least linearly with the prompt, so the slower model needs over two minutes at 32k and around nine at 128k. The idle default is the old total, because the longest gap a healthy server leaves is a tool call it buffers until the call is whole, and every such response already fitted inside the old total. Both defaults are at least the old total, so no call that finished under it can fail under them.

SSE comment lines do not count as tokens, so a server sending keepalives while it does nothing is still held to both bounds. Cancelling the request's context ends it at once. A bound that runs out is a `*TimeoutError` saying which bound and how long it waited, `no first token after 10m: ...` or `the stream went quiet for 5m after tokens had started arriving: ...`, and it is a protocol failure, so no repair attempt is spent on it. The default client carries no total timeout. A caller who sets `HTTPClient` keeps that client's own `Timeout` on top of these bounds. `Embedder` and `Prober` still use one total, `DefaultRequestTimeout`, since their requests are short and answered whole.

A character split across two chunks survives (agentworker-m0e). It can be split two ways: as two `\u` escapes, one half of a surrogate pair each, which is valid JSON and which a JavaScript server can legitimately emit, or as raw UTF-8 cut mid-sequence. Decoded a chunk at a time, `encoding/json` turns each half into U+FFFD with no error, so `hi 😀!` sent as `"\ud83d"` then `"\ude00"` would arrive as `hi ��!`. Instead the accumulator keeps each chunk's content as the raw body of its JSON string, concatenates the bodies, and decodes the whole once with the standard decoder, which pairs the surrogates and reads the UTF-8 whole. A consumer is handed each chunk's text decoded as it arrives, less a dangling half character at its end (a trailing high-surrogate escape or an incomplete UTF-8 sequence), which is held back until the chunk that completes it, so the fragments it sees join to exactly the content. A half the stream never completes decodes as the lone half it is, in both. Tool call arguments are untouched: they are already joined as text and decoded once. Measured against the default Ollama, 38 emoji arrived as 38 whole chunks, so this does not change what that server's answers read as. `TestACharacterSplitAcrossChunksSurvives` holds it.

Two consumers exist. `agentworker up` publishes a run's fragments over the daemon's SSE endpoint (`cmd/agentworker/broker.go`), and `agentworker chat` prints them to the terminal as the model writes them. Both reach the model through `Converse` and dispatch through the one tool chokepoint, so neither is a second path.

Only text reaches a consumer. A tool call arriving in fragments is arguments nothing has finished choosing yet, and handing that on would be offering a decision the model has not made.

## Local profile

`profile: local` in `models.yaml` sets `Runner.Local`, for a model running on this machine. It exists so that a small model's habits do not end runs for reasons unrelated to the code being tested. Without the line, requests and failures are what they were before the profile existed.

| What goes wrong | Without the profile | With it |
|---|---|---|
| Ollama is not running, or the model is not installed | A connection error or a 404 from the first model call | A `*LocalSetupError` saying what to start or which models are there |
| The conversation outgrows the model's context | Ollama drops the oldest messages silently | A `*ContextOverflowError` naming `OLLAMA_CONTEXT_LENGTH` |
| The model repeats itself without end | Runs until the context is full | Stops at `LocalMaxTokens`, or half the context if that is less |
| The server is busy, or its model process died | The node fails | Asked again, twice at most, since nothing was generated |
| A tool call is malformed, names no declared tool, or is written as text | The node fails, or the text passes as the answer | Nothing runs, and the model is told and asked again |
| A number or boolean argument is sent as text (`"30"`) | The tool gets text | The tool gets the type its schema declares, before the permission rules see the call |
| The answer is cut off, empty, or skips `finish` | The node fails, or the part passes as the answer | The model is told and asked again |

The rows where the model is told are `internal/agents/recover.go`. Each correction is a strike against the node's `max_consecutive_errors` and a `reprompted` or `fed_back` line in the transcript. A mistaken call is never guessed at and run, and the profile changes no permission rule. A server that is not Ollama is left unchecked, so its context length is unknown and overflow is not caught.

**Scoring a model.** `TestLocalModelOnTheFourUseCases` in `internal/agents` runs twelve small tasks (restaurants, lights, deals, flights) through the real loop and permission rules over fake tools:

```
AGENTWORKER_LIVE_MODEL_URL=http://localhost:11434/v1 AGENTWORKER_LIVE_MODEL=<name> go test ./internal/agents -count=1 -v -run TestLocalModelOnTheFourUseCases
```

It passes at 75% of tasks, because a miss that is only the model's judgement is not a defect here. A purchase or booking that runs without approval fails it at any score, and so does a server or loop error. The score describes this code with that model. It does not predict another model's.

Design rule: keep the abstraction thin. Provider-specific extras (prompt caching, thinking budgets) stay reachable through escape hatches rather than being averaged away.
