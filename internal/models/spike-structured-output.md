# Spike: does structured output reliably yield a route label?

beads issue: agentworker-6iq

## What this checks

`internal/engine/graph.go`'s `ModelNode` doc comment and `internal/engine/validate.go`'s
model-node validation both assume a specific mechanism: a node that declares
`routes` must also declare an `output_schema` with an enum field, "because a
route label has to come from a declared enum, or load-time checking against
the edges is not possible." `internal/models/README.md` commits the whole
package to one protocol, the OpenAI-compatible chat completions API, with
`response_format` / JSON schema as the structured-output mechanism.

So the concrete question is: does a POST to an OpenAI-compatible
`/v1/chat/completions` endpoint, with a JSON-schema `response_format`
containing an enum field, reliably return a valid enum value from a small
local model? Ollama exposes this surface, so it is the practical test
target.

## Headline finding

**Harness built and ready, but could not be executed against a real model in
this environment.** This environment has no reachable OpenAI-compatible
inference endpoint: no `ollama` binary is installed, nothing listens on
`localhost:11434`, and there is no `OPENAI`/`OLLAMA` configuration pointing
elsewhere. Outbound HTTPS to the general internet does work (plain `curl` to
public sites succeeds), but there is no running model server to reach, and
installing a runtime plus pulling multi-gigabyte model weights is outside
the scope of this spike and would need explicit sign-off given the
sandbox's rules around downloading and executing new software.

**No pass/fail numbers below are from a real model.** Any percentage in this
document that looks like a result is either a description of the harness's
own self-test against a fake, hand-scripted server (used only to confirm
the harness's parsing/categorization logic is correct) or is explicitly
marked as not yet collected. Do not treat anything here as evidence about
real model behavior.

## What was verified in this environment

1. **Reachability check, honestly negative.** `curl -s http://localhost:11434/api/tags`
   fails to connect (`connection refused`); `which ollama` finds nothing;
   `ps aux | grep ollama` finds no process; no `OLLAMA_*`/`OPENAI_*` env vars
   are set. General internet egress works (`curl https://1.1.1.1` and
   `curl https://api.ollama.com` both return HTTP responses), which rules out
   "no network at all" as the reason and confirms it specifically is "no
   inference server available."
2. **The harness builds and runs.** `gofmt -l .`, `go vet ./...`, and
   `go build ./...` are all clean from the repo root with the harness in
   place.
3. **The harness's request shape is right and its categorization logic is
   correct**, verified against a small local fake HTTP server (not a real
   model) that returned five different canned response shapes on a
   round-robin: a valid enum value, an invalid enum value, truncated/malformed
   JSON, a JSON object missing the `route` field, and an HTTP 500. The harness
   correctly bucketed all five into `success_valid_but_unexpected_route`,
   `invalid_enum_value`, `malformed_json`, `missing_route_field`, and
   `http_error` respectively, and its reachability probe correctly refused to
   run at all against `localhost:11434` before any trials, with a clear
   message pointing at `ollama serve`. This confirms the harness itself is
   not the reason no real data exists here, only the absence of a model
   server is.

## The harness

`spike/structured-output/main.go` — a standalone `package main`, stdlib only
(`net/http` + `encoding/json`, nothing else), not imported by anything else
in the module and not wired into `internal/models` or any runner registry.

What it does:

- Builds an OpenAI-compatible chat completion request whose `response_format`
  is `{"type": "json_schema", "json_schema": {"strict": true, "schema": {...}}}`,
  where the schema requires an object with a `route` field constrained to the
  enum `["billing", "technical", "account", "shipping", "other"]` — modeled
  directly on the shape `ModelNode.OutputSchema` + `Routes` describes.
- Sends it against a rotating set of 12 short support-ticket-style scenarios
  (e.g. "I was charged twice for my subscription this month." → expected
  `billing`), cycling through them for a configurable number of trials per
  model (default 30).
- Categorizes every trial into one of: `success_valid_and_expected`,
  `success_valid_but_unexpected_route`, `invalid_enum_value`,
  `malformed_json`, `missing_route_field`, `empty_content`, `model_refusal`,
  `http_error`, `request_error`, `response_envelope_parse_error`. The
  expected-route match is a secondary, informational signal about model
  quality — the primary signal this spike cares about is "valid enum value
  or not," since that is what the engine's load-time validation actually
  depends on.
- Prints a per-trial log and a per-model summary; can optionally dump raw
  per-trial JSON via `-out`.
- Refuses to run (with a clear message) if a GET to `<base-url>/models`
  doesn't succeed first, rather than burning trials against nothing.

### How to run it for real

On a machine with Ollama installed and at least one small model pulled:

```bash
ollama serve &                      # if not already running
ollama pull llama3.2                # or another small model already on hand
ollama pull qwen2.5:3b              # a second model gives a cross-model signal

cd <repo root>
go run ./spike/structured-output \
  -models llama3.2,qwen2.5:3b \
  -trials 30 \
  -out /tmp/structured-output-results.jsonl
```

Flags: `-base-url` (default `http://localhost:11434/v1`), `-models`
(comma-separated, must already be pulled), `-trials` (per model, default 30),
`-temperature` (default 0.7), `-timeout` (default 60s per request), `-out`
(optional JSONL dump of every trial for later inspection).

Read the per-model summary block: the percentage next to "valid enum value
returned" is the number that matters for this design question. Anything
under 100% is a real failure the routing design has to account for; the
categorized failure counts underneath say which kind.

## Recommendation

Because there is no real data yet, this is a conditional recommendation
based on the mechanism, not a verified one — it should not be treated as
confirmation the design is safe, only as the best available reasoning until
someone runs the harness above against a real Ollama install.

- **The design is directionally reasonable but should not be trusted
  as-is until the harness above actually runs.** JSON-schema-constrained
  decoding (grammar-based sampling restricted to the schema) is a mechanical
  guarantee for well-supported backends: it makes syntactically invalid JSON
  and out-of-schema enum values structurally impossible, provided the
  backend genuinely enforces the grammar rather than just prompting the
  model to try. Ollama has documented structured-output support, but
  "documented" and "works reliably across the small local models this
  project targets" are different claims, and this spike exists precisely
  because that gap has never been checked.
- **The load-bearing unknowns this spike was supposed to close, and still
  has not:**
  1. Does Ollama's OpenAI-compatible `/v1/chat/completions` actually enforce
     the schema (rejecting/constraining generation), or does it silently
     fall back to unconstrained generation for models or versions that
     don't support it? A silent fallback is worse than an explicit error,
     because it means requests fail the exact way this harness would
     categorize as `malformed_json` or `invalid_enum_value`, not
     `http_error`.
  2. Do small models (1B-3B parameter range, the ones a laptop-friendly local
     setup would actually use) support this at all, or does structured
     output only kick in reliably above some model size / instruction-tuning
     threshold?
  3. What is the failure rate when it does work but the model is simply
     confused (`success_valid_but_unexpected_route` in this harness's
     terms)? That is a model-quality problem, not a plumbing problem, but it
     still affects whether "routing via structured output" is usable
     end-to-end.
- **What the engine design should have regardless of the answer:** the
  `validate.go` load-time check (output_schema required whenever routes are
  declared) is correct and should stay — it is necessary but not sufficient,
  since it only checks the graph definition, not runtime behavior. What is
  still missing at the runner layer (`internal/models`, not built yet) is a
  **runtime guard**: if the model returns content that fails to parse as the
  schema, or parses but the enum value isn't one of the declared routes, the
  runner needs a defined behavior rather than crashing the run — most likely
  a bounded retry-with-repair (re-prompt with the parse error and ask again,
  once or twice) falling through to the existing `ErrorRoute` mechanism
  already defined in `internal/engine/graph.go` if repair also fails. That
  fallback path should exist regardless of what real numbers eventually
  come back, because even a 99%-reliable mechanism needs a defined behavior
  for the 1%. If real trials later show a high raw failure rate (say,
  double-digit percent) on the models this project actually intends to
  support, that upgrades from "nice to have" to "required before
  `internal/models` ships."

## Next step

Whoever has access to a real Ollama install should run the command above
and paste the resulting per-model summaries back into this file (or a
follow-up section), replacing this conditional recommendation with a
verified one.
