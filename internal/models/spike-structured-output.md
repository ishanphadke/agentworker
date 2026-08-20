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

**Run against two real models on 2026-08-19. 60 trials, 60 valid enum
values, zero protocol failures.**

| model | valid enum returned | matched the expected route |
|---|---|---|
| `llama3.2:3b` (2 GB) | **30/30 (100%)** | 21/30 |
| `bench-glm-4.7-flash` (18 GB) | **30/30 (100%)** | 29/30 |

Across all 60 trials only two categories occurred, and both are successes at
the protocol level: `success_valid_and_expected` (50) and
`success_valid_but_unexpected_route` (10). Not one
`invalid_enum_value`, `malformed_json`, `missing_route_field`,
`empty_content`, `model_refusal`, `http_error`, `request_error` or
`response_envelope_parse_error`.

**The design question this spike existed to answer is settled: a
JSON-schema `response_format` with an enum field does reliably return a
value from that enum, including on a 3B model.** The route-label mechanism
`ModelNode` and `validate.go` are built around works.

The second column is a different question and should not be read as a
failure rate. A route that is valid but not the one a human would have
picked is a model-quality result, not a plumbing one: the enum constraint
held in every case, and the engine cannot tell the difference because both
are legal routes. The gap between the 3B model (21/30) and the larger one
(29/30) is the honest cost of running small, and it is a reason to pick
models carefully rather than a reason to distrust the mechanism.

## How these numbers were produced

Ollama 0.32.14 on an Apple Silicon machine, reached over an SSH tunnel to
keep the harness running from the repo rather than installing a toolchain on
the model host. 30 trials per model, cycling the 12 built-in support-ticket
scenarios, temperature 0.7, via the OpenAI-compatible
`/v1/chat/completions` surface with
`{"type": "json_schema", "json_schema": {"strict": true, ...}}`.

```
go run ./spike/structured-output \
  -models llama3.2:3b,bench-glm-4.7-flash \
  -trials 30 -out results.jsonl
```

Both models were served by the same Ollama instance, so the result is a
property of that backend's schema enforcement as much as of the models.

**What this does not cover.** All 12 scenarios are clear-cut support
tickets. Nothing here tests an ambiguous input, an adversarial one, a
deeply nested schema, or a large enum. 60/60 says the mechanism works for
well-formed cases on this backend; it is not a claim about every schema a
graph author might write.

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

Now verified rather than conditional.

- **The routing design is sound and can be trusted.** Schema-constrained
  decoding held in 60 of 60 trials across a 3B and an 18B-class model. The
  `validate.go` load-time rule (an `output_schema` is required whenever
  `routes` are declared) is doing real work and should stay.

- **The three unknowns this spike was written to close are closed:**
  1. *Does Ollama's `/v1/chat/completions` actually enforce the schema, or
     silently fall back to unconstrained generation?* It enforces. A silent
     fallback would have shown up as `malformed_json` or
     `invalid_enum_value`; neither occurred once.
  2. *Do small models support this at all, or only above some size?*
     `llama3.2:3b` returned a valid enum value 30 times out of 30. There is
     no observed size threshold for the constraint itself.
  3. *What is the confused-but-valid rate?* 9/30 on the 3B model, 1/30 on
     the larger one. Real, and entirely a model-quality axis: every one of
     those was a legal route the engine had to honour.

- **Keep the repair loop, and expect it to be cold.** `repair.go` should
  stay, because a mechanism that never failed in 60 trials still needs a
  defined behaviour for the trial that eventually does, and a graph author
  can write a schema stranger than the one tested here. But these numbers
  say it is a genuine fallback rather than a hot path, so it should not be
  tuned or elaborated on the assumption that models routinely violate their
  schemas. They did not.

- **The finding that actually changes a decision:** the risk in model
  routing is not malformed output, it is *confidently wrong* output. The
  engine cannot detect a valid-but-wrong route, because it is
  indistinguishable from a correct one. Guarding against that is a graph
  design problem (a review step, a confirmation node) rather than something
  the runner can fix, and it argues for choosing a capable model for nodes
  whose route decides something expensive.

## Reproducing this

```
go run ./spike/structured-output \
  -models llama3.2:3b,bench-glm-4.7-flash \
  -trials 30 -out results.jsonl
```

Point `-base-url` at any OpenAI-compatible endpoint. The number that matters
is "valid enum value returned"; anything under 100% is a real failure the
routing design has to account for, and the categorized counts underneath say
which kind.
