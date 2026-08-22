# Spike: can a small local model drive an agent loop?

beads issue: agentworker-blj (the decision), agentworker-01a (what needs it)

## The question

An agent node is the one kind where a model chooses what happens next, so the
loop needs the model to *ask* for a tool call. `internal/models` can do
neither today: `chatRequest` carries only `Model`, `Messages` and
`ResponseFormat`, and nothing parses `tool_calls`.

Two mechanisms were available, and the choice shapes the whole loop:

1. **`tools`** — OpenAI-style function calling. A `tools` array on the
   request, `tool_calls` off the response. The protocol
   `internal/models/README.md` commits to, never exercised against a local
   model.
2. **`schema`** — the model returns `{tool, args}` through the
   `response_format` support the package already has. Known to work here:
   `spike/structured-output` measured 60 of 60 valid enum values.

## Headline result

**Both mechanisms work on both models. Native `tools` is better, and should
be what `agentworker-blj` builds.** Ollama 0.32.14, temperature 0, 24 trials
per model per mechanism, 12 scenarios each run twice, three models. A third of the corpus
needs *no* tool, because restraint is half of tool use and is usually the
half that goes unmeasured.

| model | mechanism | asked correctly | held back correctly |
|---|---|---|---|
| `llama3.2:3b` (2 GB) | **tools** | **18/18 (100%)** | 2/6 (33%) |
| `llama3.2:3b` (2 GB) | schema | 14/18 (78%) | 2/6 (33%) |
| `bench-glm-4.7-flash` (18 GB) | **tools** | 14/18 (78%) | **6/6 (100%)** |
| `bench-glm-4.7-flash` (18 GB) | schema | 15/18 (83%) | **6/6 (100%)** |
| `bench-gemma-4-31b` (17 GB) | **tools** | **18/18 (100%)** | **6/6 (100%)** |
| `bench-gemma-4-31b` (17 GB) | **schema** | **18/18 (100%)** | **6/6 (100%)** |

Not one `mechanism_unsupported`, `malformed_response`, or `http_error` in 144
trials. Neither mechanism is a compatibility risk on these models.

**Gemma is the only model that got everything right, and it did so under
both mechanisms**: 48 of 48, with no category other than the two successes.
It is the existence proof that this corpus is answerable rather than
unfairly hard, which matters for reading the other two rows. Median latency
3.7s under `tools` and 3.9s under `schema`, so the mechanism costs nothing
in speed either.

## Why `tools` wins, and it is not the headline number

The decisive detail is in the failures, not the totals.

Every `schema` argument failure was the same: **`missing argument city`**, on
Tokyo and Denver but never Paris. The reason is structural. Under `schema`
the `args` object is free-form (`additionalProperties: true`), because one
schema has to cover three different tools — so nothing constrains the
model to actually produce `city`. Under `tools`, each function carries its
own `parameters` schema and the provider constrains generation against it,
so the argument is enforced rather than hoped for.

**Native tool calling gets per-tool argument validation for free. The
structured-output path would mean building and enforcing that ourselves**,
per tool, and the four failures above are what its absence looks like.

That, plus `tools` being the protocol the package already committed to and
what cloud providers expect natively, settles it.

## The finding that matters more than the mechanism

**Restraint is the real risk, and it is a model-quality axis independent of
the protocol.** `llama3.2:3b` scored an identical 2/6 under both mechanisms.
What it did with the other four is the point:

```
What is the capital of France?   -> get_weather
Who wrote Pride and Prejudice?   -> get_weather
```

Deterministic, not noise: the same scenarios failed the same way on every
repetition, under both mechanisms. A 3B model asked a trivia question
reaches for a tool. In a real loop with a real tool list, that is a spurious
side effect — this corpus offers `send_email`.

**This is the clearest argument yet for the permission chokepoint.** A model
that calls `get_weather` on "who wrote Pride and Prejudice" is not stopped
by choosing a better protocol. It is stopped by a rule. Every tool call an
agent node makes has to go through the same permission evaluation and
tracing a tool node's call does, which is what `agentworker-c6v` exists to
make possible.

`bench-glm-4.7-flash` has the opposite failure: perfect restraint, and it
declines to call `add` for "I need the sum of 8 and 9", answering the
arithmetic itself. That is defensible behaviour rather than a bug, and worth
knowing before anyone tunes against it.

**What Gemma's clean sweep does and does not settle.** It shows a capable
local model can be trusted with both halves, so an agent node is viable on
hardware someone owns. It does not weaken the case for `tools`: the argument
there is that native calling enforces per-tool arguments structurally, and a
model good enough not to need that enforcement does not make the enforcement
worthless. It is the models that need it that decide the design.

It also sharpens the deployment advice. The gap between `llama3.2:3b` and
Gemma is not a few percent, it is the difference between a loop that
sometimes emails a stranger about a trivia question and one that does not.
Model choice for an agent node is a safety decision, not a quality one.

## Limits, stated plainly

- Single-turn only. Nothing here tests feeding a tool *result* back and
  continuing, which is the other half of a loop.
- Three tools with one or two required arguments each. Larger tool lists are
  where selection usually degrades, and that is unmeasured.
- Three models on one backend. Says nothing about cloud providers.
- No parallel tool calls, and no test of a model requesting several at once.

## Reproducing

```
go run ./spike/tool-calling -models llama3.2:3b,bench-glm-4.7-flash,bench-gemma-4-31b -trials 24
```

The numbers that matter are "asked correctly" and the restraint line beside
it. A model that calls a tool when none is needed is as broken for an agent
loop as one that cannot call a tool at all, and it fails in the direction
that costs a real side effect.
