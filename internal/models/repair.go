package models

import (
	"context"
	"fmt"
)

// This file is the within-one-attempt repair loop: when a model returns
// content that fails to parse as output_schema, or a route label outside
// its declared enum, resolve re-prompts with the specific problem, up to a
// bounded number of times, before giving up.
//
// This is deliberately a different loop from internal/engine/execute.go's
// runNode, which bounds how many times the executor calls Runner.Run again
// across separate super-steps (engine.RetryPolicy). That ceiling is scoped
// to the run and survives a node failing and being reached again by an
// error route; this one lives entirely inside a single call to Run and
// never hands control back to the executor between tries. The executor's
// ceiling only ever sees one outcome per call to Run: success, or the
// error resolve returns once every repair attempt here is spent.
//
// The two ceilings multiply, and neither one is stated in terms of the
// other. A node gets PerEntry*MaxEntries attempts from the executor, and
// each of those spends up to 1+RepairAttempts model calls here, so one node
// can cost PerEntry*MaxEntries*(1+RepairAttempts) calls in a single run.
// That is 3 with everything left at its default, and 27 for a node
// declaring per_entry: 3 alongside max_entries: 3, which is worth knowing
// before pointing this at a metered provider.
//
// The spike at agentworker-6iq could not measure how often a repair is
// needed against a real model, but its actionable conclusion does not wait
// on that number: whatever the real reliability turns out to be, this loop
// is what stands between a model that briefly gets the shape wrong and a
// run failing outright.

// completer sends one chat request and returns the assistant's raw
// content, or a protocol-level error. Kept as a function value rather than
// a method call baked into resolve so the repair loop can be tested
// without a real (or fake) HTTP transport.
type completer func(ctx context.Context, req chatRequest) (string, error)

// resolve runs the repair loop. schema and routeProp may be empty/absent,
// which happens for a model node that declares no routes (see
// routeProperty), in which case there is nothing to repair. outputs is
// the node's property-to-channel map, which buildWrites needs and nothing
// in the loop itself looks at.
func resolve(
	ctx context.Context,
	send completer,
	model string,
	schema map[string]any,
	outputs map[string]string,
	routeProp string,
	routes []string,
	messages []chatMessage,
	repairAttempts int,
) (map[string]any, string, error) {
	var lastErr error

	for try := 0; ; try++ {
		content, err := send(ctx, buildRequest(model, messages, schema))
		if err != nil {
			// A protocol-level failure, not a schema mismatch: re-prompting
			// the same broken exchange will not help, so this returns
			// straight through rather than spending a repair attempt on it.
			return nil, "", err
		}

		values, route, perr := parseAttempt(content, schema, routeProp, routes)
		if perr == nil {
			return buildWrites(outputs, values), route, nil
		}
		lastErr = perr

		if try >= repairAttempts {
			return nil, "", fmt.Errorf("gave up after %d repair attempt(s): %w", repairAttempts, lastErr)
		}

		messages = append(messages,
			chatMessage{Role: "assistant", Content: content},
			chatMessage{Role: "user", Content: repairPrompt(perr)},
		)
	}
}

// parseAttempt turns one raw response into channel-ready values and a
// route label, or the specific error that made it unusable.
//
// A nil schema means the node asked for a plain, unconstrained completion
// (see buildRequest), so there is no JSON to decode and nothing to repair:
// the content is accepted as-is, and the route is whatever a single
// declared route defaults to.
func parseAttempt(content string, schema map[string]any, routeProp string, routes []string) (map[string]any, string, error) {
	if schema == nil {
		route, err := extractRoute(nil, "", routes)
		return nil, route, err
	}

	values, err := decodeOutput(content)
	if err != nil {
		return nil, "", err
	}
	if err := checkRequired(schema, values); err != nil {
		return nil, "", err
	}
	route, err := extractRoute(values, routeProp, routes)
	if err != nil {
		return nil, "", err
	}
	return values, route, nil
}

// repairPrompt turns a parse/validation failure into the next user turn.
// Naming the specific problem, rather than a generic "try again," is what
// distinguishes this from the executor's blind retry: the model gets to
// see exactly what was wrong with what it just said.
func repairPrompt(cause error) string {
	return fmt.Sprintf(
		"Your previous response could not be used: %s. Respond again with a single JSON object that satisfies the schema exactly, and nothing else.",
		cause,
	)
}
