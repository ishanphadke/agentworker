package agents

import (
	"fmt"
	"slices"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/models"
)

// finishTool is the name of the call a model makes to end a node that has
// more than one route. Its one argument names the route to take.
//
// It reaches the model as a function beside the node's tools because that
// is the one channel the loop already has for a decision the model makes,
// and a provider constrains a function's arguments to its schema, so an
// enum of the node's routes is checked before the answer even arrives.
// But it is not a tool. Nothing registers it and nothing dispatches it:
// the loop reads it off the turn before settle ever sees the turn's
// calls, so it is never evaluated against a rule set and never recorded
// as a span. A node may not declare a tool by this name (see specs), so
// a call named finish has exactly one meaning wherever it appears.
const finishTool = "finish"

// finishRoutes is what finish has to offer: the node's declared routes
// less the reserved error route. The validator lets a node declare error
// beside a wired error edge, but the executor never counts that edge as a
// way a node leaves by having succeeded (see waysOut in
// internal/engine/execute.go), so a finish that enumerated n.Routes
// verbatim let the model name it and sent a node that had succeeded down
// the edge meant for one whose retries were spent. Leaving it out here
// keeps the count below in step with the executor's, and keeps the enum
// from showing the model a route it must not take.
func finishRoutes(n *engine.Node) []string {
	var out []string
	for _, r := range n.Routes {
		if r != engine.ErrorRoute {
			out = append(out, r)
		}
	}
	return out
}

// offersFinish reports whether the node is given the finish call. A node
// with one way out or none has nothing to choose, and the executor takes
// its only route on an empty label as it always has, so such a node is
// offered nothing and its request is what it was before finish existed.
func offersFinish(n *engine.Node) bool {
	return len(finishRoutes(n)) > 1
}

// finishSpec describes finish to the model for a node with these routes.
func finishSpec(routes []string) models.ToolSpec {
	return models.ToolSpec{
		Name:        finishTool,
		Description: "Ends this node's work and takes the named route. Call it on its own, as the only call of the turn, once there is nothing left to do.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"route": map[string]any{"type": "string", "enum": routes},
			},
			"required":             []string{"route"},
			"additionalProperties": false,
		},
	}
}

// finishCalled reads a turn for the finish call and returns the route it
// named. A turn without one comes back with called false: it is the
// model's next batch of tool calls, and the loop settles it as usual.
//
// The route is checked against the node's declared routes even though the
// schema's enum already constrains it. A server that ignores schemas, or
// a model that answers with a label it invented, gets a node error rather
// than a route the graph has no edge for. Finish alongside other calls in
// the same turn is refused too: the model asked for work and, in the same
// breath, for the node to end before it could read the result, and
// neither running that work nor dropping it is a reading to guess at.
func finishCalled(n *engine.Node, calls []models.ToolCall) (route string, called bool, err error) {
	for _, c := range calls {
		if c.Name != finishTool {
			continue
		}
		if len(calls) > 1 {
			return "", false, fmt.Errorf("agents: node %q: the model called %s alongside %d other call(s) in the same turn, and a node cannot end and keep working at once", n.ID, finishTool, len(calls)-1)
		}
		route, _ := c.Arguments["route"].(string)
		if routes := finishRoutes(n); !slices.Contains(routes, route) {
			return "", false, fmt.Errorf("agents: node %q: the model called %s with route %q, which the node does not declare (its routes are %v)", n.ID, finishTool, route, routes)
		}
		return route, true, nil
	}
	return "", false, nil
}
