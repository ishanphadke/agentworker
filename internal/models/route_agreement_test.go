package models

import (
	"fmt"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// Load-time validation and the runtime router must agree about which
// routes a schema offers, and nothing but this test makes them.
//
// engine.validateModelRoutes refuses a definition whose declared routes
// match no property's enum. routeProperty, here, picks the property that
// decides the edge at run time. They are in different packages because the
// engine cannot import this one, so the rule is written twice, and a drift
// between them is not a style problem: if validation is looser the run
// pays for a model call and then dies on the answer, and if it is stricter
// a graph that would have run is refused.
//
// The case that matters most and is easiest to lose is duplicate labels.
// Both sides compare multisets, so routes [a a b] do not match enum [a b],
// and a set comparison on either side would pass this test's other rows
// while breaking that one. That is the drift this exists to catch.
func TestValidationAndRoutingAgreeOnWhatASchemaOffers(t *testing.T) {
	cases := []struct {
		name   string
		enum   []string
		routes []string
	}{
		{"exact match", []string{"low", "high"}, []string{"low", "high"}},
		{"different order", []string{"high", "low"}, []string{"low", "high"}},
		{"enum offers more", []string{"low", "mid", "high"}, []string{"low", "high"}},
		{"enum offers fewer", []string{"low"}, []string{"low", "high"}},
		{"disjoint", []string{"yes", "no"}, []string{"low", "high"}},
		{"duplicate route, set-equal", []string{"a", "b"}, []string{"a", "a", "b"}},
		{"duplicate on both sides", []string{"a", "a", "b"}, []string{"a", "a", "b"}},
		{"duplicate enum only", []string{"a", "a", "b"}, []string{"a", "b"}},
		{"three exact", []string{"x", "y", "z"}, []string{"x", "y", "z"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			schema := map[string]any{
				"type": "object",
				"properties": map[string]any{
					"pick": map[string]any{"type": "string", "enum": anyStrings(tc.enum)},
				},
			}

			_, routes, err := routeProperty(schema, tc.routes)
			runtimeAccepts := routes && err == nil

			loadErr := loadWithRoutes(t, tc.enum, tc.routes)
			loadAccepts := loadErr == nil

			if runtimeAccepts != loadAccepts {
				t.Errorf("routeProperty accepts=%v but Load accepts=%v for enum %v routes %v\nload error: %v\n"+
					"the two rules have drifted: a graph is either refused when it would have run, or accepted and then paid for a model call it cannot use",
					runtimeAccepts, loadAccepts, tc.enum, tc.routes, loadErr)
			}
		})
	}
}

func anyStrings(in []string) []any {
	out := make([]any, len(in))
	for i, s := range in {
		out[i] = s
	}
	return out
}

// loadWithRoutes builds the smallest graph with one routing model node and
// returns what Load says about it.
func loadWithRoutes(t *testing.T, enum, routes []string) error {
	t.Helper()

	quoted := func(in []string) string {
		parts := make([]string, len(in))
		for i, s := range in {
			parts[i] = fmt.Sprintf("%q", s)
		}
		return "[" + strings.Join(parts, ", ") + "]"
	}

	var edges strings.Builder
	seen := map[string]bool{}
	for _, r := range routes {
		if seen[r] {
			continue
		}
		seen[r] = true
		fmt.Fprintf(&edges, "    %q: done\n", r)
	}

	def := fmt.Sprintf(`
version: v1
name: agreement
entry: pick
state:
  out: string
nodes:
  done:
    kind: function
    fn: noop
  pick:
    kind: model
    model: fast
    prompt: Choose.
    routes: %s
    output_schema:
      type: object
      properties:
        pick: { type: string, enum: %s }
    outputs: {}
edges:
  pick:
%s`, quoted(routes), quoted(enum), edges.String())

	_, err := engine.Load([]byte(def), nil)
	return err
}
