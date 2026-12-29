package tools

import (
	"context"
	"fmt"
	"strings"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// Uppercase and Add are small, safe, illustrative native tools: neither
// shells out, touches the network, or reads or writes the filesystem. They
// exist to prove the dispatch chokepoint end to end, not as tools a real
// agent would be given. Uppercase reads a value from state and formats it;
// Add is trivially deterministic arithmetic, the same "exact computation,
// so a tool rather than a model" case internal/engine/DESIGN.md gives for
// why a workflow reaches for a tool node at all.

// Uppercase reads a "text" argument and writes its upper-cased form to the
// "result" channel.
var Uppercase = Tool{
	Name:        "uppercase",
	Description: "Upper-cases a piece of text.",
	Channels:    []string{"result"},
	Repeatable:  true,
	Parameters: map[string]any{
		"type":       "object",
		"properties": map[string]any{"text": map[string]any{"type": "string"}},
		"required":   []any{"text"},
	},
	Surface: func(args map[string]any) string {
		return fmt.Sprint(args["text"])
	},
	Handler: func(_ context.Context, args map[string]any) (engine.Writes, error) {
		text, _ := args["text"].(string)
		return engine.Writes{"result": strings.ToUpper(text)}, nil
	},
}

// Add reads "a" and "b" as integers and writes their sum to "sum".
var Add = Tool{
	Name:        "add",
	Description: "Adds two integers.",
	Channels:    []string{"sum"},
	Repeatable:  true,
	Parameters: map[string]any{
		"type": "object",
		"properties": map[string]any{
			"a": map[string]any{"type": "integer"},
			"b": map[string]any{"type": "integer"},
		},
		"required": []any{"a", "b"},
	},
	Surface: func(args map[string]any) string {
		return fmt.Sprintf("%v+%v", args["a"], args["b"])
	},
	Handler: func(_ context.Context, args map[string]any) (engine.Writes, error) {
		a, err := asInt(args["a"])
		if err != nil {
			return nil, fmt.Errorf("argument a: %w", err)
		}
		b, err := asInt(args["b"])
		if err != nil {
			return nil, fmt.Errorf("argument b: %w", err)
		}
		return engine.Writes{"sum": a + b}, nil
	},
}

func asInt(v any) (int, error) {
	switch n := v.(type) {
	case int:
		return n, nil
	case int64:
		return int(n), nil
	case float64:
		return int(n), nil
	default:
		return 0, fmt.Errorf("want a number, got %T", v)
	}
}
