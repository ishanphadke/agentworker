package tools

import (
	"context"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
)

func TestRegistryRegisterAndGet(t *testing.T) {
	r := NewRegistry()
	if err := r.Register(Uppercase); err != nil {
		t.Fatalf("Register: %v", err)
	}

	got, ok := r.Get("uppercase")
	if !ok {
		t.Fatal("Get did not find the registered tool")
	}
	if got.Name != "uppercase" {
		t.Errorf("Name = %q, want uppercase", got.Name)
	}

	if _, ok := r.Get("nonexistent"); ok {
		t.Error("Get found a tool that was never registered")
	}
}

func TestRegistryNamesSorted(t *testing.T) {
	r := NewRegistry()
	if err := r.Register(Add); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := r.Register(Uppercase); err != nil {
		t.Fatalf("Register: %v", err)
	}

	names := r.Names()
	if len(names) != 2 || names[0] != "add" || names[1] != "uppercase" {
		t.Errorf("Names = %v, want [add uppercase]", names)
	}
}

func TestRegistryRejectsAToolWithNoSurface(t *testing.T) {
	r := NewRegistry()
	err := r.Register(Tool{
		Name:    "no_surface",
		Handler: func(context.Context, map[string]any) (engine.Writes, error) { return nil, nil },
	})
	if err == nil {
		t.Fatal("want an error registering a tool with no Surface func")
	}
}

func TestRegistryRejectsAToolWithBothSurfaceForms(t *testing.T) {
	r := NewRegistry()
	err := r.Register(Tool{
		Name:            "two_surfaces",
		Surface:         func(map[string]any) string { return "" },
		SurfaceOrRefuse: func(map[string]any) (string, error) { return "", nil },
		Handler:         func(context.Context, map[string]any) (engine.Writes, error) { return nil, nil },
	})
	if err == nil {
		t.Fatal("want an error registering a tool with both Surface and SurfaceOrRefuse: only one of them can be the string permissions match against")
	}
}

func TestRegistryRejectsAToolWithNoHandler(t *testing.T) {
	r := NewRegistry()
	err := r.Register(Tool{
		Name:    "no_handler",
		Surface: func(map[string]any) string { return "" },
	})
	if err == nil {
		t.Fatal("want an error registering a tool with no Handler")
	}
}

func TestRegistryRejectsAToolWithNoName(t *testing.T) {
	r := NewRegistry()
	err := r.Register(Tool{
		Surface: func(map[string]any) string { return "" },
		Handler: func(context.Context, map[string]any) (engine.Writes, error) { return nil, nil },
	})
	if err == nil {
		t.Fatal("want an error registering a tool with no name")
	}
}

// The two sample tools exist to prove the dispatch path end to end, but
// their own behaviour should still be correct: this is what a table-driven
// test over Handler catches without a whole executor in the loop.
func TestSampleToolHandlers(t *testing.T) {
	cases := []struct {
		name string
		tool Tool
		args map[string]any
		want engine.Writes
	}{
		{"uppercase", Uppercase, map[string]any{"text": "hello"}, engine.Writes{"result": "HELLO"}},
		{"uppercase empty", Uppercase, map[string]any{"text": ""}, engine.Writes{"result": ""}},
		{"add", Add, map[string]any{"a": 2, "b": 3}, engine.Writes{"sum": 5}},
		{"add negative", Add, map[string]any{"a": -1, "b": 1}, engine.Writes{"sum": 0}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.tool.Handler(context.Background(), tc.args)
			if err != nil {
				t.Fatalf("Handler: %v", err)
			}
			for k, want := range tc.want {
				if got[k] != want {
					t.Errorf("%s = %v, want %v", k, got[k], want)
				}
			}
		})
	}
}

func TestAddRejectsNonNumericArguments(t *testing.T) {
	if _, err := Add.Handler(context.Background(), map[string]any{"a": "not a number", "b": 1}); err == nil {
		t.Fatal("want an error for a non-numeric argument")
	}
}
