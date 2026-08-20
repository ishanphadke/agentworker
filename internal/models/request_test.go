package models

import "testing"

func TestBuildRequestSetsResponseFormatFromSchema(t *testing.T) {
	schema := map[string]any{
		"type":       "object",
		"properties": map[string]any{"risk_level": map[string]any{"type": "string"}},
	}
	req := buildRequest("smart", initialMessages("assess this"), schema)

	if req.Model != "smart" {
		t.Errorf("Model = %q, want %q", req.Model, "smart")
	}
	if len(req.Messages) != 1 || req.Messages[0].Role != "user" || req.Messages[0].Content != "assess this" {
		t.Errorf("Messages = %+v, want a single user turn with the prompt verbatim", req.Messages)
	}
	if req.ResponseFormat == nil {
		t.Fatal("ResponseFormat is nil, want it set from schema")
	}
	if req.ResponseFormat.Type != "json_schema" {
		t.Errorf("ResponseFormat.Type = %q, want json_schema", req.ResponseFormat.Type)
	}
	if !req.ResponseFormat.JSONSchema.Strict {
		t.Error("JSONSchema.Strict = false, want true so the server constrains generation")
	}
	got, ok := req.ResponseFormat.JSONSchema.Schema["properties"]
	if !ok {
		t.Fatal("JSONSchema.Schema lost the properties block")
	}
	if _, ok := got.(map[string]any)["risk_level"]; !ok {
		t.Error("JSONSchema.Schema does not carry through the node's output_schema")
	}
}

// A model node that declares no routes was never required to declare
// output_schema either (validate.go only requires one when the other is
// present), so the request should just ask for a plain completion.
func TestBuildRequestOmitsResponseFormatWithNoSchema(t *testing.T) {
	req := buildRequest("smart", initialMessages("summarize this"), nil)
	if req.ResponseFormat != nil {
		t.Errorf("ResponseFormat = %+v, want nil when the node has no output_schema", req.ResponseFormat)
	}
}

func TestInitialMessagesSendsThePromptVerbatim(t *testing.T) {
	msgs := initialMessages("do the thing")
	if len(msgs) != 1 {
		t.Fatalf("len(msgs) = %d, want 1", len(msgs))
	}
	if msgs[0].Role != "user" {
		t.Errorf("Role = %q, want user", msgs[0].Role)
	}
	if msgs[0].Content != "do the thing" {
		t.Errorf("Content = %q, want the prompt unchanged", msgs[0].Content)
	}
}
