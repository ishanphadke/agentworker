package models

import (
	"encoding/json"
	"strings"
	"testing"
)

func decodeEnvelope(t *testing.T, raw string) chatResponse {
	t.Helper()
	var resp chatResponse
	if err := json.Unmarshal([]byte(raw), &resp); err != nil {
		t.Fatalf("unmarshalling fixture: %v", err)
	}
	return resp
}

func TestChatResponseContent(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    string
		wantErr string
	}{
		{
			name: "ok",
			raw:  `{"choices":[{"message":{"content":"{\"route\":\"low\"}"}}]}`,
			want: `{"route":"low"}`,
		},
		{
			name:    "server error envelope",
			raw:     `{"error":{"message":"model not found","type":"invalid_request_error"}}`,
			wantErr: "server returned an error",
		},
		{
			name:    "no choices",
			raw:     `{"choices":[]}`,
			wantErr: "no choices",
		},
		{
			name:    "refusal",
			raw:     `{"choices":[{"message":{"refusal":"I can't help with that"}}]}`,
			wantErr: "model refused",
		},
		{
			name:    "empty content",
			raw:     `{"choices":[{"message":{"content":""}}]}`,
			wantErr: "empty content",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp := decodeEnvelope(t, tt.raw)
			got, err := resp.content()
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want it to contain %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("content(): %v", err)
			}
			if got != tt.want {
				t.Errorf("content = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestDecodeOutput(t *testing.T) {
	values, err := decodeOutput(`{"risk_level":"low","risks":["a"]}`)
	if err != nil {
		t.Fatalf("decodeOutput: %v", err)
	}
	if values["risk_level"] != "low" {
		t.Errorf("risk_level = %v, want low", values["risk_level"])
	}
}

// A bare null parses as JSON but is not an object, and unmarshalling it
// into a map leaves the map nil without reporting anything. Left alone it
// reads downstream as a response that simply set no fields, which is how a
// node returning nothing at all succeeds.
func TestDecodeOutputRejectsABareNull(t *testing.T) {
	_, err := decodeOutput(`null`)
	if err == nil {
		t.Fatal("want an error for a bare null")
	}
	if !strings.Contains(err.Error(), "not a valid JSON object") {
		t.Errorf("err = %v, want it to name the JSON problem", err)
	}
}

func TestDecodeOutputRejectsMalformedJSON(t *testing.T) {
	_, err := decodeOutput(`{"risk_level": "low"`)
	if err == nil {
		t.Fatal("want an error for truncated JSON")
	}
	if !strings.Contains(err.Error(), "not a valid JSON object") {
		t.Errorf("err = %v, want it to name the JSON problem", err)
	}
}

// contractReviewSchema mirrors testdata/workflows/valid/contract-review.yaml's
// assess node: risk_level is both the route source and a plain output
// field alongside risks.
func contractReviewSchema() map[string]any {
	return map[string]any{
		"type": "object",
		"properties": map[string]any{
			"risk_level": map[string]any{
				"type": "string",
				"enum": []any{"low", "medium", "high"},
			},
			"risks": map[string]any{
				"type":  "array",
				"items": map[string]any{"type": "string"},
			},
		},
		"required": []any{"risk_level", "risks"},
	}
}

// contractReviewOutputs is the same sample's outputs map. Both properties
// happen to land in a channel of the same name there, which is why the
// mapping went unnoticed for as long as it did.
func contractReviewOutputs() map[string]string {
	return map[string]string{"risk_level": "risk_level", "risks": "risks"}
}

func TestRoutePropertyFindsTheMatchingEnum(t *testing.T) {
	name, ok, err := routeProperty(contractReviewSchema(), []string{"low", "medium", "high"})
	if err != nil {
		t.Fatalf("routeProperty: %v", err)
	}
	if !ok || name != "risk_level" {
		t.Errorf("got (%q, %v), want (risk_level, true)", name, ok)
	}
}

// draft_redlines in the same sample has one route and a schema with no
// enum property at all: nothing to extract, and nothing needed to, since a
// node with one way out may leave its route unstated.
func TestRoutePropertyNeedsNoMatchForASingleRoute(t *testing.T) {
	schema := map[string]any{
		"type":       "object",
		"properties": map[string]any{"redlines": map[string]any{"type": "string"}},
	}
	name, ok, err := routeProperty(schema, []string{"drafted"})
	if err != nil {
		t.Fatalf("routeProperty: %v", err)
	}
	if ok || name != "" {
		t.Errorf("got (%q, %v), want (\"\", false) for a single route", name, ok)
	}
}

func TestRoutePropertyNeedsNoMatchForZeroRoutes(t *testing.T) {
	name, ok, err := routeProperty(contractReviewSchema(), nil)
	if err != nil {
		t.Fatalf("routeProperty: %v", err)
	}
	if ok || name != "" {
		t.Errorf("got (%q, %v), want (\"\", false) for zero routes", name, ok)
	}
}

func TestRoutePropertyErrorsWhenNoPropertyMatches(t *testing.T) {
	schema := map[string]any{
		"type":       "object",
		"properties": map[string]any{"summary": map[string]any{"type": "string"}},
	}
	_, ok, err := routeProperty(schema, []string{"approve", "reject"})
	if ok {
		t.Fatal("ok = true, want false: no property declares this enum")
	}
	if err == nil || !strings.Contains(err.Error(), "no property whose enum matches") {
		t.Errorf("err = %v, want it to explain no property matched", err)
	}
}

func TestRoutePropertyErrorsWhenMoreThanOneMatches(t *testing.T) {
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"a": map[string]any{"type": "string", "enum": []any{"x", "y"}},
			"b": map[string]any{"type": "string", "enum": []any{"y", "x"}},
		},
	}
	_, ok, err := routeProperty(schema, []string{"x", "y"})
	if ok {
		t.Fatal("ok = true, want false: the match is ambiguous")
	}
	if err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Errorf("err = %v, want it to call out the ambiguity", err)
	}
}

func TestExtractRoute(t *testing.T) {
	routes := []string{"low", "medium", "high"}

	t.Run("valid enum value", func(t *testing.T) {
		route, err := extractRoute(map[string]any{"risk_level": "medium"}, "risk_level", routes)
		if err != nil {
			t.Fatalf("extractRoute: %v", err)
		}
		if route != "medium" {
			t.Errorf("route = %q, want medium", route)
		}
	})

	t.Run("out of enum", func(t *testing.T) {
		_, err := extractRoute(map[string]any{"risk_level": "catastrophic"}, "risk_level", routes)
		if err == nil || !strings.Contains(err.Error(), "not one of the declared routes") {
			t.Errorf("err = %v, want it to name the enum problem", err)
		}
	})

	t.Run("missing field", func(t *testing.T) {
		_, err := extractRoute(map[string]any{"risks": []any{}}, "risk_level", routes)
		if err == nil || !strings.Contains(err.Error(), "missing required field") {
			t.Errorf("err = %v, want it to name the missing field", err)
		}
	})

	t.Run("wrong type", func(t *testing.T) {
		_, err := extractRoute(map[string]any{"risk_level": 3}, "risk_level", routes)
		if err == nil || !strings.Contains(err.Error(), "must be a string") {
			t.Errorf("err = %v, want it to name the type problem", err)
		}
	})

	t.Run("single route with no property to check", func(t *testing.T) {
		route, err := extractRoute(map[string]any{"redlines": "text"}, "", []string{"drafted"})
		if err != nil {
			t.Fatalf("extractRoute: %v", err)
		}
		if route != "drafted" {
			t.Errorf("route = %q, want the sole declared route", route)
		}
	})

	t.Run("zero routes with no property to check", func(t *testing.T) {
		route, err := extractRoute(map[string]any{}, "", nil)
		if err != nil {
			t.Fatalf("extractRoute: %v", err)
		}
		if route != "" {
			t.Errorf("route = %q, want empty for a node with no routes", route)
		}
	})
}

func TestBuildWritesIncludesEveryMappedPropertyPresentInTheResponse(t *testing.T) {
	values := map[string]any{
		"risk_level": "high",
		"risks":      []any{"auto-renews"},
		"extra":      "not declared in the schema",
	}
	writes := buildWrites(contractReviewOutputs(), values)

	if writes["risk_level"] != "high" {
		t.Errorf("writes[risk_level] = %v, want high (the route field is written too, matching contract-review.yaml's decline node reading it back)", writes["risk_level"])
	}
	if _, ok := writes["risks"]; !ok {
		t.Error("writes is missing risks")
	}
	if _, ok := writes["extra"]; ok {
		t.Error("writes should not include a field outputs never mapped")
	}
}

// A property's own name has nothing to do with where its value goes. Three
// nodes each producing "summary" into one summaries channel is the shape
// the format could not express before, and it is what the append reducer
// was always there for.
func TestBuildWritesKeysByChannelNotByPropertyName(t *testing.T) {
	writes := buildWrites(
		map[string]string{"summary": "summaries"},
		map[string]any{"summary": "the urgent threads"},
	)
	if got, ok := writes["summaries"]; !ok || got != "the urgent threads" {
		t.Errorf("writes[summaries] = %v (present=%v), want the summary keyed by its channel", got, ok)
	}
	if _, ok := writes["summary"]; ok {
		t.Error("writes is keyed by the property name, which is the channel the graph does not declare")
	}
}

// outputs is the only source of writes, so a property it does not name is
// not written even though the schema declares it and the model answered
// with it.
func TestBuildWritesSkipsAnUnmappedProperty(t *testing.T) {
	writes := buildWrites(
		map[string]string{"risk_level": "risk_level"},
		map[string]any{"risk_level": "high", "risks": []any{"auto-renews"}},
	)
	if _, ok := writes["risks"]; ok {
		t.Error("writes includes risks, which outputs does not map")
	}
	if writes["risk_level"] != "high" {
		t.Errorf("writes[risk_level] = %v, want high", writes["risk_level"])
	}
}

// An optional property the model omitted is the model declining to answer,
// not a failure. No write is produced, so a replace channel keeps whatever
// it held before. checkRequired is what catches a required one.
func TestBuildWritesOmitsMappedPropertiesTheResponseLeftOut(t *testing.T) {
	writes := buildWrites(contractReviewOutputs(), map[string]any{"risk_level": "low"})
	if _, ok := writes["risks"]; ok {
		t.Error("writes should not invent a value for a field the response did not set")
	}
}

func TestBuildWritesIsNilWithNoOutputs(t *testing.T) {
	if writes := buildWrites(nil, map[string]any{"anything": "x"}); writes != nil {
		t.Errorf("writes = %v, want nil with nothing mapped to a channel", writes)
	}
}

// This is agentworker-anw. checkRequired tested presence alone, so a
// required property the model set to null passed it, buildWrites carried
// the nil into a typed channel, and the run failed at the next reader
// with that reader's name on the error and this node already reported as
// having succeeded.
func TestCheckRequiredRejectsAnExplicitNull(t *testing.T) {
	schema := map[string]any{
		"type":       "object",
		"properties": map[string]any{"summary": map[string]any{"type": "string"}},
		"required":   []any{"summary"},
	}

	err := checkRequired(schema, map[string]any{"summary": nil})
	if err == nil {
		t.Fatal("want an error for a required field set to null")
	}
	if !strings.Contains(err.Error(), "summary") || !strings.Contains(err.Error(), "null") {
		t.Errorf("err = %v, want it to name the field and say it was null", err)
	}
}

// An explicit null on an optional property is the model declining with
// the key named, which is how a constrained decoder tends to spell a
// field it has nothing for. No channel type has a null to hold, so like
// an omission it produces no write.
func TestBuildWritesSkipsAnExplicitNullOnAnOptionalProperty(t *testing.T) {
	writes := buildWrites(map[string]string{"summary": "digest"}, map[string]any{"summary": nil})
	if v, ok := writes["digest"]; ok {
		t.Errorf("writes[digest] = %v (present), want no write: a nil in a string channel fails at the next reader, under that reader's name", v)
	}
}
