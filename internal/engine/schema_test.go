package engine

import (
	"encoding/json"
	"testing"
)

func schemaDoc(t *testing.T) map[string]any {
	t.Helper()
	var doc map[string]any
	if err := json.Unmarshal(Schema(), &doc); err != nil {
		t.Fatalf("embedded schema is not valid JSON: %v", err)
	}
	return doc
}

func TestSchemaIsValidJSON(t *testing.T) {
	doc := schemaDoc(t)
	if doc["$schema"] != "https://json-schema.org/draft/2020-12/schema" {
		t.Errorf("unexpected $schema: %v", doc["$schema"])
	}
	if doc["$id"] == nil {
		t.Error("schema needs an $id so third-party tooling can reference it")
	}
}

// Callers get a copy, so a caller that scribbles on the result cannot
// corrupt the embedded schema for the rest of the process.
func TestSchemaReturnsACopy(t *testing.T) {
	first := Schema()
	if len(first) == 0 {
		t.Fatal("schema is empty")
	}
	first[0] = 'X'

	second := Schema()
	if second[0] == 'X' {
		t.Fatal("Schema returned a slice aliasing the embedded bytes")
	}
}

// The version constant and the schema's own const must agree, or a
// definition the loader accepts would fail external validation.
func TestSchemaVersionMatchesConstant(t *testing.T) {
	doc := schemaDoc(t)
	props, ok := doc["properties"].(map[string]any)
	if !ok {
		t.Fatal("schema has no properties block")
	}
	version, ok := props["version"].(map[string]any)
	if !ok {
		t.Fatal("schema does not describe a version property")
	}
	if version["const"] != SchemaVersion {
		t.Errorf("schema pins version %v, constant is %q", version["const"], SchemaVersion)
	}
}

func TestSchemaRequiresTheLoadBearingFields(t *testing.T) {
	doc := schemaDoc(t)
	required, ok := doc["required"].([]any)
	if !ok {
		t.Fatal("schema declares no required fields")
	}
	got := map[string]bool{}
	for _, r := range required {
		got[r.(string)] = true
	}
	for _, want := range []string{"version", "name", "entry", "nodes"} {
		if !got[want] {
			t.Errorf("%q should be required", want)
		}
	}
}

// Every kind in the Go enum needs a place in the format, including
// subgraph, which is valid input even though the executor never sees it.
func TestSchemaCoversEveryNodeKind(t *testing.T) {
	doc := schemaDoc(t)
	defs := doc["$defs"].(map[string]any)
	node := defs["node"].(map[string]any)
	props := node["properties"].(map[string]any)
	kind := props["kind"].(map[string]any)
	enum, ok := kind["enum"].([]any)
	if !ok {
		t.Fatal("node kind is not an enum")
	}

	inSchema := map[string]bool{}
	for _, k := range enum {
		inSchema[k.(string)] = true
	}

	for _, k := range []NodeKind{KindFunction, KindTool, KindModel, KindAgent, KindHuman, KindSubgraph} {
		if !inSchema[k.String()] {
			t.Errorf("kind %q is in the Go enum but not the schema", k)
		}
	}
	if inSchema[KindInvalid.String()] {
		t.Error("invalid is a Go zero value guard and must not be accepted by the schema")
	}
	if len(enum) != 6 {
		t.Errorf("schema accepts %d kinds, Go defines 6 usable ones", len(enum))
	}
}

// The reducer set is closed in v1, so the schema and the Go enum have to
// list exactly the same three.
func TestSchemaReducerSetMatchesGo(t *testing.T) {
	doc := schemaDoc(t)
	defs := doc["$defs"].(map[string]any)
	channel := defs["channel"].(map[string]any)
	variants := channel["oneOf"].([]any)

	object := variants[1].(map[string]any)
	props := object["properties"].(map[string]any)
	reducer := props["reducer"].(map[string]any)
	enum := reducer["enum"].([]any)

	inSchema := map[string]bool{}
	for _, r := range enum {
		inSchema[r.(string)] = true
	}
	for _, r := range []Reducer{ReducerReplace, ReducerAppend, ReducerAdd} {
		if !inSchema[r.String()] {
			t.Errorf("reducer %q is in the Go enum but not the schema", r)
		}
	}
	if len(enum) != 3 {
		t.Errorf("schema accepts %d reducers, v1 defines 3", len(enum))
	}
	if reducer["default"] != ReducerReplace.String() {
		t.Errorf("schema default reducer is %v, Go zero value is %q", reducer["default"], ReducerReplace)
	}
}

// Agent nodes must carry a budget, since an unbounded loop on a machine
// that also hosts the model is the failure this guards against.
func TestSchemaRequiresAgentBudget(t *testing.T) {
	doc := schemaDoc(t)
	defs := doc["$defs"].(map[string]any)
	agent := defs["agentNode"].(map[string]any)
	then := agent["then"].(map[string]any)

	required := then["required"].([]any)
	got := map[string]bool{}
	for _, r := range required {
		got[r.(string)] = true
	}
	if !got["budget"] {
		t.Error("budget must be required on agent nodes, not optional")
	}

	props := then["properties"].(map[string]any)
	budget := props["budget"].(map[string]any)
	budgetRequired := budget["required"].([]any)
	if len(budgetRequired) != 1 || budgetRequired[0] != "tokens" {
		t.Errorf("budget should require tokens and nothing else, got %v", budgetRequired)
	}
	budgetProps := budget["properties"].(map[string]any)
	if _, hasWallClock := budgetProps["wall_clock"]; hasWallClock {
		t.Error("wall clock was rejected as hardware-dependent and must not be in the schema")
	}
}

// Retention defaults differ by outcome, which is why Go needs a
// DefaultRetention function rather than a zero value.
func TestSchemaRetentionDefaultsDifferByOutcome(t *testing.T) {
	doc := schemaDoc(t)
	defs := doc["$defs"].(map[string]any)
	retention := defs["retention"].(map[string]any)
	props := retention["properties"].(map[string]any)

	onSuccess := props["on_success"].(map[string]any)
	onFailure := props["on_failure"].(map[string]any)

	d := DefaultRetention()
	if onSuccess["default"] != d.OnSuccess.String() {
		t.Errorf("schema success default %v, Go default %q", onSuccess["default"], d.OnSuccess)
	}
	if onFailure["default"] != d.OnFailure.String() {
		t.Errorf("schema failure default %v, Go default %q", onFailure["default"], d.OnFailure)
	}
}

// A route label may name one target or several. Losing the array form
// would make fan-out inexpressible.
func TestSchemaTargetAllowsFanOut(t *testing.T) {
	doc := schemaDoc(t)
	defs := doc["$defs"].(map[string]any)
	target := defs["target"].(map[string]any)
	variants, ok := target["oneOf"].([]any)
	if !ok || len(variants) != 2 {
		t.Fatalf("target should accept a string or an array, got %v", target["oneOf"])
	}
	single := variants[0].(map[string]any)
	many := variants[1].(map[string]any)
	if single["type"] != "string" {
		t.Errorf("first target form should be a string, got %v", single["type"])
	}
	if many["type"] != "array" {
		t.Errorf("second target form should be an array, got %v", many["type"])
	}
}
