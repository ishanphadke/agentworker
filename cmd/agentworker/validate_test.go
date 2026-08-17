package main

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
)

const minimalValidGraph = `
version: v1
name: mini
entry: step

nodes:
  step:
    kind: function
    fn: noop
`

// twoFlawGraph mirrors internal/engine/testdata/workflows/invalid/route-without-edge.yaml:
// a declared route with no edge, and an edge for a route the node never
// emits. It exists to confirm the CLI passes through every joined
// validation error, not just the first.
const twoFlawGraph = `
version: v1
name: broken
entry: classify

nodes:
  classify:
    kind: function
    fn: noop
    routes: [urgent, routine]
  handle_routine:
    kind: function
    fn: noop

edges:
  classify:
    routine: handle_routine
    urgnet: handle_routine
`

func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	return path
}

func TestValidateFileMissing(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := validateFile(filepath.Join(t.TempDir(), "nope.yaml"), &stdout, &stderr)

	if code != 1 {
		t.Errorf("code = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "no such file") {
		t.Errorf("stderr = %q, want it to mention a missing file", stderr.String())
	}
}

func TestValidateFileNotYAML(t *testing.T) {
	dir := t.TempDir()
	path := writeFile(t, dir, "bad.yaml", "not: [valid: yaml: at all")

	var stdout, stderr bytes.Buffer
	code := validateFile(path, &stdout, &stderr)

	if code != 1 {
		t.Errorf("code = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "not a valid definition") {
		t.Errorf("stderr = %q, want it to say the definition is invalid", stderr.String())
	}
}

func TestValidateFileValid(t *testing.T) {
	dir := t.TempDir()
	path := writeFile(t, dir, "mini.yaml", minimalValidGraph)

	var stdout, stderr bytes.Buffer
	code := validateFile(path, &stdout, &stderr)

	if code != 0 {
		t.Fatalf("code = %d, want 0 (stderr=%q)", code, stderr.String())
	}
	if stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty on success", stderr.String())
	}
	got := stdout.String()
	if !strings.Contains(got, `"mini"`) || !strings.Contains(got, "1 node") {
		t.Errorf("stdout = %q, want it to name the graph and its node count", got)
	}
}

func TestValidateFileFailsValidation(t *testing.T) {
	dir := t.TempDir()
	path := writeFile(t, dir, "broken.yaml", twoFlawGraph)

	var stdout, stderr bytes.Buffer
	code := validateFile(path, &stdout, &stderr)

	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "failed validation") {
		t.Errorf("stderr = %q, want it to say validation failed", stderr.String())
	}
	// Both flaws in twoFlawGraph should surface, each readable on its own
	// line, since Validate joins every problem instead of stopping at one.
	lines := strings.Split(strings.TrimSpace(stderr.String()), "\n")
	var errorLines int
	for _, l := range lines {
		if strings.Contains(l, "route") {
			errorLines++
		}
	}
	if errorLines != 2 {
		t.Errorf("got %d route-related error lines in %q, want 2", errorLines, stderr.String())
	}
}

// TestValidateFileResolvesSubgraph is the case that matters most: it
// proves the resolver parses a subgraph without validating it standalone.
// The child graph below declares an exit route ("done") with no edge for
// it, which is exactly how a chainable subgraph is meant to look before
// its parent wires that route onward. A resolver built on engine.Load
// would reject the child on its own and fail here.
func TestValidateFileResolvesSubgraph(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "sub/child.yaml", `
version: v1
name: child
entry: inner

nodes:
  inner:
    kind: function
    fn: noop
    routes: [done]
`)
	parent := writeFile(t, dir, "parent.yaml", `
version: v1
name: parent
entry: begin

nodes:
  begin:
    kind: function
    fn: noop
    routes: [go]
  wrap:
    kind: subgraph
    source: sub/child.yaml
    routes: [done]
  finish:
    kind: function
    fn: noop

edges:
  begin:
    go: wrap
  wrap:
    done: finish
`)

	var stdout, stderr bytes.Buffer
	code := validateFile(parent, &stdout, &stderr)

	if code != 0 {
		t.Fatalf("code = %d, want 0 (stderr=%q)", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), `"parent"`) {
		t.Errorf("stdout = %q, want it to name the graph", stdout.String())
	}
}

func TestValidateFileSubgraphNotFound(t *testing.T) {
	dir := t.TempDir()
	path := writeFile(t, dir, "parent.yaml", `
version: v1
name: parent
entry: wrap

nodes:
  wrap:
    kind: subgraph
    source: sub/missing.yaml
`)

	var stdout, stderr bytes.Buffer
	code := validateFile(path, &stdout, &stderr)

	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "could not be loaded") {
		t.Errorf("stderr = %q, want it to say the definition could not be loaded", stderr.String())
	}
}

// The point of this command is to agree with what the runtime will do, so
// the thing worth pinning is not any one message but that it accepts
// exactly the definitions engine.Load accepts. It once ran Load's three
// stages itself to tell them apart in its output, which meant a fourth
// stage, or a reordering, would have left it quietly passing definitions
// the executor rejects. It goes through Load now, and this walks the whole
// fixture corpus to keep it that way.
func TestValidateAgreesWithLoadOnEveryFixture(t *testing.T) {
	root, err := filepath.Abs("../../internal/engine/testdata/workflows")
	if err != nil {
		t.Fatalf("resolving the fixture root: %v", err)
	}

	var checked int
	for _, group := range []string{"valid", "invalid"} {
		dir := filepath.Join(root, group)
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("reading %s: %v", dir, err)
		}
		for _, entry := range entries {
			if entry.IsDir() || filepath.Ext(entry.Name()) != ".yaml" {
				continue
			}
			path := filepath.Join(dir, entry.Name())
			t.Run(group+"/"+entry.Name(), func(t *testing.T) {
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatalf("reading the fixture: %v", err)
				}
				_, loadErr := engine.Load(data, fsResolver{root: dir})
				code := validateFile(path, io.Discard, io.Discard)

				if loadErr == nil && code != 0 {
					t.Errorf("Load accepted this definition but validate exited %d", code)
				}
				if loadErr != nil && code == 0 {
					t.Errorf("Load rejected this definition (%v) but validate reported it valid", loadErr)
				}
			})
			checked++
		}
	}
	if checked == 0 {
		t.Fatal("walked no fixtures, so this proves nothing")
	}
}

// The stage a load failed at is what lets one call to Load still produce
// three distinct messages. Without it the command would be back to running
// the stages itself to find out.
func TestValidateReportsTheStageThatFailed(t *testing.T) {
	dir := t.TempDir()
	cases := []struct {
		name  string
		body  string
		stage engine.LoadStage
		want  string
	}{
		{
			name:  "parse",
			body:  "this is not a definition at all\n",
			stage: engine.StageParse,
			want:  "not a valid definition",
		},
		{
			name: "validate",
			body: `
version: v1
name: broken
entry: nowhere
nodes:
  work: { kind: function, fn: noop }
`,
			stage: engine.StageValidate,
			want:  "failed validation",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(dir, tc.name+".yaml")
			if err := os.WriteFile(path, []byte(tc.body), 0o600); err != nil {
				t.Fatalf("writing the fixture: %v", err)
			}

			_, err := engine.Load([]byte(tc.body), fsResolver{root: dir})
			var le *engine.LoadError
			if !errors.As(err, &le) {
				t.Fatalf("Load returned %v, want a *engine.LoadError", err)
			}
			if le.Stage != tc.stage {
				t.Errorf("stage = %q, want %q", le.Stage, tc.stage)
			}

			var stderr bytes.Buffer
			if code := validateFile(path, io.Discard, &stderr); code != 1 {
				t.Errorf("exit code = %d, want 1", code)
			}
			if !strings.Contains(stderr.String(), tc.want) {
				t.Errorf("stderr = %q, want it to contain %q", stderr.String(), tc.want)
			}
		})
	}
}
