package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// modelSink is a stand-in model server that records the model name each
// chat completion asked for, which is the whole of what the alias tests
// need to see: the graph says an alias, and the wire should say what the
// machine's table maps it to.
type modelSink struct {
	mu     sync.Mutex
	models []string
}

func newModelSink(t *testing.T) (*httptest.Server, *modelSink) {
	t.Helper()
	sink := &modelSink{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model string `json:"model"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decoding the model request: %v", err)
		}
		sink.mu.Lock()
		sink.models = append(sink.models, req.Model)
		sink.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"choices":[{"message":{"content":"{\"summary\":\"shipped\"}"}}]}`))
	}))
	t.Cleanup(srv.Close)
	return srv, sink
}

func (s *modelSink) seen() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.models...)
}

// writeModels puts a models.yaml in home, the file a configured machine
// has, and returns its path.
func writeModels(t *testing.T, home, body string) string {
	t.Helper()
	path := filepath.Join(home, modelsName)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("writing models.yaml: %v", err)
	}
	return path
}

// The definition says model: fast, the machine's table says what fast is
// here, and the server sees the table's answer. Before this the runner
// sent "fast" literally, which is every shipped sample failing at its
// first model node.
func TestAgentRunResolvesAliasesFromTheHomeDirectory(t *testing.T) {
	srv, sink := newModelSink(t)
	home := t.TempDir()
	writeModels(t, home, "aliases:\n  fast: llama3.2:3b\n  smart: gemma3:12b\n")
	path := write(t, "summarize.yaml", modelDef)

	code, stdout, stderr := runCLI(t, home, "--model-url", srv.URL, path)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if got := sink.seen(); len(got) != 1 || got[0] != "llama3.2:3b" {
		t.Errorf("server saw models %v, want [llama3.2:3b]: the alias should resolve before the wire", got)
	}
}

// --models names the file the way --permissions names the rules file, and
// a path the user named has to exist: they asked for it, and running
// with no table would be the one mistake worth catching.
func TestAgentRunReadsModelsFromTheFlag(t *testing.T) {
	srv, sink := newModelSink(t)
	home := t.TempDir()
	elsewhere := writeFile(t, t.TempDir(), "ci-models.yaml", "aliases:\n  fast: qwen2.5:1.5b\n")
	path := write(t, "summarize.yaml", modelDef)

	code, _, stderr := runCLI(t, home, "--model-url", srv.URL, "--models", elsewhere, path)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if got := sink.seen(); len(got) != 1 || got[0] != "qwen2.5:1.5b" {
		t.Errorf("server saw models %v, want [qwen2.5:1.5b] from the named file", got)
	}

	code, _, stderr = runCLI(t, home, "--model-url", srv.URL, "--models", filepath.Join(home, "missing.yaml"), path)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1 for a named file that does not exist\nstderr:\n%s", code, stderr)
	}
	if !strings.Contains(stderr, "missing.yaml") {
		t.Errorf("stderr does not name the missing file:\n%s", stderr)
	}
}

// A table that cannot be resolved through is refused before the run
// starts, not discovered at the first model node. Nothing reaches the
// server, no thread is created, and the message names the file and the
// alias.
func TestAgentRunRefusesABadModelsFileBeforeAnyModelCall(t *testing.T) {
	tests := []struct {
		name string
		body string
		want []string
	}{
		{
			name: "alias naming no model",
			body: "aliases:\n  fast: \"\"\n",
			want: []string{"models.yaml", `"fast"`, "names no model"},
		},
		{
			name: "alias naming an alias",
			body: "aliases:\n  fast: smart\n  smart: gemma3:12b\n",
			want: []string{`"fast"`, "itself an alias"},
		},
		{
			name: "unknown section",
			body: "alias:\n  fast: llama3.2:3b\n",
			want: []string{"models.yaml"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv, sink := newModelSink(t)
			home := t.TempDir()
			writeModels(t, home, tt.body)
			path := write(t, "summarize.yaml", modelDef)

			code, stdout, stderr := runCLI(t, home, "--model-url", srv.URL, path)
			if code != 1 {
				t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
			}
			for _, want := range tt.want {
				if !strings.Contains(stderr, want) {
					t.Errorf("stderr does not mention %s:\n%s", want, stderr)
				}
			}
			if got := sink.seen(); len(got) != 0 {
				t.Errorf("server saw %v, want no call at all: the table is refused before the run starts", got)
			}
			if strings.Contains(stdout, "running") {
				t.Errorf("stdout says the run started:\n%s", stdout)
			}
		})
	}
}

// A shipped sample, two model nodes saying smart, against a machine with
// and without a table. With one that maps smart, validate has nothing to
// say about the names. Without, it says what the server will receive,
// where an alias would go, and still calls the file valid: the layer
// cannot know that smart was not a model named on purpose.
func TestValidateReportsModelNamesTheTableDoesNotMap(t *testing.T) {
	sample, err := filepath.Abs("../../internal/engine/testdata/workflows/valid/contract-review.yaml")
	if err != nil {
		t.Fatalf("resolving the sample: %v", err)
	}

	t.Run("unmapped", func(t *testing.T) {
		home := t.TempDir()
		var stdout, stderr bytes.Buffer
		code := run([]string{"agent", "validate", "--home", home, sample}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0: an unmapped name is a warning, not an error\nstderr:\n%s", code, stderr.String())
		}
		if !strings.Contains(stdout.String(), "is valid") {
			t.Errorf("stdout = %q, want the file still reported valid", stdout.String())
		}
		got := stderr.String()
		for _, want := range []string{"warning", `"assess"`, `"draft_redlines"`, `"smart"`, filepath.Join(home, modelsName), "as written"} {
			if !strings.Contains(got, want) {
				t.Errorf("stderr does not mention %s:\n%s", want, got)
			}
		}
	})

	t.Run("mapped", func(t *testing.T) {
		home := t.TempDir()
		writeModels(t, home, "aliases:\n  smart: gemma3:12b\n")
		var stdout, stderr bytes.Buffer
		code := run([]string{"agent", "validate", "--home", home, sample}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0\nstderr:\n%s", code, stderr.String())
		}
		if strings.Contains(stderr.String(), `"smart"`) {
			t.Errorf("stderr still reports smart, which the table maps:\n%s", stderr.String())
		}
	})

	t.Run("bad table", func(t *testing.T) {
		home := t.TempDir()
		writeModels(t, home, "aliases:\n  smart: \"\"\n")
		var stdout, stderr bytes.Buffer
		code := run([]string{"agent", "validate", "--home", home, sample}, &stdout, &stderr)
		if code != 1 {
			t.Fatalf("exit code = %d, want 1: a table that cannot be resolved through fails validate the way it fails run\nstderr:\n%s", code, stderr.String())
		}
		if !strings.Contains(stderr.String(), "names no model") {
			t.Errorf("stderr does not say what is wrong with the table:\n%s", stderr.String())
		}
	})
}

// validate reads the machine's configuration and must not create it: a
// --home that does not exist stays that way.
func TestValidateDoesNotCreateTheHomeDirectory(t *testing.T) {
	home := filepath.Join(t.TempDir(), "never-made")
	path := writeFile(t, t.TempDir(), "mini.yaml", minimalValidGraph)

	var stdout, stderr bytes.Buffer
	if code := run([]string{"agent", "validate", "--home", home, path}, &stdout, &stderr); code != 0 {
		t.Fatalf("exit code = %d, want 0\nstderr:\n%s", code, stderr.String())
	}
	if _, err := os.Stat(home); !os.IsNotExist(err) {
		t.Errorf("validate created %s (stat err = %v), want it left alone", home, err)
	}
}
