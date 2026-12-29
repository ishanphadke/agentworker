package mcp

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/mcp/mcptest"
)

// environmentSeenBy mounts srv, a command line that ends in the fake
// server, and returns the environment the server's process reports.
func environmentSeenBy(t *testing.T, srv Server) map[string]string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "environment.json")
	srv.Args = append(slices.Clone(srv.Args), mcptest.EnvFile, path)
	stderr := &syncBuffer{}
	m, err := Mount(context.Background(), Config{Servers: map[string]Server{"fake": srv}}, nil, stderr)
	if err != nil {
		t.Fatalf("Mount: %v\nstderr:\n%s", err, stderr)
	}
	t.Cleanup(func() { m.Close() })

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var vars []string
	if err := json.Unmarshal(data, &vars); err != nil {
		t.Fatal(err)
	}
	seen := map[string]string{}
	for _, v := range vars {
		name, value, _ := strings.Cut(v, "=")
		seen[name] = value
	}
	return seen
}

// A server is somebody else's program, and this process's environment
// holds the model API key. The server gets the basics and nothing else,
// whether or not the name looks like a secret's.
func TestMountedServerDoesNotInheritTheEnvironment(t *testing.T) {
	t.Setenv("AGENTWORKER_MODEL_API_KEY", "test-key")
	t.Setenv("AN_ORDINARY_VARIABLE", "ordinary")
	home := t.TempDir()
	t.Setenv("HOME", home)

	seen := environmentSeenBy(t, fakeServer())
	for _, name := range []string{"AGENTWORKER_MODEL_API_KEY", "AN_ORDINARY_VARIABLE"} {
		if _, ok := seen[name]; ok {
			t.Errorf("the server was given %s", name)
		}
	}
	if got, want := seen["PATH"], os.Getenv("PATH"); got != want || want == "" {
		t.Errorf("PATH = %q, want this process's %q", got, want)
	}
	if got := seen["HOME"]; got != home {
		t.Errorf("HOME = %q, want this process's %q", got, home)
	}
}

// The way to give a server a variable, as cmd/agentworker/README.md
// describes it. env is named without its directory, so this also shows a
// bare command is still looked up on PATH.
func TestAServerIsGivenAVariableThroughEnv(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no env command")
	}
	t.Setenv("AGENTWORKER_MODEL_API_KEY", "test-key")

	seen := environmentSeenBy(t, Server{
		Command: "env",
		Args:    []string{"GIVEN_TO_THE_SERVER=yes", os.Args[0], mcptest.Arg},
	})
	if got := seen["GIVEN_TO_THE_SERVER"]; got != "yes" {
		t.Errorf("GIVEN_TO_THE_SERVER = %q, want the value env was told to set", got)
	}
	if _, ok := seen["AGENTWORKER_MODEL_API_KEY"]; ok {
		t.Error("the server was given AGENTWORKER_MODEL_API_KEY")
	}
}

// exec reads a nil Env as "inherit everything", so a list that matches
// nothing has to come back empty and not nil.
func TestAnEnvironmentThatMatchesNothingIsNotInheritance(t *testing.T) {
	t.Setenv("AN_ORDINARY_VARIABLE", "ordinary")
	for _, names := range [][]string{nil, {"NO_SUCH_VARIABLE_IS_SET"}} {
		cmd := exec.Command(os.Args[0])
		cmd.Env = environment(names)
		if cmd.Env == nil {
			t.Errorf("environment(%q) is nil, which exec reads as inherit everything", names)
		}
		if slices.Contains(cmd.Environ(), "AN_ORDINARY_VARIABLE=ordinary") {
			t.Errorf("a command given environment(%q) inherits this process's variables", names)
		}
	}
}
