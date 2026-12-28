package main

import (
	"strings"
	"testing"
)

// The profile is read where the aliases are and reaches the runner: this
// sink is not an Ollama, so the run goes ahead unchecked, and a server that
// is not there is reported as a machine to set up.
func TestAgentRunReadsTheLocalProfile(t *testing.T) {
	srv, sink := newModelSink(t)
	home := t.TempDir()
	writeModels(t, home, "profile: local\naliases:\n  fast: small\n")
	path := write(t, "summarize.yaml", modelDef)

	srv.Close()
	code, _, stderr := runCLI(t, home, "--model-url", srv.URL, path)
	if code != 1 || !strings.Contains(stderr, "ollama serve") {
		t.Errorf("exit %d, stderr does not say how to start the server:\n%s", code, stderr)
	}
	if got := sink.seen(); len(got) != 0 {
		t.Errorf("the server saw %v", got)
	}
}

func TestAnUnknownProfileIsRefused(t *testing.T) {
	home := t.TempDir()
	writeModels(t, home, "profile: locale\n")
	_, _, err := readModels(home, "")
	if err == nil || !strings.Contains(err.Error(), `"locale"`) {
		t.Errorf("err = %v, want the unknown profile named", err)
	}
}
