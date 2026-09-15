package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// transcriptRoles reads the roles off one thread's transcript under home,
// one JSON message per line, which is the whole of what this level needs
// to know: the file is where the CLI said it would be, and it grows across
// the run and the resume.
func transcriptRoles(t *testing.T, home, thread string) []string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(home, transcriptsDir, thread+".jsonl"))
	if err != nil {
		t.Fatalf("reading the transcript: %v", err)
	}
	if !bytes.HasSuffix(raw, []byte("\n")) {
		t.Fatalf("the transcript does not end at a line boundary:\n%s", raw)
	}
	var roles []string
	for _, line := range bytes.Split(bytes.TrimSuffix(raw, []byte("\n")), []byte("\n")) {
		var m struct {
			Role string `json:"role"`
		}
		if err := json.Unmarshal(line, &m); err != nil {
			t.Fatalf("a transcript line is not one JSON message: %v\n%s", err, line)
		}
		roles = append(roles, m.Role)
	}
	return roles
}

// The agent loop's transcript lands under the home directory, current to
// the park after "agent run" and continued by "agent resume", which is
// the proof that both commands hand the loop the same directory.
func TestAgentRunAndResumeWriteTheTranscriptUnderHome(t *testing.T) {
	home := t.TempDir()
	path := write(t, "agent.yaml", agentWiringGraph)

	model := &scriptedModel{replies: []string{
		toolCallReply("call_1", "uppercase", `{"text":"hello"}`, 40, 10),
		textReply("Done: HELLO.", 60, 8),
	}}
	url := model.start(t)

	// No rules, so the loop's one call is an ask and the run parks with
	// the prompt and the turn that asked on disk.
	code, stdout, stderr := runCLI(t, home, "--model-url", url, "--thread", "tx-1", path)
	if code != exitParked {
		t.Fatalf("run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}
	if got, want := transcriptRoles(t, home, "tx-1"), []string{"user", "assistant"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("transcript at the park = %v, want %v", got, want)
	}

	code, stdout, stderr = resumeCLI(t, home, path, "tx-1", "approve")
	if code != 0 {
		t.Fatalf("resume exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if got, want := transcriptRoles(t, home, "tx-1"), []string{"user", "assistant", "tool", "assistant"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("transcript after the resume = %v, want %v", got, want)
	}
}
