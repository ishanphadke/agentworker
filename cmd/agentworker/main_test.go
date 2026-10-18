package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestRunDispatch(t *testing.T) {
	tests := []struct {
		name       string
		args       []string
		wantCode   int
		wantStdout string
		wantStderr string
	}{
		{
			name:       "no args prints usage",
			args:       nil,
			wantCode:   2,
			wantStderr: "usage: agentworker",
		},
		{
			name:       "help prints usage to stdout",
			args:       []string{"help"},
			wantCode:   0,
			wantStdout: "usage: agentworker",
		},
		{
			name:       "unknown command",
			args:       []string{"bogus"},
			wantCode:   2,
			wantStderr: `unknown command "bogus"`,
		},
		{
			name:       "init takes no positional arguments",
			args:       []string{"init", "--home", t.TempDir(), "extra"},
			wantCode:   2,
			wantStderr: "usage: agentworker init",
		},
		{
			name:       "chat takes no positional arguments",
			args:       []string{"chat", "--home", t.TempDir(), "extra"},
			wantCode:   2,
			wantStderr: "usage: agentworker chat",
		},
		{
			name:       "up takes no positional arguments",
			args:       []string{"up", "--home", t.TempDir(), "extra"},
			wantCode:   2,
			wantStderr: "usage: agentworker up",
		},
		{
			name:       "agent with no subcommand",
			args:       []string{"agent"},
			wantCode:   2,
			wantStderr: "agentworker agent: missing subcommand",
		},
		{
			name:       "agent unknown subcommand",
			args:       []string{"agent", "bogus"},
			wantCode:   2,
			wantStderr: `unknown subcommand "bogus"`,
		},
		{
			name:       "agent list with no definition",
			args:       []string{"agent", "list"},
			wantCode:   2,
			wantStderr: "usage: agentworker agent list",
		},
		{
			name:       "agent resume with too few args",
			args:       []string{"agent", "resume", "def.yaml"},
			wantCode:   2,
			wantStderr: "usage: agentworker agent resume",
		},
		{
			name:       "agent resume with too many args",
			args:       []string{"agent", "resume", "def.yaml", "thread", "approve", "extra"},
			wantCode:   2,
			wantStderr: "usage: agentworker agent resume",
		},
		{
			name:       "agent run with no path",
			args:       []string{"agent", "run"},
			wantCode:   2,
			wantStderr: "usage: agentworker agent run",
		},
		{
			name:       "agent validate with no path",
			args:       []string{"agent", "validate"},
			wantCode:   2,
			wantStderr: "usage: agentworker agent validate",
		},
		{
			name:       "agent validate with too many args",
			args:       []string{"agent", "validate", "a.yaml", "b.yaml"},
			wantCode:   2,
			wantStderr: "usage: agentworker agent validate",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := run(tt.args, &stdout, &stderr)

			if code != tt.wantCode {
				t.Errorf("exit code = %d, want %d (stdout=%q stderr=%q)", code, tt.wantCode, stdout.String(), stderr.String())
			}
			if tt.wantStdout != "" && !strings.Contains(stdout.String(), tt.wantStdout) {
				t.Errorf("stdout = %q, want it to contain %q", stdout.String(), tt.wantStdout)
			}
			if tt.wantStderr != "" && !strings.Contains(stderr.String(), tt.wantStderr) {
				t.Errorf("stderr = %q, want it to contain %q", stderr.String(), tt.wantStderr)
			}
		})
	}
}
