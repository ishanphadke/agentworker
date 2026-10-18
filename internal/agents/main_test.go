package agents

import (
	"os"
	"testing"

	"github.com/ishanphadke/agentworker/internal/mcp/mcptest"
)

// TestMain turns this test binary into the fake MCP server when it is
// started with mcptest.Arg, so the loop's tests can mount a real stdio
// server whose tool results carry isError, which is the shape the trial
// in #128 failed on.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == mcptest.Arg {
		mcptest.Main(os.Args[2:])
	}
	os.Exit(m.Run())
}
