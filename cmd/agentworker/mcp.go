package main

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"path/filepath"

	"github.com/ishanphadke/agentworker/internal/mcp"
	"github.com/ishanphadke/agentworker/internal/memory"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// mcpName is the MCP server configuration read out of the home directory,
// beside models.yaml, because which servers a machine runs is deployment
// rather than workflow: the same split that keeps permissions.yaml and the
// memory flags out of the portable agent YAML.
const mcpName = "mcp.yaml"

// readMCP loads the machine's MCP configuration. The file not existing is
// the ordinary state of a machine that mounts no servers, and reads as no
// servers rather than as an error, the way a missing permissions.yaml
// reads as no rules. A file that is there has to parse: a server quietly
// left unmounted over a typo would fail the run later, as a tool nobody
// registered, with nothing pointing back at the file.
func readMCP(home string) (mcp.Config, error) {
	cfg, err := mcp.ReadConfig(filepath.Join(home, mcpName))
	if errors.Is(err, fs.ErrNotExist) {
		return mcp.Config{}, nil
	}
	return cfg, err
}

// mountMCP starts the servers the machine's mcp.yaml names and returns
// their tools for registryOver, so a graph can name a tool the binary
// does not compile in (agentworker-pm1). The caller closes the Mounts when
// its run is over, which ends the server processes. Their stderr goes to
// stderr, since that is where a server that fails to start says why.
func mountMCP(ctx context.Context, home string, stderr io.Writer) (*mcp.Mounts, error) {
	cfg, err := readMCP(home)
	if err != nil {
		return nil, err
	}
	return mcp.Mount(ctx, cfg, reservedToolNames(), stderr)
}

// reservedToolNames is every name a mounted tool may not take, each with
// what this build keeps it for, checked against every server's list at
// mount. It is the whole set regardless of what this run registers: the
// memory tools are in it for a run with no --memory-dir, and finish,
// which nothing registers at all, is in it too. A graph naming one of
// these has to reach the same implementation on every invocation, and a
// call named finish has exactly one meaning wherever it appears
// (internal/agents/finish.go), so the collision is refused at the
// machine's configuration rather than resolved by whichever run happens
// to register what. dispatchTable's own check on registration stays as
// the last line, over the table a run actually built.
func reservedToolNames() map[string]string {
	reserved := map[string]string{}
	for _, t := range []tools.Tool{tools.Uppercase, tools.Add, tools.DocumentExtractTool("")} {
		reserved[t.Name] = "a builtin tool"
	}
	for _, t := range []tools.Tool{memory.LoadMemoryTool(nil), memory.ReadMemoryTool(nil), memory.UpdateMemoryTool(nil, nil)} {
		reserved[t.Name] = "a memory tool, whether or not this run configures memory"
	}
	reserved["finish"] = "the call the agent loop ends a node with"
	return reserved
}
