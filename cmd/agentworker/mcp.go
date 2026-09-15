package main

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"path/filepath"

	"github.com/ishanphadke/agentworker/internal/mcp"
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
	return mcp.Mount(ctx, cfg, stderr)
}
