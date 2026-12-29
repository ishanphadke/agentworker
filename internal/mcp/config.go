package mcp

import (
	"fmt"
	"os"
	"sort"

	"github.com/goccy/go-yaml"
)

// Server is one entry of the mcp: section: the command that starts a
// stdio MCP server, and its arguments. Which servers a machine runs is
// deployment rather than workflow, which is why this lives in a file
// beside models.yaml and never in the portable agent YAML.
type Server struct {
	Command string   `yaml:"command"`
	Args    []string `yaml:"args"`

	// Repeatable names the server's tools that are safe to call twice, for
	// a run the daemon continues after dying during a call (see
	// tools.Tool.Repeatable). It is the operator's to say. A server can
	// describe its own tools as read-only, and the protocol says not to
	// take its word for it.
	Repeatable []string `yaml:"repeatable"`
}

// Config is the machine-local MCP configuration: a map from a name the
// operator chooses, used only to say which server an error is about, to
// the command that starts it.
//
//	mcp:
//	  docs:
//	    command: npx
//	    args: ["-y", "@modelcontextprotocol/server-filesystem", "/srv/docs"]
type Config struct {
	Servers map[string]Server `yaml:"mcp"`
}

// ReadConfig loads the configuration at path. A key the file spells
// wrongly is an error rather than a server that quietly never starts, and
// so is an entry with no command, since there is nothing to run. A file
// that does not exist comes back as the underlying error, wrapped, so a
// caller can decide whether an absent file means no servers or a path the
// user asked for and got wrong.
func ReadConfig(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("mcp configuration %s: %w", path, err)
	}
	var c Config
	if err := yaml.UnmarshalWithOptions(data, &c, yaml.Strict()); err != nil {
		return Config{}, fmt.Errorf("mcp configuration %s: %w", path, err)
	}
	for _, name := range c.names() {
		if c.Servers[name].Command == "" {
			return Config{}, fmt.Errorf("mcp configuration %s: server %q names no command", path, name)
		}
	}
	return c, nil
}

// names returns the configured server names sorted, so every walk over
// the map is in one order and a report reads the same twice.
func (c Config) names() []string {
	out := make([]string, 0, len(c.Servers))
	for name := range c.Servers {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}
