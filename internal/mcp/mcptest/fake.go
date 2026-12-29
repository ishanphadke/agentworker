// Package mcptest is the fake MCP server the tests mount: a real stdio
// server, built on the SDK, with a handful of tools whose behaviour is
// known in advance. A test binary becomes it by calling Main from its
// TestMain when its first argument is Arg, and a test then names its own
// binary (os.Args[0]) as the server's command.
//
// It is a non-test package because two test binaries need it, the
// internal/mcp tests and cmd/agentworker's, and Go test files cannot be
// imported. Nothing outside a test should run it.
package mcptest

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Arg is the first argument that turns a test binary into the fake
// server.
const Arg = "fake-mcp-server"

// ExitFile is the argument that, followed by a path, makes the fake write
// "exited" there just before it exits. A test that has to prove a server
// process ended, and has no handle on the process because the client owns
// it, reads the file. It is an argument rather than an environment
// variable because a mounted server does not inherit the test's variables.
const ExitFile = "--exit-file"

// EnvFile is the argument that, followed by a path, makes the fake write
// its whole environment there before it serves, as a JSON array of
// NAME=value strings. Once a mount has returned, the file is complete.
const EnvFile = "--env-file"

// The tools the fake offers. Each name carries the fake_ prefix so none
// can collide with a builtin in cmd/agentworker's registry.
const (
	// Echo takes "text" and answers "echo: <text>" as text content.
	Echo = "fake_echo"

	// Add takes integers "a" and "b" and answers {"sum": a+b} as
	// structured content, with the same JSON as text beside it.
	Add = "fake_add"

	// Fail answers a result with isError set and "text" as its message.
	Fail = "fake_fail"

	// Sleep waits "ms" milliseconds before answering "woke", or until
	// the request is cancelled, which it announces on stderr as
	// "fake-mcp-server: cancelled fake_sleep": the witness that a
	// notifications/cancelled reached the server and was acted on.
	Sleep = "fake_sleep"

	// Image answers one image content block, which the client refuses to
	// carry.
	Image = "fake_image"
)

// AlsoOffer is the argument that, followed by a name, makes the fake
// offer one more tool by that name, behaving as Echo does. It is how a
// test mounts a server that offers a name the build reserves, since the
// fake's own names all carry the fake_ prefix. It may be given more than
// once: fake-mcp-server --also-offer load_memory --also-offer finish.
const AlsoOffer = "--also-offer"

// Main serves the fake over the process's stdin and stdout until the
// client closes the connection, then exits. Every call is announced on
// stderr as "fake-mcp-server: call <tool>", which is how a test that
// captured the server's stderr proves whether a call reached it. args
// are the process's arguments after Arg: AlsoOffer, ExitFile and EnvFile,
// each followed by its value.
func Main(args []string) {
	echo := func(args map[string]any) *mcp.CallToolResult {
		return text(fmt.Sprintf("echo: %v", args["text"]))
	}
	tools := []struct {
		name   string
		schema map[string]any
		handle func(args map[string]any) *mcp.CallToolResult
	}{
		{Echo, schema("text"), echo},
		{Add, schema("a", "b"), func(args map[string]any) *mcp.CallToolResult {
			a, _ := args["a"].(float64)
			b, _ := args["b"].(float64)
			sum := map[string]any{"sum": a + b}
			encoded, _ := json.Marshal(sum)
			res := text(string(encoded))
			res.StructuredContent = sum
			return res
		}},
		{Fail, schema("text"), func(args map[string]any) *mcp.CallToolResult {
			res := text(fmt.Sprint(args["text"]))
			res.IsError = true
			return res
		}},
		{Sleep, schema("ms"), nil},
		{Image, schema(), func(map[string]any) *mcp.CallToolResult {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.ImageContent{Data: []byte{0}, MIMEType: "image/png"}}}
		}},
	}
	var exitFile string
	for ; len(args) > 0; args = args[2:] {
		if len(args) < 2 {
			fmt.Fprintf(os.Stderr, "fake-mcp-server: argument %q has no value\n", args[0])
			os.Exit(2)
		}
		switch value := args[1]; args[0] {
		case AlsoOffer:
			tools = append(tools, struct {
				name   string
				schema map[string]any
				handle func(args map[string]any) *mcp.CallToolResult
			}{value, schema("text"), echo})
		case ExitFile:
			exitFile = value
		case EnvFile:
			encoded, err := json.Marshal(os.Environ())
			if err == nil {
				err = os.WriteFile(value, encoded, 0o600)
			}
			if err != nil {
				fmt.Fprintf(os.Stderr, "fake-mcp-server: %v\n", err)
				os.Exit(2)
			}
		default:
			fmt.Fprintf(os.Stderr, "fake-mcp-server: unknown argument %q\n", args[0])
			os.Exit(2)
		}
	}

	s := mcp.NewServer(&mcp.Implementation{Name: "fake-mcp-server", Version: "test"}, nil)
	for _, t := range tools {
		t := t
		s.AddTool(&mcp.Tool{Name: t.name, Description: "fake " + strings.TrimPrefix(t.name, "fake_"), InputSchema: t.schema},
			func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				fmt.Fprintf(os.Stderr, "fake-mcp-server: call %s\n", t.name)
				var args map[string]any
				if raw := req.Params.Arguments; len(raw) > 0 {
					if err := json.Unmarshal(raw, &args); err != nil {
						return nil, err
					}
				}
				if t.name == Sleep {
					ms, _ := args["ms"].(float64)
					select {
					case <-time.After(time.Duration(ms) * time.Millisecond):
						return text("woke"), nil
					case <-ctx.Done():
						fmt.Fprintf(os.Stderr, "fake-mcp-server: cancelled %s\n", t.name)
						return nil, ctx.Err()
					}
				}
				return t.handle(args), nil
			})
	}
	err := s.Run(context.Background(), &mcp.StdioTransport{})
	if exitFile != "" {
		if werr := os.WriteFile(exitFile, []byte("exited\n"), 0o600); werr != nil {
			fmt.Fprintf(os.Stderr, "fake-mcp-server: %v\n", werr)
		}
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "fake-mcp-server: %v\n", err)
		os.Exit(1)
	}
	os.Exit(0)
}

// schema is an object schema with the named string-or-number properties
// all required, which is enough for RequiredArgs to have something to
// read.
func schema(required ...string) map[string]any {
	props := map[string]any{}
	req := make([]any, 0, len(required))
	for _, name := range required {
		props[name] = map[string]any{"type": "string"}
		req = append(req, name)
	}
	if len(required) == 0 {
		return map[string]any{"type": "object", "properties": props}
	}
	return map[string]any{"type": "object", "properties": props, "required": req}
}

func text(s string) *mcp.CallToolResult {
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: s}}}
}
