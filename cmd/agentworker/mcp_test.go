package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/goccy/go-yaml"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/mcp/mcptest"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// TestMain turns this test binary into the fake MCP server when it is
// started with mcptest.Arg, so a CLI run under test can mount a real
// stdio server named in its home's mcp.yaml.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == mcptest.Arg {
		mcptest.Main(os.Args[2:])
	}
	// A test that needs a real second process running this CLI (a
	// "memory serve" that holds a store's lock while another process
	// tries to open it) re-execs this binary with cliSubprocessArg and
	// the CLI arguments after it, so the child is the CLI proper.
	if len(os.Args) > 1 && os.Args[1] == cliSubprocessArg {
		os.Exit(run(os.Args[2:], os.Stdout, os.Stderr))
	}
	os.Exit(m.Run())
}

// cliSubprocessArg turns this test binary into the CLI when it leads the
// arguments: the rest are run as "agentworker <args>".
const cliSubprocessArg = "cli-subprocess"

// writeFakeMCP puts an mcp.yaml in home naming this test binary as the one
// server, the way an operator names a server on their machine.
func writeFakeMCP(t *testing.T, home string) {
	t.Helper()
	body := fmt.Sprintf("mcp:\n  fake:\n    command: %q\n    args: [%q]\n", os.Args[0], mcptest.Arg)
	if err := os.WriteFile(filepath.Join(home, mcpName), []byte(body), 0o600); err != nil {
		t.Fatalf("writing %s: %v", mcpName, err)
	}
}

// mcpEchoDef calls a tool the binary does not compile in. It runs only
// when the machine mounts a server offering fake_echo, and its state
// declares the channel a mounted tool writes, the one named after it.
const mcpEchoDef = `
version: v1
name: mcpecho
entry: echo

state:
  text:      string
  fake_echo: string

nodes:
  echo:
    kind: tool
    tool: fake_echo
    args:
      text: text
`

// Every rule example in the README's mcp.yaml section is in the form the
// rules file takes and loads through its strict parser, and none is in
// the flow form the section once used, allow: [fetch({"url":...})],
// which goccy refuses over the quotes inside the brackets. The section is
// read from the README beside this package, so an example edited into one
// that does not load fails here rather than in a reader's file.
func TestReadmeMCPRuleExamplesLoad(t *testing.T) {
	data, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatal(err)
	}
	_, section, found := strings.Cut(string(data), "\n## `mcp.yaml`\n")
	if !found {
		t.Fatal("README.md has no mcp.yaml section")
	}
	if i := strings.Index(section, "\n## "); i >= 0 {
		section = section[:i]
	}

	if flow := regexp.MustCompile("`(deny|ask|allow): \\[").FindString(section); flow != "" {
		t.Errorf("the section shows a rule in flow form, which its quotes do not survive: %s", flow)
	}
	rules := 0
	for _, m := range regexp.MustCompile("(?s)```yaml\n(.*?)```").FindAllStringSubmatch(section, -1) {
		block := m[1]
		if strings.HasPrefix(block, "mcp:") {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, mcpName), []byte(block), 0o600); err != nil {
				t.Fatal(err)
			}
			if cfg, err := readMCP(dir); err != nil || len(cfg.Servers) != 1 {
				t.Errorf("the server example does not read as one server: %v, %v\n%s", cfg.Servers, err, block)
			}
			continue
		}
		var f rulesFile
		if err := yaml.UnmarshalWithOptions([]byte(block), &f, yaml.Strict()); err != nil {
			t.Errorf("a rule example does not load as a rules file: %v\n%s", err, block)
			continue
		}
		if _, err := permissions.ParseRuleSet(f.Deny, f.Ask, f.Allow); err != nil {
			t.Errorf("a rule example does not parse: %v\n%s", err, block)
		}
		rules += len(f.Deny) + len(f.Ask) + len(f.Allow)
	}
	if rules == 0 {
		t.Fatal("the section holds no rule example in a yaml block to check")
	}
}

func TestReadMCPTreatsAMissingFileAsNoServers(t *testing.T) {
	cfg, err := readMCP(t.TempDir())
	if err != nil {
		t.Fatalf("readMCP: %v", err)
	}
	if len(cfg.Servers) != 0 {
		t.Errorf("servers = %v, want none", cfg.Servers)
	}
}

func TestReadMCPRefusesAFileThatDoesNotParse(t *testing.T) {
	home := t.TempDir()
	path := filepath.Join(home, mcpName)
	if err := os.WriteFile(path, []byte("mcp:\n  fake:\n    comand: x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := readMCP(home)
	if err == nil || !strings.Contains(err.Error(), path) {
		t.Fatalf("err = %v, want one naming %s", err, path)
	}
}

// A mounted tool joins the run's table under its own name and cannot take
// a builtin's: Register would replace the builtin, and a graph naming it
// would reach a different implementation here than on every other
// machine.
func TestDispatchTableMountsToolsBesideTheBuiltins(t *testing.T) {
	spans, err := observability.OpenSQLiteRecorder(filepath.Join(t.TempDir(), "spans.db"))
	if err != nil {
		t.Fatalf("opening the span store: %v", err)
	}
	t.Cleanup(func() { spans.Close() })
	stub := func(name string) tools.Tool {
		return tools.Tool{
			Name:    name,
			Surface: func(map[string]any) string { return "" },
			Handler: func(context.Context, map[string]any) (engine.Writes, error) { return nil, nil },
		}
	}

	reg, err := registryOver(permissions.RuleSet{}, spans, &models.Runner{}, nil, nil, "", "", []tools.Tool{stub("remote_thing")})
	if err != nil {
		t.Fatalf("registryOver: %v", err)
	}
	n := &engine.Node{ID: "probe", Kind: engine.KindTool, Tool: &engine.ToolNode{Tool: "remote_thing"}}
	if reg.RequiredArgs(n) == nil {
		t.Error("the table does not dispatch the mounted tool")
	}

	_, err = registryOver(permissions.RuleSet{}, spans, &models.Runner{}, nil, nil, "", "", []tools.Tool{stub(tools.Uppercase.Name)})
	if err == nil || !strings.Contains(err.Error(), `"uppercase" is already a builtin`) {
		t.Fatalf("err = %v, want a refusal naming the builtin", err)
	}
}

// A server offering a name this build keeps for itself is refused at
// mount, before the run, whether or not this run registers the tool:
// uppercase is a builtin every run registers, load_memory is registered
// only by a run with --memory-dir and this run has none, and finish is
// the agent loop's own call, registered by nothing. Accepting any of them
// would let the same graph reach the remote tool on one invocation and
// the build's own on another.
func TestAgentRunRefusesAMountedToolNamedLikeABuiltin(t *testing.T) {
	for _, name := range []string{tools.Uppercase.Name, "load_memory", "finish"} {
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			exited := filepath.Join(t.TempDir(), "exited")
			t.Setenv(mcptest.ExitFileEnv, exited)
			body := fmt.Sprintf("mcp:\n  fake:\n    command: %q\n    args: [%q, %q, %q]\n", os.Args[0], mcptest.Arg, mcptest.AlsoOffer, name)
			if err := os.WriteFile(filepath.Join(home, mcpName), []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			path := write(t, "mcpecho.yaml", mcpEchoDef)

			code, stdout, stderr := runCLI(t, home, "--allow", mcptest.Echo, "--set", "text=hi", "--thread", "mcp-"+name, path)
			if code != 1 {
				t.Fatalf("exit code = %d, want 1: the server offering %q was mounted\nstdout:\n%s\nstderr:\n%s", code, name, stdout, stderr)
			}
			for _, want := range []string{`server "fake"`, fmt.Sprintf("%q", name), "reserves"} {
				if !strings.Contains(stderr, want) {
					t.Errorf("stderr does not say %s:\n%s", want, stderr)
				}
			}
			if strings.Contains(stdout, "running") {
				t.Errorf("the run started anyway:\n%s", stdout)
			}
			if _, err := os.Stat(exited); err != nil {
				t.Errorf("the refused server is still running: %v", err)
			}
		})
	}
}

// The reserved set is the build's whole own vocabulary, not what one run
// registered: every builtin, every memory tool, and finish.
func TestReservedToolNamesCoverTheBuildsOwn(t *testing.T) {
	reserved := reservedToolNames()
	for _, name := range []string{"uppercase", "add", "document_extract", "load_memory", "read_memory", "update_memory", "finish"} {
		if _, ok := reserved[name]; !ok {
			t.Errorf("%q is not reserved", name)
		}
	}
}

// The whole path, from the file on the machine to the span in its store:
// "agent run" mounts the server mcp.yaml names, the graph's node reaches
// the tool through the run's own table, and the call is judged and
// spanned like a builtin's. Allowed, it runs and its answer lands on the
// tool's channel; denied, it does not run and the run fails at the node.
func TestAgentRunMountsTheMachinesMCPServers(t *testing.T) {
	home := t.TempDir()
	writeFakeMCP(t, home)
	path := write(t, "mcpecho.yaml", mcpEchoDef)

	code, stdout, stderr := runCLI(t, home,
		"--allow", mcptest.Echo,
		"--set", "text=hi",
		"--thread", "mcp-allowed",
		path)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, `fake_echo = "echo: hi"`) {
		t.Errorf("stdout does not carry the mounted tool's write on its channel:\n%s", stdout)
	}
	if got := spanTools(t, home, "mcp-allowed"); len(got) != 1 || got[0] != mcptest.Echo {
		t.Errorf("spans for the allowed run = %v, want [%s]", got, mcptest.Echo)
	}

	code, stdout, stderr = runCLI(t, home,
		"--deny", mcptest.Echo,
		"--set", "text=hi",
		"--thread", "mcp-denied",
		path)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1: the denied call ran\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "denied") {
		t.Errorf("stderr does not say the call was denied:\n%s", stderr)
	}
	if got := spanTools(t, home, "mcp-denied"); len(got) != 1 || got[0] != mcptest.Echo {
		t.Errorf("spans for the denied run = %v, want [%s]: a denied call is traced too", got, mcptest.Echo)
	}
}

// No rule for the mounted tool is the engine's default ask, and the park
// shows the person the JSON surface the rules were matched against. The
// resumed half of the run mounts the same servers, or the approved call
// would have no tool to finish through.
func TestAgentResumeMountsTheMachinesMCPServers(t *testing.T) {
	home := t.TempDir()
	writeFakeMCP(t, home)
	path := write(t, "mcpecho.yaml", mcpEchoDef)

	code, stdout, stderr := runCLI(t, home, "--set", "text=hi", "--thread", "mcp-asked", path)
	if code != exitParked {
		t.Fatalf("exit code = %d, want %d\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}
	if !strings.Contains(stdout, `surface    {"text":"hi"}`) {
		t.Errorf("the park does not show the call's JSON surface:\n%s", stdout)
	}

	code, stdout, stderr = resumeCLI(t, home, path, "mcp-asked", "approve")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, `fake_echo = "echo: hi"`) {
		t.Errorf("the resumed run does not carry the approved call's write:\n%s", stdout)
	}
}

// The rule --grant writes is built from the surface with the pattern
// grammar's metacharacters escaped, so a value holding a star is granted
// as that value: the rule matches the surface it was granted for and not
// the same call with another value in the star's place.
func TestAgentResumeGrantEscapesTheSurface(t *testing.T) {
	home := t.TempDir()
	writeFakeMCP(t, home)
	path := write(t, "mcpecho.yaml", mcpEchoDef)

	code, stdout, stderr := runCLI(t, home, "--set", "text=star*here", "--thread", "mcp-star", path)
	if code != exitParked {
		t.Fatalf("exit code = %d, want %d\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}
	code, stdout, stderr = resumeCLI(t, home, "--grant", path, "mcp-star", "approve")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if want := `granted fake_echo({"text":"star\*here"}) on thread mcp-star`; !strings.Contains(stdout, want) {
		t.Errorf("stdout does not print the escaped grant %s:\n%s", want, stdout)
	}
	grants, err := readGrants(home, "mcp-star")
	if err != nil || len(grants) != 1 {
		t.Fatalf("grants = %v, %v; want the one rule", grants, err)
	}
	rule, err := permissions.ParseRule(grants[0])
	if err != nil {
		t.Fatalf("the written grant %q does not parse: %v", grants[0], err)
	}
	if !permissions.Match(rule.Pattern, `{"text":"star*here"}`) {
		t.Errorf("grant %s does not match the surface it was granted for", grants[0])
	}
	if permissions.Match(rule.Pattern, `{"text":"starXhere"}`) {
		t.Errorf("grant %s matches another value: the star was written as a wildcard", grants[0])
	}
}

// The first gate against a tool no rule can name, at the CLI: a server
// offering fs/read is refused before the run's first node, naming the
// server, the tool and the slash, and is closed. Nothing parks, so no
// grant is ever asked for on a name the grants file could not load.
func TestAgentRunRefusesAMountedToolNoRuleCanName(t *testing.T) {
	home := t.TempDir()
	exited := filepath.Join(t.TempDir(), "exited")
	t.Setenv(mcptest.ExitFileEnv, exited)
	body := fmt.Sprintf("mcp:\n  fake:\n    command: %q\n    args: [%q, %q, %q]\n", os.Args[0], mcptest.Arg, mcptest.AlsoOffer, "fs/read")
	if err := os.WriteFile(filepath.Join(home, mcpName), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	path := write(t, "mcpecho.yaml", mcpEchoDef)

	code, stdout, stderr := runCLI(t, home, "--set", "text=hi", "--thread", "mcp-unnameable", path)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1: the server offering fs/read was mounted\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	for _, want := range []string{`server "fake"`, `"fs/read"`, `'/'`} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr does not say %s:\n%s", want, stderr)
		}
	}
	if strings.Contains(stdout, "running") {
		t.Errorf("the run started anyway:\n%s", stdout)
	}
	if _, err := os.Stat(exited); err != nil {
		t.Errorf("the refused server is still running: %v", err)
	}
}

// The second gate, behind the first: appendGrant parses the rule it is
// about to write and refuses one the grants file could not load back,
// so no path, now or later, can corrupt the file. The attack it closes
// was "agent resume --grant" writing fs/read({"text":"hello"}) for a
// thread parked on that tool, after which every resume failed loading
// the grants with "invalid character '/' in tool name" and the thread
// could not be re-run. Here the thread parks on a tool the mount accepts,
// its grants file is attacked directly with the rule the old code wrote,
// and the refusal has to leave the file as it was and the thread
// resumable, grant and all.
func TestAppendGrantRefusesARuleTheGrantsFileCouldNotLoad(t *testing.T) {
	home := t.TempDir()
	writeFakeMCP(t, home)
	path := write(t, "mcpecho.yaml", mcpEchoDef)

	code, stdout, stderr := runCLI(t, home, "--set", "text=hi", "--thread", "mcp-attacked", path)
	if code != exitParked {
		t.Fatalf("exit code = %d, want %d\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}

	const attack = `fs/read({"text":"hello"})`
	if err := appendGrant(home, "mcp-attacked", attack); err == nil {
		t.Errorf("appendGrant wrote %s, a rule the grants file cannot load", attack)
	} else if !strings.Contains(err.Error(), attack) || !strings.Contains(err.Error(), `'/'`) {
		t.Errorf("appendGrant refused with %v, want it to name the rule and the character", err)
	}
	if _, err := os.Stat(grantPath(home, "mcp-attacked")); err == nil {
		t.Errorf("a grants file exists after the refusal: %s", grantPath(home, "mcp-attacked"))
	}

	code, stdout, stderr = resumeCLI(t, home, "--grant", path, "mcp-attacked", "approve")
	if code != 0 {
		t.Fatalf("resume after the refused grant exited %d, want 0: the thread is bricked\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, `fake_echo = "echo: hi"`) {
		t.Errorf("the resumed run does not carry the approved call's write:\n%s", stdout)
	}
	grants, err := readGrants(home, "mcp-attacked")
	if err != nil || len(grants) != 1 || grants[0] != `fake_echo({"text":"hi"})` {
		t.Errorf("grants = %v, %v; want exactly the one the resume granted", grants, err)
	}
}

// The contract pass a run makes covers a mounted tool: its required
// parameters are the server's own, so a node missing one is refused
// before anything runs rather than failing at the server.
func TestAgentRunRefusesAGraphMiscallingAMountedTool(t *testing.T) {
	home := t.TempDir()
	writeFakeMCP(t, home)
	path := write(t, "miscalled.yaml", `
version: v1
name: miscalled
entry: echo

state:
  fake_echo: string

nodes:
  echo:
    kind: tool
    tool: fake_echo
`)

	code, stdout, stderr := runCLI(t, home, "--allow", mcptest.Echo, "--thread", "mcp-miscalled", path)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, `does not map arg "text"`) {
		t.Errorf("stderr does not name the missing argument:\n%s", stderr)
	}
	if got := spanTools(t, home, "mcp-miscalled"); len(got) != 0 {
		t.Errorf("spans = %v, want none: nothing was dispatched", got)
	}
}

// A server the file names and the machine cannot start refuses the run
// before its first node, naming the server, rather than leaving a tool
// nobody registered for the graph to die on.
func TestAgentRunRefusesToStartWhenAnMCPServerCannotStart(t *testing.T) {
	home := t.TempDir()
	body := fmt.Sprintf("mcp:\n  broken:\n    command: %q\n", filepath.Join(t.TempDir(), "no-such-server"))
	if err := os.WriteFile(filepath.Join(home, mcpName), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	path := write(t, "shout.yaml", shoutDef)

	code, stdout, stderr := runCLI(t, home, "--allow", "uppercase", "--set", `parts=["x"]`, "--thread", "mcp-broken", path)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, `starting server "broken"`) {
		t.Errorf("stderr does not name the server that could not start:\n%s", stderr)
	}
	if strings.Contains(stdout, "running") {
		t.Errorf("the run started anyway:\n%s", stdout)
	}
}
