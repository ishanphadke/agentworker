package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ishanphadke/agentworker/internal/memory"
	"github.com/ishanphadke/agentworker/internal/sqlitestore"
)

func TestMemoryServeUsageErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"no subcommand", []string{"memory"}, "missing subcommand, want: serve"},
		{"unknown subcommand", []string{"memory", "bogus"}, `unknown subcommand "bogus"`},
		{"no store", []string{"memory", "serve"}, "--memory-dir names the store to serve"},
		{"stray argument", []string{"memory", "serve", "--memory-dir", "x", "extra"}, "usage: agentworker memory serve"},
		{"unknown flag", []string{"memory", "serve", "--bogus"}, "flag provided but not defined"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, errs bytes.Buffer
			if code := run(tc.args, &out, &errs); code != 2 {
				t.Fatalf("exit code = %d, want 2\nstdout:\n%s\nstderr:\n%s", code, out.String(), errs.String())
			}
			if !strings.Contains(errs.String(), tc.want) {
				t.Errorf("stderr does not say %q:\n%s", tc.want, errs.String())
			}
		})
	}
}

// servedMemory is "memory serve" running over two pipes with an SDK
// client on the other ends: the process boundary without the process.
type servedMemory struct {
	session *sdk.ClientSession
	done    chan int
	stderr  *bytes.Buffer
	cancel  context.CancelFunc
}

func serveMemoryOverPipes(t *testing.T, o memoryServeOptions) *servedMemory {
	t.Helper()
	clientIn, serverOut := io.Pipe()
	serverIn, clientOut := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	stderr := &bytes.Buffer{}
	done := make(chan int, 1)
	go func() { done <- serveMemory(ctx, o, serverIn, serverOut, stderr) }()

	client := sdk.NewClient(&sdk.Implementation{Name: "fake-client", Version: "test"}, nil)
	session, err := client.Connect(ctx, &sdk.IOTransport{Reader: clientIn, Writer: clientOut}, nil)
	if err != nil {
		cancel()
		t.Fatalf("connecting to memory serve: %v (stderr so far:\n%s)", err, stderr.String())
	}
	s := &servedMemory{session: session, done: done, stderr: stderr, cancel: cancel}
	t.Cleanup(func() {
		session.Close()
		cancel()
		serverOut.Close()
	})
	return s
}

// exit waits for serveMemory to return and gives back its exit code.
func (s *servedMemory) exit(t *testing.T) int {
	t.Helper()
	select {
	case code := <-s.done:
		return code
	case <-time.After(15 * time.Second):
		t.Fatal("memory serve did not return")
		return -1
	}
}

func (s *servedMemory) call(t *testing.T, tool string, args map[string]any) *sdk.CallToolResult {
	t.Helper()
	res, err := s.session.CallTool(context.Background(), &sdk.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatalf("calling %s: %v", tool, err)
	}
	return res
}

func textOf(res *sdk.CallToolResult) string {
	var parts []string
	for _, c := range res.Content {
		if tc, ok := c.(*sdk.TextContent); ok {
			parts = append(parts, tc.Text)
		}
	}
	return strings.Join(parts, "\n")
}

// spanSessions reads every span the store holds, in order, as
// session/tool pairs, since a served call belongs to no thread a test
// could name in advance.
func spanSessions(t *testing.T, home string) [][2]string {
	t.Helper()
	db, err := sqlitestore.Open(filepath.Join(home, "spans.db"))
	if err != nil {
		t.Fatalf("opening the span store: %v", err)
	}
	defer db.Close()
	rows, err := db.Query("SELECT session_id, tool FROM tool_spans ORDER BY seq")
	if err != nil {
		t.Fatalf("reading spans: %v", err)
	}
	defer rows.Close()
	var out [][2]string
	for rows.Next() {
		var pair [2]string
		if err := rows.Scan(&pair[0], &pair[1]); err != nil {
			t.Fatalf("scanning a span: %v", err)
		}
		out = append(out, pair)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("reading spans: %v", err)
	}
	return out
}

// "memory serve" end to end: the store the flag names, judged by the
// machine's permissions.yaml as written, spanned into the machine's span
// store under a session per connection, holding the store's lock until
// the client goes, and leaving every write in the group.
func TestMemoryServeServesTheStoreOverStdio(t *testing.T) {
	home := t.TempDir()
	memDir := t.TempDir()
	seedMemory(t, memDir, "notes")
	if err := os.WriteFile(filepath.Join(home, rulesName), []byte("deny:\nask:\nallow:\n  - load_memory(notes)\n  - update_memory(notes/*)\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	s := serveMemoryOverPipes(t, memoryServeOptions{home: home, memoryDir: memDir})

	loaded := s.call(t, "load_memory", map[string]any{"group": "notes"})
	if loaded.IsError {
		t.Fatalf("load_memory: %s", textOf(loaded))
	}
	blocks, _ := loaded.StructuredContent.(map[string]any)[memory.ChannelBlocks].(map[string]any)
	if blocks["persona"] != "knows the release drill" {
		t.Errorf("load_memory blocks = %v, want the seeded persona", blocks)
	}

	written := s.call(t, "update_memory", map[string]any{"group": "notes", "tier": "block", "label": "task", "content": "ship the canary"})
	if written.IsError {
		t.Fatalf("update_memory: %s", textOf(written))
	}

	// The file is applied as written: nothing allows read_memory, and
	// memory.DefaultRules, which would, is not layered in for a client
	// that belongs to no group. The client cannot be asked, so the call
	// is a denial that names the rule to add.
	read := s.call(t, "read_memory", map[string]any{"group": "notes", "query": "canary"})
	if !read.IsError || !strings.Contains(textOf(read), "allow:\n  - \"read_memory(canary)\"") {
		t.Errorf("read_memory with no rule: error %v, %q; want a denial naming the rule to add", read.IsError, textOf(read))
	}

	// The server is the process that holds the store's lock: nothing
	// else on the machine can open the directory while it runs.
	lockCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if other, err := memory.Open(lockCtx, memDir, memory.Options{}); err == nil {
		other.Close()
		t.Fatal("a second handle opened the store while memory serve was running")
	} else if !strings.Contains(err.Error(), "locked") {
		t.Errorf("second open failed with %v, want the lock", err)
	}

	// The client going away ends the server, which frees the lock, and
	// what the client wrote is in the group for the next process.
	s.session.Close()
	if code := s.exit(t); code != 0 {
		t.Fatalf("memory serve exited %d after the client disconnected, want 0\nstderr:\n%s", code, s.stderr.String())
	}
	if !strings.Contains(s.stderr.String(), "serving memory store "+memDir) {
		t.Errorf("stderr does not say what it served:\n%s", s.stderr.String())
	}
	store, err := memory.Open(context.Background(), memDir, memory.Options{})
	if err != nil {
		t.Fatalf("opening the store after memory serve exited: %v", err)
	}
	defer store.Close()
	snapshot, _, err := store.Snapshot(context.Background(), "notes")
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	labels := map[string]string{}
	for _, b := range snapshot {
		labels[b.Label] = b.Content
	}
	if labels["task"] != "ship the canary" {
		t.Errorf("group blocks after the session = %v, want the client's write merged", labels)
	}

	spans := spanSessions(t, home)
	if len(spans) != 3 {
		t.Fatalf("spans = %v, want one per call", spans)
	}
	for i, want := range []string{"load_memory", "update_memory", "read_memory"} {
		if spans[i][1] != want {
			t.Errorf("span %d is %s, want %s", i, spans[i][1], want)
		}
		if !strings.HasPrefix(spans[i][0], "mcp:fake-client:") || spans[i][0] != spans[0][0] {
			t.Errorf("span %d session = %q, want the connection's one mcp:fake-client:<id> session", i, spans[i][0])
		}
	}
}

// An interrupt ends the server with the client still attached, cleanly:
// the store closes and its lock frees rather than dying with the process.
func TestMemoryServeEndsOnInterrupt(t *testing.T) {
	home := t.TempDir()
	memDir := t.TempDir()
	seedMemory(t, memDir, "notes")

	s := serveMemoryOverPipes(t, memoryServeOptions{home: home, memoryDir: memDir})
	s.cancel()
	if code := s.exit(t); code != 0 {
		t.Fatalf("memory serve exited %d on interrupt, want 0\nstderr:\n%s", code, s.stderr.String())
	}
	store, err := memory.Open(context.Background(), memDir, memory.Options{})
	if err != nil {
		t.Fatalf("the store is still locked after memory serve returned: %v", err)
	}
	store.Close()
}

// A permissions file the operator named has to exist: silently serving
// the store under no rules would be the one mistake worth catching.
func TestMemoryServeRefusesAMissingNamedRulesFile(t *testing.T) {
	home := t.TempDir()
	missing := filepath.Join(t.TempDir(), "rules.yaml")
	serverIn, clientOut := io.Pipe()
	defer clientOut.Close()
	var out, errs bytes.Buffer

	code := serveMemory(context.Background(), memoryServeOptions{home: home, memoryDir: t.TempDir(), rules: missing}, serverIn, &out, &errs)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\nstderr:\n%s", code, errs.String())
	}
	if !strings.Contains(errs.String(), missing) {
		t.Errorf("stderr does not name the missing rules file:\n%s", errs.String())
	}
}

// startServeHolder re-execs this binary as a real "memory serve" holding
// memDir's lock, and waits until it has taken the lock. It is a separate
// process on purpose: the fast-fail is for a foreign holder, and an
// in-process open would share this pid and fall to the ordinary backoff.
// Its stdin is kept open so the server does not read EOF and exit, and it
// is killed when the test ends.
func startServeHolder(t *testing.T, memDir string) *exec.Cmd {
	t.Helper()
	home := t.TempDir()
	errPath := filepath.Join(t.TempDir(), "holder.stderr")
	errFile, err := os.Create(errPath)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], cliSubprocessArg, "memory", "serve", "--home", home, "--memory-dir", memDir)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = errFile
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stdin.Close()
		cmd.Process.Kill()
		cmd.Wait()
		errFile.Close()
	})

	deadline := time.Now().Add(20 * time.Second)
	for {
		out, _ := os.ReadFile(errPath)
		if strings.Contains(string(out), "serving memory store "+memDir) {
			return cmd
		}
		if ended := cmd.ProcessState; ended != nil {
			t.Fatalf("the holder exited before it took the lock:\n%s", out)
		}
		if time.Now().After(deadline) {
			t.Fatalf("the holder did not take the lock in time:\n%s", out)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Both directions of 68c's acceptance, each across a real process
// boundary against a live "memory serve" holding the store: an "agent
// run" that finds the store locked, and a second "memory serve" that
// does. Each fails fast, naming the holder by pid and command, rather
// than backing off for the holder's whole lifetime and reporting Dolt's
// generic message, which was 19.8s in one direction and 27.5s in the
// other before the holder file existed.
func TestOpeningAServedStoreFailsFastNamingTheHolder(t *testing.T) {
	memDir := t.TempDir()
	seedMemory(t, memDir, "notes")
	holder := startServeHolder(t, memDir)
	holderPID := fmt.Sprintf("pid %d", holder.Process.Pid)

	t.Run("agent run finds it locked", func(t *testing.T) {
		home := t.TempDir()
		path := write(t, "shout.yaml", shoutDef)
		start := time.Now()
		code, stdout, stderr := runCLI(t, home,
			"--memory-dir", memDir, "--memory-group", "notes",
			"--allow", "uppercase", "--set", `parts=["x"]`, "--thread", "run-vs-serve", path)
		elapsed := time.Since(start)
		if code != 1 {
			t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		if !strings.Contains(stderr, "opening the memory store") || !strings.Contains(stderr, "is held by") || !strings.Contains(stderr, holderPID) {
			t.Errorf("stderr does not name the holder:\n%s", stderr)
		}
		if elapsed > 15*time.Second {
			t.Errorf("agent run took %s to find the store locked, want fast", elapsed)
		}
	})

	t.Run("memory serve finds it locked", func(t *testing.T) {
		home := t.TempDir()
		start := time.Now()
		var out, errs bytes.Buffer
		serverIn, clientOut := io.Pipe()
		defer clientOut.Close()
		code := serveMemory(context.Background(), memoryServeOptions{home: home, memoryDir: memDir}, serverIn, &out, &errs)
		elapsed := time.Since(start)
		if code != 1 {
			t.Fatalf("exit code = %d, want 1\nstderr:\n%s", code, errs.String())
		}
		if !strings.Contains(errs.String(), "opening the memory store") || !strings.Contains(errs.String(), "is held by") || !strings.Contains(errs.String(), holderPID) {
			t.Errorf("stderr does not name the holder:\n%s", errs.String())
		}
		if elapsed > 15*time.Second {
			t.Errorf("memory serve took %s to find the store locked, want fast", elapsed)
		}
	})
}
