package memory

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// liveForeignHolder writes a .holder into dir naming a real, live process
// that is not this one (a spawned sleep), with command as its command
// line, and returns dir. It is the store as another process would leave
// it while holding the lock for its lifetime.
func liveForeignHolder(t *testing.T, dir, command string) {
	t.Helper()
	cmd := exec.Command("sleep", "30")
	if err := cmd.Start(); err != nil {
		t.Fatalf("spawning a stand-in holder: %v", err)
	}
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
	data, err := json.Marshal(holder{PID: cmd.Process.Pid, Command: command})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, holderName), data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// Both directions of 68c's acceptance: a store a live process holds names
// that holder and fails the next open fast, whether the holder is a
// "memory serve" (a run opening it next) or an "agent run" (a serve
// opening it next). The command the holder recorded is what the error
// carries, so each direction reads back the process it actually collided
// with, and each returns in well under the 30s MaxElapsedTime the backoff
// would otherwise burn.
func TestOpenNamesALiveHolderAndFailsFast(t *testing.T) {
	for _, command := range []string{
		"agentworker memory serve --memory-dir /srv/mem",
		"agentworker agent run --memory-dir /srv/mem --memory-group team graph.yaml",
	} {
		t.Run(command, func(t *testing.T) {
			dir := t.TempDir()
			liveForeignHolder(t, dir, command)

			start := time.Now()
			_, err := Open(context.Background(), dir, Options{})
			elapsed := time.Since(start)
			if err == nil {
				t.Fatal("open succeeded against a live holder")
			}
			if !strings.Contains(err.Error(), command) {
				t.Errorf("err = %v, want it to name the holder %q", err, command)
			}
			if !strings.Contains(err.Error(), holderName) {
				t.Errorf("err = %v, want it to say where the holder file is", err)
			}
			if elapsed > 5*time.Second {
				t.Errorf("open took %s, want fast: the point is not to back off for the holder's lifetime", elapsed)
			}
		})
	}
}

// A holder file naming a process that is gone is stale, not a lock: the
// crash that left it also freed the Dolt lock, so Open proceeds and
// succeeds rather than refusing on a dead pid. This is why the backoff
// for the no-live-holder case is left exactly as it was.
func TestOpenIgnoresAStaleHolderFile(t *testing.T) {
	dir := t.TempDir()
	// A pid that no process has: os allocates pids well below this.
	if err := os.WriteFile(filepath.Join(dir, holderName), []byte(`{"pid":2147480000,"command":"crashed serve"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := Open(context.Background(), dir, Options{})
	if err != nil {
		t.Fatalf("open refused a stale holder: %v", err)
	}
	defer s.Close()
	if err := s.CreateGroup(context.Background(), "g"); err != nil {
		t.Fatal(err)
	}
}

// An open records the holder and a clean close removes it, so a store no
// process holds looks unheld to the next opener and one a process holds
// names it.
func TestOpenWritesAndCloseRemovesTheHolder(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(context.Background(), dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	h, ok := readHolder(filepath.Join(dir, holderName))
	if !ok {
		t.Fatal("open wrote no holder file")
	}
	if h.PID != os.Getpid() || !strings.Contains(h.Command, os.Args[0]) {
		t.Errorf("holder = %+v, want this process", h)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := readHolder(filepath.Join(dir, holderName)); ok {
		t.Error("close left the holder file behind")
	}
}

// The fast path is for a foreign holder only: a second open from this
// same process is the previous-handle-mid-close case the backoff was
// built for, so it is not turned into a fast refusal that names the
// process to itself.
func TestOpenDoesNotFastFailOnItsOwnHolder(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(context.Background(), dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	_, err = Open(ctx, dir, Options{})
	if err == nil {
		t.Fatal("a same-process second open succeeded")
	}
	if strings.Contains(err.Error(), "is held by") {
		t.Errorf("err = %v, want the ordinary lock path, not the foreign-holder refusal", err)
	}
}
