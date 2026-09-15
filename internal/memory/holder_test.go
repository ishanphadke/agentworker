package memory

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// holdArg turns this test binary into a foreign holder of the store in
// os.Args[2]: a real process that opens the store with the real Open and
// keeps the lock. It is what the race test needs and an in-process open
// cannot be, since a holder with this pid is not foreign. The process
// then holds open the window Open itself has between taking the lock
// and writing the holder file, by removing the file it wrote and writing
// it again only when told to on stdin, so a test can put an opener into
// the backoff while the file is absent and have it appear mid-backoff.
// It prints "held" once the lock is taken and "written" once the file is
// back, and closes the store when stdin ends.
const holdArg = "hold-store"

func TestMain(m *testing.M) {
	if len(os.Args) > 2 && os.Args[1] == holdArg {
		os.Exit(holdStore(os.Args[2]))
	}
	os.Exit(m.Run())
}

func holdStore(dir string) int {
	s, err := Open(context.Background(), dir, Options{})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer s.Close()
	path := filepath.Join(dir, holderName)
	if err := os.Remove(path); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	fmt.Println("held")
	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		if in.Text() == "write" {
			if err := writeHolder(path); err != nil {
				fmt.Fprintln(os.Stderr, err)
				return 1
			}
			fmt.Println("written")
		}
	}
	return 0
}

// foreignHolder starts the holder process on dir and waits until it has
// the lock. It returns the process and the pipe that tells it to write
// its holder file. The process is killed when the test ends.
func foreignHolder(t *testing.T, dir string) (*exec.Cmd, io.Writer) {
	t.Helper()
	cmd := exec.Command(os.Args[0], holdArg, dir)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stdin.Close()
		cmd.Process.Kill()
		cmd.Wait()
	})
	lines := bufio.NewScanner(stdout)
	if !lines.Scan() || lines.Text() != "held" {
		t.Fatalf("the holder did not take the lock: %q\n%s", lines.Text(), stderr.String())
	}
	go func() {
		for lines.Scan() {
		}
	}()
	return cmd, stdin
}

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

// Two openers racing for one store. A, a real Open in another process,
// holds the lock but has not written its holder file yet, which is the
// state every Open is in between taking the lock and finishing init, and
// the state two "agent run"s starting together leave each other in. B,
// this process, starts 100ms later, reads no holder file, and enters the
// driver's backoff on the lock. A's file then appears. Before, the file
// was read once, before the backoff, so B backed off for the whole
// MaxElapsedTime and failed with the driver's generic message, never
// naming A. The file is now re-read on every retry, so B names A as
// soon as A has written it, and stops retrying, since a lock held for a
// process's lifetime is not going to free.
func TestOpenNamesAHolderThatAppearsDuringTheBackoff(t *testing.T) {
	dir := t.TempDir()
	a, tell := foreignHolder(t, dir)
	if _, ok := readHolder(filepath.Join(dir, holderName)); ok {
		t.Fatal("the holder file exists before B starts, so B could name A without the backoff ever running")
	}

	time.Sleep(100 * time.Millisecond)
	type outcome struct {
		err     error
		elapsed time.Duration
	}
	done := make(chan outcome, 1)
	go func() {
		start := time.Now()
		s, err := Open(context.Background(), dir, Options{})
		if err == nil {
			s.Close()
		}
		done <- outcome{err, time.Since(start)}
	}()

	// B is in the backoff by now: its first attempt fails on the lock at
	// once and the file is still absent. A writes it while B waits.
	time.Sleep(300 * time.Millisecond)
	if _, err := io.WriteString(tell, "write\n"); err != nil {
		t.Fatal(err)
	}

	var got outcome
	select {
	case got = <-done:
	case <-time.After(45 * time.Second):
		t.Fatal("B never returned")
	}
	if got.err == nil {
		t.Fatal("B opened a store A holds")
	}
	for _, want := range []string{"is held by", fmt.Sprintf("(pid %d", a.Process.Pid), holdArg} {
		if !strings.Contains(got.err.Error(), want) {
			t.Errorf("B failed after %s with %v, want it to say %q: the holder that appeared during the backoff", got.elapsed, got.err, want)
		}
	}
	if got.elapsed > 15*time.Second {
		t.Errorf("B took %s to name A, want well under the 30s MaxElapsedTime: the retry that saw the file should have been the last", got.elapsed)
	}
}

// A holder file names a pid, and pids are recycled: a "memory serve"
// that died without removing its file leaves a pid that a later,
// unrelated process may now carry. Signal 0 says that pid is alive, and
// the message used to say the store "is held by agentworker memory serve
// (pid 1)" and to stop that process, which for pid 1 is launchd. The
// message now names, beside the recorded command, what the pid is
// running today as ps reports it, and puts first the remedy for the
// recycled case: check with ps, and if it is not agentworker, remove the
// file. Stopping the process is the remedy only once it is known to be
// the holder.
func TestOpenNamesThePidsActualCommandAndTheStaleRemedyFirst(t *testing.T) {
	dir := t.TempDir()
	const recorded = "agentworker memory serve --memory-dir /srv/mem"
	if err := os.WriteFile(filepath.Join(dir, holderName), []byte(`{"pid":1,"command":"`+recorded+`"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	actual, err := exec.Command("ps", "-o", "comm=", "-p", "1").Output()
	if err != nil || strings.TrimSpace(string(actual)) == "" {
		t.Skipf("ps cannot name pid 1 here: %v", err)
	}

	_, err = Open(context.Background(), dir, Options{})
	if err == nil {
		t.Fatal("open succeeded against a holder file naming a live pid")
	}
	msg := err.Error()
	for _, want := range []string{recorded, "(pid 1", strings.TrimSpace(string(actual))} {
		if !strings.Contains(msg, want) {
			t.Errorf("err = %v, want it to say %q", err, want)
		}
	}
	remove, stop := strings.Index(msg, "remove"), strings.Index(msg, "stop")
	if remove < 0 || stop < 0 || remove > stop {
		t.Errorf("err = %v, want the remove-the-file remedy for a recycled pid before the stop-the-process one", err)
	}
	if !strings.Contains(msg, "ps") {
		t.Errorf("err = %v, want it to say to verify with ps", err)
	}
}
