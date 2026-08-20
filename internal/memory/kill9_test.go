package memory

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// Invariant: committed writes survive a SIGKILL and the store reopens
// usable. A helper process writes records in a loop, reporting each id
// only after its commit returned, and is killed mid-stream. Every
// reported write must then be readable, and the store must accept new
// writes and a merge. Watched failing against a sabotaged implementation
// whose PutRecord skipped the Dolt commit.
func TestKill9CommittedWritesSurvive(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// Prepare the group, then release the directory lock for the child.
	s, err := Open(ctx, dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CreateGroup(ctx, "g"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(os.Args[0], "-test.run", "^TestKill9Helper$", "-test.timeout", "60s")
	cmd.Env = append(os.Environ(), "MEMORY_KILL9_CHILD=1", "MEMORY_KILL9_DIR="+dir)
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	var reported []string
	scanner := bufio.NewScanner(out)
	for scanner.Scan() {
		line := scanner.Text()
		if id, ok := strings.CutPrefix(line, "committed "); ok {
			reported = append(reported, id)
		}
		if len(reported) >= 5 {
			break
		}
	}
	if len(reported) < 5 {
		cmd.Process.Kill()
		cmd.Wait()
		t.Fatalf("helper exited after only %d committed writes", len(reported))
	}
	// SIGKILL mid-stream, with the next writes in flight.
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	cmd.Wait()

	openCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	s2, err := Open(openCtx, dir, Options{})
	if err != nil {
		t.Fatalf("store must reopen after SIGKILL: %v", err)
	}
	defer s2.Close()

	run, err := s2.Fork(ctx, "g", "kill9-thread")
	if err != nil {
		t.Fatal(err)
	}
	recs, err := s2.Records(ctx, run.Branch)
	if err != nil {
		t.Fatal(err)
	}
	have := map[string]bool{}
	for _, r := range recs {
		have[r.ID] = true
	}
	for _, id := range reported {
		if !have[id] {
			t.Errorf("committed write %s lost after SIGKILL", id)
		}
	}

	// The store must be fully usable: new writes, then a merge to the
	// group with everything intact.
	if _, _, err := s2.PutRecord(ctx, run, Origin{Thread: "kill9-thread", Seq: 1 << 20}, "after the crash"); err != nil {
		t.Fatalf("write after crash: %v", err)
	}
	if err := s2.Merge(ctx, run); err != nil {
		t.Fatalf("merge after crash: %v", err)
	}
	grouped, err := s2.Records(ctx, "g")
	if err != nil {
		t.Fatal(err)
	}
	have = map[string]bool{}
	for _, r := range grouped {
		have[r.ID] = true
	}
	for _, id := range reported {
		if !have[id] {
			t.Errorf("committed write %s missing from group after merge", id)
		}
	}
}

// TestKill9Helper is the child process body, not a test. It writes
// records until it is killed, printing each id only after PutRecord
// returned, which is after the Dolt commit.
func TestKill9Helper(t *testing.T) {
	if os.Getenv("MEMORY_KILL9_CHILD") != "1" {
		t.Skip("helper body for TestKill9CommittedWritesSurvive")
	}
	ctx := context.Background()
	s, err := Open(ctx, os.Getenv("MEMORY_KILL9_DIR"), Options{})
	if err != nil {
		fmt.Printf("child open error: %v\n", err)
		os.Exit(1)
	}
	run, err := s.Fork(ctx, "g", "kill9-thread")
	if err != nil {
		fmt.Printf("child fork error: %v\n", err)
		os.Exit(1)
	}
	deadline := time.Now().Add(45 * time.Second)
	for i := 0; time.Now().Before(deadline); i++ {
		id, _, err := s.PutRecord(ctx, run, Origin{Thread: "kill9-thread", Seq: i},
			fmt.Sprintf("observation %d", i))
		if err != nil {
			fmt.Printf("child write error: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("committed %s\n", id)
	}
}
