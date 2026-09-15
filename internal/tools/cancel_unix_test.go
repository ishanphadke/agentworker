//go:build unix

package tools

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// agentworker-023's mechanism, reproduced: a Handler doing blocking file
// I/O that no context can interrupt.
//
// Go's file operations take no context, so os.OpenFile on a FIFO with no
// writer blocks in the kernel and stays blocked however done the context
// is. That is the same shape as the stalled NFS or SMB mount the bead
// describes as the realistic case, and unlike a channel it is not this
// package's own machinery being tested against itself: nothing in Go can
// make this call return.
//
// It is bounded anyway, because execute selects on the deadline beside
// the call rather than waiting on the call. The run continues; the open
// does not stop until the kernel says so.
func TestABlockingFileOpenNoContextCanInterruptIsStillBounded(t *testing.T) {
	fifo := filepath.Join(t.TempDir(), "stalled")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Skipf("cannot create a FIFO here: %v", err)
	}

	opened := make(chan struct{})
	blocked := Tool{
		Name:    "stalled_read",
		Timeout: testTimeout,
		Surface: func(map[string]any) string { return fifo },
		Handler: func(_ context.Context, _ map[string]any) (engine.Writes, error) {
			f, err := os.OpenFile(fifo, os.O_RDONLY, 0)
			close(opened)
			if err != nil {
				return nil, err
			}
			defer f.Close()
			return engine.Writes{"result": "read"}, nil
		},
	}
	tr := timeoutRunner(t, &spyRecorder{}, blocked)

	// The open outlives Dispatch, so it has to be released or the
	// goroutine sits blocked for the rest of the package's run. Opening
	// the write end is the only thing that frees it, and nothing inside
	// the dispatcher could have done it.
	t.Cleanup(func() {
		w, err := os.OpenFile(fifo, os.O_WRONLY, 0)
		if err != nil {
			return
		}
		w.Close()
		select {
		case <-opened:
		case <-time.After(5 * time.Second):
			t.Error("the blocked open never returned even once the write end was opened")
		}
	})

	start := time.Now()
	_, _, err := tr.Dispatch(threadContext(t, "t1"), Call{Tool: "stalled_read"})
	elapsed := time.Since(start)

	var timedOut *TimeoutError
	if !errors.As(err, &timedOut) {
		t.Fatalf("error = %v (%T), want a *TimeoutError", err, err)
	}
	if elapsed > 10*testTimeout {
		t.Errorf("Dispatch returned after %s, far past the %s timeout", elapsed, testTimeout)
	}
	select {
	case <-opened:
		t.Fatal("the open returned on its own, so the FIFO was not actually blocking")
	default:
	}
}
