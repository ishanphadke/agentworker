package tools

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// A Handler that reads its context sees the tool's own deadline, and can
// tell it apart from anything else that might have stopped it: the cause
// is the sentinel execute attaches, not a bare DeadlineExceeded that
// might have come from a deadline further up.
func TestACooperatingHandlerObservesTheToolsDeadline(t *testing.T) {
	observed := make(chan error, 1)
	cause := make(chan error, 1)
	watcher := Tool{
		Name:    "watcher",
		Timeout: testTimeout,
		Surface: func(map[string]any) string { return "" },
		Handler: func(ctx context.Context, _ map[string]any) (engine.Writes, error) {
			<-ctx.Done()
			observed <- ctx.Err()
			cause <- context.Cause(ctx)
			return nil, ctx.Err()
		},
	}
	tr := timeoutRunner(t, &spyRecorder{}, watcher)

	if _, _, err := tr.Dispatch(threadContext(t, "t1"), Call{Tool: "watcher"}); err == nil {
		t.Fatal("Dispatch returned no error for a call that hit its deadline")
	}

	select {
	case err := <-observed:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("the Handler saw %v, want context.DeadlineExceeded", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the Handler never observed its context being done")
	}
	if err := <-cause; !errors.Is(err, errToolTimeout) {
		t.Errorf("cause = %v, want the tool's own timeout, not some other deadline", err)
	}
}

// The other half of the same context: cancelling the run cancels the call
// in flight, and that is reported as the cancellation it is rather than
// as a timeout the tool did not have.
func TestCancellingTheRunCancelsACooperatingHandler(t *testing.T) {
	started := make(chan struct{})
	watcher := Tool{
		Name: "watcher",
		// Long enough that nothing here can be the timeout firing.
		Timeout: time.Hour,
		Surface: func(map[string]any) string { return "" },
		Handler: func(ctx context.Context, _ map[string]any) (engine.Writes, error) {
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	tr := timeoutRunner(t, &spyRecorder{}, watcher)

	ctx, cancel := context.WithCancel(threadContext(t, "t1"))
	go func() {
		<-started
		cancel()
	}()
	defer cancel()

	start := time.Now()
	_, _, err := tr.Dispatch(ctx, Call{Tool: "watcher"})
	elapsed := time.Since(start)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want the run's cancellation", err)
	}
	var timedOut *TimeoutError
	if errors.As(err, &timedOut) {
		t.Errorf("a cancelled run came back as %v, and the tool's hour-long timeout had not expired", timedOut)
	}
	if elapsed > 10*time.Second {
		t.Errorf("Dispatch took %s to notice the run was cancelled", elapsed)
	}
}

// A Handler that never looks at its context is bounded all the same, and
// this is the test that says exactly how far that goes. Go cannot stop a
// goroutine that will not return, so the Handler is still running when
// Dispatch comes back: what the timeout bounds is the run, not the work.
// Abandoned, not cancelled.
func TestAHandlerThatIgnoresItsContextIsAbandonedRatherThanStopped(t *testing.T) {
	release := make(chan struct{})
	returned := make(chan struct{})
	deaf := Tool{
		Name:    "deaf",
		Timeout: testTimeout,
		Surface: func(map[string]any) string { return "" },
		Handler: func(_ context.Context, _ map[string]any) (engine.Writes, error) {
			<-release
			close(returned)
			return engine.Writes{"result": "too late"}, nil
		},
	}
	tr := timeoutRunner(t, &spyRecorder{}, deaf)

	_, _, err := tr.Dispatch(threadContext(t, "t1"), Call{Tool: "deaf"})
	var timedOut *TimeoutError
	if !errors.As(err, &timedOut) {
		t.Fatalf("error = %v (%T), want a *TimeoutError", err, err)
	}

	// The honest half. Dispatch has returned and the run has moved on,
	// and the Handler is still sitting there.
	select {
	case <-returned:
		t.Fatal("the Handler returned, so this proves nothing about an uncooperative one")
	default:
	}

	// Letting it finish is what keeps the goroutine from outliving the
	// test. Nothing in the dispatcher could have done this for it, which
	// is the point.
	close(release)
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("the abandoned Handler never finished even once released")
	}
}

// Cancelling the run bounds an uncooperative Handler too, by the same
// mechanism and with the same limit: the dispatching goroutine leaves,
// the Handler's does not.
func TestCancellingTheRunAbandonsAHandlerThatIgnoresItsContext(t *testing.T) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	started := make(chan struct{})
	deaf := Tool{
		Name:    "deaf",
		Timeout: time.Hour,
		Surface: func(map[string]any) string { return "" },
		Handler: func(_ context.Context, _ map[string]any) (engine.Writes, error) {
			close(started)
			<-release
			return nil, nil
		},
	}
	tr := timeoutRunner(t, &spyRecorder{}, deaf)

	ctx, cancel := context.WithCancel(threadContext(t, "t1"))
	go func() {
		<-started
		cancel()
	}()
	defer cancel()

	start := time.Now()
	_, _, err := tr.Dispatch(ctx, Call{Tool: "deaf"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want the run's cancellation", err)
	}
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Errorf("Dispatch took %s to notice the run was cancelled", elapsed)
	}
}

// Abandoning a call must not leak the goroutine behind it. Nothing can
// free one that never returns, but one that returns late has to be able
// to hand its result over and exit, and the only thing that lets it is
// the result channel having room for a send nobody is waiting on.
//
// Counted over twenty calls rather than one, so a leak stands out well
// clear of whatever else the test binary happens to be running.
func TestAnAbandonedHandlerGoroutineExitsOnceItFinishes(t *testing.T) {
	const calls = 20
	release := make(chan struct{})
	// running counts this test's own Handlers in flight. The abandoned
	// calls are measured by it rather than by runtime.NumGoroutine,
	// because the global count is shared with whatever the previous test
	// left winding down: TestCancellingTheRunAbandonsAHandlerThatIgnoresItsContext
	// releases its Handler in a Cleanup, after it has returned, so that
	// goroutine can still be in the baseline taken here and exit during
	// the calls below, leaving the global count one short of base+calls
	// with all twenty calls still running. That is what failed CI.
	var running atomic.Int32
	deaf := Tool{
		Name:    "deaf",
		Timeout: 10 * time.Millisecond,
		Surface: func(map[string]any) string { return "" },
		Handler: func(_ context.Context, _ map[string]any) (engine.Writes, error) {
			running.Add(1)
			defer running.Add(-1)
			<-release
			return engine.Writes{"result": "too late"}, nil
		},
	}
	tr := timeoutRunner(t, &spyRecorder{}, deaf)
	ctx := threadContext(t, "t1")

	base := runtime.NumGoroutine()
	for i := range calls {
		if _, _, err := tr.Dispatch(ctx, Call{Tool: "deaf"}); err == nil {
			t.Fatalf("call %d returned no error, want a timeout", i)
		}
	}
	// Each Dispatch returned on its timeout, so each Handler had been
	// started; the poll only absorbs the scheduler entering it.
	started := time.Now().Add(5 * time.Second)
	for running.Load() < calls && time.Now().Before(started) {
		time.Sleep(time.Millisecond)
	}
	if got := running.Load(); got != calls {
		t.Fatalf("%d of this test's Handlers running after %d timed-out calls, want all %d still running, abandoned rather than stopped", got, calls, calls)
	}

	close(release)
	// Three of slack for whatever else the binary starts in this window.
	// A leak is twenty over, which no slack hides.
	deadline := time.Now().Add(10 * time.Second)
	for running.Load() > 0 || runtime.NumGoroutine() > base+3 {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines against a baseline of %d, and the released calls should all have exited", runtime.NumGoroutine(), base)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
