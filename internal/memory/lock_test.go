package memory

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Invariant (agentworker-ano): a call whose context is cancelled while it
// is queued behind the store lock returns ctx.Err() without waiting for
// the lock, and its body never runs. The first call holds the lock for
// the whole test; the second is cancelled while queued and must come back
// on its own. Watched failing against the mutex implementation, where the
// second call sat in Lock until the first released.
func TestWithConnCancelledWhileQueued(t *testing.T) {
	s, _ := testStore(t)

	held := make(chan struct{})
	release := make(chan struct{})
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- s.withConn(context.Background(), func(*sql.Conn) error {
			close(held)
			<-release
			return nil
		})
	}()
	<-held

	ctx, cancel := context.WithCancel(context.Background())
	var ran atomic.Bool
	secondDone := make(chan error, 1)
	go func() {
		secondDone <- s.withConn(ctx, func(*sql.Conn) error {
			ran.Store(true)
			return nil
		})
	}()
	// Give the second call time to reach the lock before cancelling, so the
	// cancellation lands on a queued call rather than one that has not
	// started yet.
	time.Sleep(50 * time.Millisecond)
	cancel()

	var got error
	returned := false
	select {
	case got = <-secondDone:
		returned = true
	case <-time.After(2 * time.Second):
	}

	// Let the holder go before asserting anything, so a failure here
	// cannot leave the lock held and hang the store's Close in cleanup.
	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("lock holder returned %v", err)
	}
	if !returned {
		t.Fatal("queued call did not return after its context was cancelled")
	}
	if !errors.Is(got, context.Canceled) {
		t.Fatalf("queued call returned %v, want context.Canceled", got)
	}
	if ran.Load() {
		t.Fatal("the cancelled call's body ran after the lock freed")
	}
}

// Invariant: withConn still serializes. Concurrent callers each enter the
// critical section, mark themselves inside on an unsynchronized counter,
// yield, and leave. The counter is deliberately a plain int: if two
// callers ever overlap, the depth check trips and -race reports the
// unsynchronized access as well. This guards the invariant rather than
// the semaphore alone: Open's one-connection pool also serializes fn, so
// a broken semaphore shows up in TestCloseWaitsForInFlightOperation, not
// here.
func TestWithConnMutualExclusion(t *testing.T) {
	s, _ := testStore(t)

	const callers, rounds = 8, 25
	var inside int
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < rounds; j++ {
				err := s.withConn(context.Background(), func(*sql.Conn) error {
					inside++
					if inside != 1 {
						t.Errorf("%d callers inside withConn at once", inside)
					}
					runtime.Gosched()
					inside--
					return nil
				})
				if err != nil {
					t.Errorf("withConn: %v", err)
				}
			}
		}()
	}
	wg.Wait()
}

// Invariant: concurrent writers through the public API all land with
// distinct ids and none reports NoOp, under -race. This is the shape
// memory over MCP drives and the regression guard for the lock swap.
func TestConcurrentWritersAllLand(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	run := testRun(t, s, "g", "t1")

	const writers, each = 4, 5
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < each; i++ {
				seq := w*each + i
				_, res, err := s.PutRecord(ctx, run, Origin{Thread: "t1", Seq: seq},
					fmt.Sprintf("writer %d record %d", w, i))
				if err != nil {
					t.Errorf("PutRecord w=%d i=%d: %v", w, i, err)
					return
				}
				if res.NoOp {
					t.Errorf("PutRecord w=%d i=%d reported NoOp on a fresh write", w, i)
				}
			}
		}(w)
	}
	wg.Wait()

	recs, err := s.Records(ctx, run.Branch)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != writers*each {
		t.Fatalf("got %d records, want %d", len(recs), writers*each)
	}
	seen := map[string]bool{}
	for _, r := range recs {
		if seen[r.ID] {
			t.Fatalf("duplicate record id %s", r.ID)
		}
		seen[r.ID] = true
	}
}

// Invariant: Close waits for the operation in flight rather than closing
// the database underneath it. Holds the lock through withConn, calls
// Close from another goroutine, and checks it has not returned until the
// holder releases.
func TestCloseWaitsForInFlightOperation(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(context.Background(), dir, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	held := make(chan struct{})
	release := make(chan struct{})
	go func() {
		s.withConn(context.Background(), func(*sql.Conn) error {
			close(held)
			<-release
			return nil
		})
	}()
	<-held

	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	select {
	case err := <-closed:
		close(release)
		t.Fatalf("Close returned %v while an operation held the lock", err)
	case <-time.After(200 * time.Millisecond):
	}

	close(release)
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return after the lock freed")
	}
}
