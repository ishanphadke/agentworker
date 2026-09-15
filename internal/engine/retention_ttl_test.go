package engine

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

// A failed run of any failing status is emptied once its newest checkpoint
// is older than the lifetime, on both stores, and is gone from Threads
// afterwards rather than left as an id with nothing behind it.
func TestExpireFailuresDeletesFailedRunsPastTheirLifetime(t *testing.T) {
	for _, status := range []RunStatus{
		StatusFailed,
		StatusCancelled,
		StatusBudgetExhausted,
		StatusApprovalAbandoned,
	} {
		t.Run(status.String(), func(t *testing.T) {
			eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
				ctx := context.Background()
				now := time.Now()
				ended := now.Add(-8 * 24 * time.Hour)

				for i := 0; i < 3; i++ {
					save(t, cp, &Checkpoint{ThreadID: "old", Status: StatusRunning}, ended.Add(time.Duration(i-3)*time.Second))
				}
				save(t, cp, &Checkpoint{ThreadID: "old", Status: status}, ended)

				expired, err := ExpireFailures(ctx, cp, now, DefaultFailureExpiry)
				if err != nil {
					t.Fatalf("ExpireFailures: %v", err)
				}
				if !reflect.DeepEqual(expired, []string{"old"}) {
					t.Fatalf("expired = %v, want [old]", expired)
				}
				if remaining, _ := cp.List(ctx, "old"); len(remaining) != 0 {
					t.Errorf("the thread still holds %d checkpoints, want none", len(remaining))
				}
				if threads, _ := cp.Threads(ctx); len(threads) != 0 {
					t.Errorf("Threads = %v after the sweep, want the emptied thread gone", threads)
				}
			})
		})
	}
}

// Every exclusion the doc comment makes, in one store: a failure still
// inside its lifetime, a success however old, a run parked for a person
// and a run whose newest checkpoint says running are all left exactly as
// they were, and the sweep reports nothing.
func TestExpireFailuresLeavesEverythingElseAlone(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		ctx := context.Background()
		now := time.Now()
		longAgo := now.Add(-100 * 24 * time.Hour)

		save(t, cp, &Checkpoint{ThreadID: "recent-failure", Status: StatusRunning}, now.Add(-7*24*time.Hour))
		save(t, cp, &Checkpoint{ThreadID: "recent-failure", Status: StatusFailed}, now.Add(-6*24*time.Hour))
		save(t, cp, &Checkpoint{ThreadID: "old-success", Status: StatusRunning}, longAgo)
		save(t, cp, &Checkpoint{ThreadID: "old-success", Status: StatusSucceeded}, longAgo.Add(time.Second))
		save(t, cp, &Checkpoint{ThreadID: "old-parked", Status: StatusAwaitingApproval, Node: "review"}, longAgo)
		save(t, cp, &Checkpoint{ThreadID: "old-running", Status: StatusRunning, Node: "work"}, longAgo)

		before := map[string]int{}
		for _, id := range []string{"recent-failure", "old-success", "old-parked", "old-running"} {
			saved, _ := cp.List(ctx, id)
			before[id] = len(saved)
		}

		expired, err := ExpireFailures(ctx, cp, now, DefaultFailureExpiry)
		if err != nil {
			t.Fatalf("ExpireFailures: %v", err)
		}
		if len(expired) != 0 {
			t.Errorf("expired = %v, want nothing touched", expired)
		}
		for id, n := range before {
			saved, _ := cp.List(ctx, id)
			if len(saved) != n {
				t.Errorf("thread %s holds %d checkpoints after the sweep, want the %d it had", id, len(saved), n)
			}
		}
	})
}

// The lifetime is measured from the checkpoint that recorded the failure,
// not from when the run started: a run that began a month ago and failed
// two days ago is a two-day-old failure.
func TestExpireFailuresMeasuresAgeFromTheFailure(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	now := time.Now()

	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusRunning}, now.Add(-30*24*time.Hour))
	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusFailed}, now.Add(-2*24*time.Hour))

	expired, err := ExpireFailures(ctx, cp, now, DefaultFailureExpiry)
	if err != nil {
		t.Fatalf("ExpireFailures: %v", err)
	}
	if len(expired) != 0 {
		t.Errorf("expired = %v, want a two-day-old failure kept", expired)
	}
	if remaining, _ := cp.List(ctx, "t1"); len(remaining) != 2 {
		t.Errorf("the thread holds %d checkpoints, want both", len(remaining))
	}
}

// A lifetime that is not positive would empty every failure at once, so it
// is refused before the store is read.
func TestExpireFailuresRefusesANonPositiveLifetime(t *testing.T) {
	ctx := context.Background()
	cp := NewMemoryCheckpointer()
	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusFailed}, time.Now().Add(-time.Hour))

	for _, ttl := range []time.Duration{0, -time.Hour} {
		if _, err := ExpireFailures(ctx, cp, time.Now(), ttl); err == nil {
			t.Errorf("ExpireFailures with ttl %v: want a refusal", ttl)
		}
	}
	if remaining, _ := cp.List(ctx, "t1"); len(remaining) != 1 {
		t.Errorf("a refused sweep deleted checkpoints: %d left, want 1", len(remaining))
	}
}

// A store that cannot be read stops the sweep with its error rather than
// reporting an empty sweep that never looked.
func TestExpireFailuresReportsAStoreItCannotRead(t *testing.T) {
	cp := NewMemoryCheckpointer()
	save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusFailed}, time.Now().Add(-30*24*time.Hour))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ExpireFailures(ctx, cp, time.Now(), DefaultFailureExpiry); !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want the store's context.Canceled", err)
	}
}
