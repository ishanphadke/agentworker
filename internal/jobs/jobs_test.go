package jobs

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func open(t *testing.T, path string) *Store {
	t.Helper()
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func fresh(t *testing.T) *Store { return open(t, filepath.Join(t.TempDir(), "jobs.db")) }

func submit(t *testing.T, s *Store, spec Spec) Job {
	t.Helper()
	if spec.Kind == "" {
		spec.Kind = "run"
	}
	j, err := s.Submit(context.Background(), spec)
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	return j
}

func claim(t *testing.T, s *Store) Job {
	t.Helper()
	j, ok, err := s.Claim(context.Background())
	if err != nil || !ok {
		t.Fatalf("Claim: ok %v, err %v", ok, err)
	}
	return j
}

// Priority first, then the order they were saved, and a store opened again
// carries on from the same line: that is the file and not the process.
func TestJobsRunByPriorityThenAgeAndSurviveReopening(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.db")
	s := open(t, path)
	submit(t, s, Spec{Thread: "tidy", Priority: Tidy})
	submit(t, s, Spec{Thread: "alert", Priority: Scheduled, Payload: []byte(`{"a":1}`)})
	submit(t, s, Spec{Thread: "chat-1", Priority: Chat})
	submit(t, s, Spec{Thread: "approved", Priority: Approved})
	submit(t, s, Spec{Thread: "chat-2", Priority: Chat})
	if got := claim(t, s).Thread; got != "chat-1" {
		t.Fatalf("first job = %s, want chat-1", got)
	}
	s.Close()

	s = open(t, path)
	for _, want := range []string{"chat-2", "approved", "alert", "tidy"} {
		j := claim(t, s)
		if j.Thread != want || j.Status != Running || j.Attempts != 1 || j.Started.IsZero() {
			t.Fatalf("claimed %+v, want %s running for the first time", j, want)
		}
		if want == "alert" && string(j.Payload) != `{"a":1}` {
			t.Errorf("payload = %s", j.Payload)
		}
	}
	if _, ok, err := s.Claim(context.Background()); ok || err != nil {
		t.Errorf("an empty line gave a job (err %v)", err)
	}
}

// Requests arrive together, so one job per thread has to hold without
// anyone checking first.
func TestOneUnfinishedJobPerThread(t *testing.T) {
	s := fresh(t)
	var wg sync.WaitGroup
	errs := make([]error, 20)
	for i := range errs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = s.Submit(context.Background(), Spec{Thread: "t", Kind: "run"})
		}()
	}
	wg.Wait()
	saved := 0
	for _, err := range errs {
		if err == nil {
			saved++
		} else if !errors.Is(err, ErrBusy) {
			t.Errorf("refused with %v, want ErrBusy", err)
		}
	}
	if saved != 1 {
		t.Fatalf("%d jobs were saved for one thread, want 1", saved)
	}

	// An interrupted job still holds its thread, and a finished one does
	// not.
	j := claim(t, s)
	if err := s.Interrupt(context.Background(), j.ID, "why"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Submit(context.Background(), Spec{Thread: "t", Kind: "run"}); !errors.Is(err, ErrBusy) {
		t.Errorf("a job beside an interrupted one: %v, want ErrBusy", err)
	}
	if _, err := s.Answer(context.Background(), j.ID, Abandon); err != nil {
		t.Fatal(err)
	}
	submit(t, s, Spec{Thread: "t"})
}

// A schedule that fires again while its last firing is in line does not
// pile up. An interrupted one is waiting for a person, who may be away, so
// it does not hold the schedule.
func TestOneUnfinishedJobPerSchedule(t *testing.T) {
	s, ctx := fresh(t), context.Background()
	submit(t, s, Spec{Thread: "p-1", Source: "prices"})
	if _, err := s.Submit(ctx, Spec{Thread: "p-2", Source: "prices", Kind: "run"}); !errors.Is(err, ErrBusy) || !strings.Contains(err.Error(), "schedule prices") {
		t.Errorf("a second firing: %v, want ErrBusy naming the schedule", err)
	}
	if err := s.Interrupt(ctx, claim(t, s).ID, "why"); err != nil {
		t.Fatal(err)
	}
	submit(t, s, Spec{Thread: "p-3", Source: "prices"})
}

// A note is settled by a checkpoint at or past the step it names, and by
// the end of its job.
func TestNotesAreSettledByTheCheckpoint(t *testing.T) {
	s, ctx := fresh(t), context.Background()
	submit(t, s, Spec{Thread: "t"})
	j := claim(t, s)
	for step, tool := range map[int]string{2: "search", 3: "book"} {
		if err := s.SaveNote(ctx, Note{Thread: "t", Step: step, Node: "n", Tool: tool, Surface: "x"}); err != nil {
			t.Fatal(err)
		}
	}
	for seq, want := range map[int]int{-1: 2, 1: 2, 2: 1, 3: 0} {
		notes, err := s.Unsettled(ctx, "t", seq)
		if err != nil {
			t.Fatal(err)
		}
		if len(notes) != want {
			t.Errorf("with checkpoint %d saved: %d unsettled notes, want %d", seq, len(notes), want)
		}
	}
	if notes, _ := s.Unsettled(ctx, "t", 2); notes[0].Tool != "book" {
		t.Errorf("unsettled = %+v, want book", notes)
	}

	if err := s.Interrupt(ctx, j.ID, "book may have happened"); err != nil {
		t.Fatal(err)
	}
	if notes, _ := s.Unsettled(ctx, "t", -1); len(notes) != 2 {
		t.Errorf("interrupting dropped the notes it is asking about")
	}
	if _, err := s.Answer(ctx, j.ID, Continue); err != nil {
		t.Fatal(err)
	}
	if notes, _ := s.Unsettled(ctx, "t", -1); len(notes) != 0 {
		t.Errorf("answered notes are still there and would be asked about again: %+v", notes)
	}
	// Started once already, which is how the worker knows to continue the
	// thread.
	if again := claim(t, s); again.ID != j.ID || again.Attempts != 2 {
		t.Errorf("continued job = %+v, want job %d on its second start", again, j.ID)
	}
}

// Only an interrupted job takes an answer, and only once.
func TestAnswerRefusesAJobThatIsNotAsking(t *testing.T) {
	s, ctx := fresh(t), context.Background()
	j := submit(t, s, Spec{Thread: "t"})
	if _, err := s.Answer(ctx, j.ID, Continue); !errors.Is(err, ErrNotInterrupted) {
		t.Errorf("answering a waiting job: %v", err)
	}
	if _, err := s.Answer(ctx, 99, Continue); !errors.Is(err, ErrNotFound) {
		t.Errorf("answering no job: %v", err)
	}
	claim(t, s)
	if err := s.Interrupt(ctx, j.ID, "why"); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Answer(ctx, j.ID, Abandon); err != nil || got.Status != Abandoned || got.Finished.IsZero() {
		t.Errorf("abandoned = %+v, %v", got, err)
	}
	if _, err := s.Answer(ctx, j.ID, Continue); !errors.Is(err, ErrNotInterrupted) {
		t.Errorf("answering twice: %v", err)
	}
}

func TestWaitReturnsWhenTheJobIsOverOrTheCallerLeaves(t *testing.T) {
	s, ctx := fresh(t), context.Background()
	j := submit(t, s, Spec{Thread: "t"})

	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if got, err := s.Wait(short, j.ID); !errors.Is(err, context.DeadlineExceeded) || got.ID != j.ID || got.Status != Waiting {
		t.Errorf("an abandoned wait = %+v, %v, want the job as it stands", got, err)
	}

	got := make(chan Job, 1)
	go func() {
		j, _ := s.Wait(ctx, j.ID)
		got <- j
	}()
	claim(t, s)
	if err := s.Finish(ctx, j.ID, Result{Status: Parked, Exit: 3, Stdout: "asked"}); err != nil {
		t.Fatal(err)
	}
	select {
	case j := <-got:
		if j.Status != Parked || j.Exit != 3 || j.Stdout != "asked" {
			t.Errorf("waited for %+v", j)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the wait did not end with the job")
	}
}

// Expiry takes what has ended and nothing a person has yet to answer.
func TestExpireKeepsWhatIsNotOver(t *testing.T) {
	s, ctx := fresh(t), context.Background()
	for _, thread := range []string{"done", "asking", "waiting"} {
		submit(t, s, Spec{Thread: thread})
	}
	if err := s.Finish(ctx, claim(t, s).ID, Result{Status: Done}); err != nil {
		t.Fatal(err)
	}
	if err := s.Interrupt(ctx, claim(t, s).ID, "why"); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Expire(ctx, time.Now().Add(-time.Hour)); n != 0 || err != nil {
		t.Errorf("expired %d young jobs (err %v)", n, err)
	}
	if n, err := s.Expire(ctx, time.Now().Add(time.Hour)); n != 1 || err != nil {
		t.Errorf("expired %d jobs, want the finished one (err %v)", n, err)
	}
	if left, _ := s.List(ctx, Filter{}); len(left) != 2 {
		t.Errorf("%d jobs left, want the waiting and the interrupted one", len(left))
	}
}

func TestLongOutputKeepsItsEnds(t *testing.T) {
	got := clip("start" + strings.Repeat("x", 2*maxOutput) + "end")
	if len(got) > maxOutput+100 || !strings.HasPrefix(got, "start") || !strings.HasSuffix(got, "end") || !strings.Contains(got, "bytes left out") {
		t.Errorf("clipped to %d bytes, opening %q and ending %q", len(got), got[:10], got[len(got)-10:])
	}
}

// Workers that ask for certain priorities get only those, and workers that
// ask at the same moment get different jobs.
func TestWorkersClaimOnlyTheirOwnPrioritiesAndNeverTheSameJob(t *testing.T) {
	s, ctx := fresh(t), context.Background()
	for range 20 {
		submit(t, s, Spec{Priority: Scheduled})
	}
	if j, ok, err := s.Claim(ctx, Chat, Approved); ok || err != nil {
		t.Fatalf("a conversation worker was given %+v (err %v), want nothing", j, err)
	}
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		seen = map[int64]int{}
	)
	for range 20 {
		wg.Go(func() {
			j, ok, err := s.Claim(ctx, Tidy, Scheduled)
			if !ok || err != nil {
				t.Errorf("Claim: ok %v, err %v", ok, err)
			}
			mu.Lock()
			defer mu.Unlock()
			seen[j.ID]++
		})
	}
	wg.Wait()
	if len(seen) != 20 {
		t.Errorf("20 workers were given %d different jobs", len(seen))
	}
}
