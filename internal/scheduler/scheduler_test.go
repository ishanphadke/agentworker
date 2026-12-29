package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"
)

// clock is a settable time the scheduler reads instead of the wall. A
// test that ticks by hand writes t directly; one that moves the clock
// while the scheduler runs in another goroutine uses set.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t
}

// counting is a job body that counts how often it ran.
type counting struct{ runs int }

func (c *counting) run(context.Context) error {
	c.runs++
	return nil
}

func mustCron(t *testing.T, expr string) Cron {
	t.Helper()
	c, err := ParseCron(expr)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func mustStart(t *testing.T, s *Scheduler) {
	t.Helper()
	if err := s.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
}

// writeState seeds the file a previous process would have left, so a
// restart can be tested without one.
func writeState(t *testing.T, path string, runs map[string]time.Time) {
	t.Helper()
	data, err := json.Marshal(runs)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func readState(t *testing.T, path string) map[string]time.Time {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading state: %v", err)
	}
	var runs map[string]time.Time
	if err := json.Unmarshal(data, &runs); err != nil {
		t.Fatalf("state does not parse: %v", err)
	}
	return runs
}

// The acceptance: a due job runs once. An interval job with no history is
// due at once and runs on the first tick, and does not run again until
// its interval has passed, however many ticks land in between.
func TestADueJobRunsOnce(t *testing.T) {
	c := &clock{t: at(9, 0)}
	job := &counting{}
	s := &Scheduler{
		Jobs: []Job{{Name: "hourly", Trigger: Interval{Every: time.Hour}, Run: job.run}},
		Now:  c.now,
	}
	mustStart(t, s)

	next := s.tick(context.Background())
	if job.runs != 1 {
		t.Fatalf("after the first tick the job ran %d times, want 1", job.runs)
	}
	if want := at(10, 0); !next.Equal(want) {
		t.Errorf("next due = %v, want %v", next, want)
	}

	// The same instant, and then one minute short of due.
	s.tick(context.Background())
	c.t = at(9, 59)
	s.tick(context.Background())
	if job.runs != 1 {
		t.Errorf("ticks before the interval passed ran the job %d times, want still 1", job.runs)
	}

	c.t = at(10, 0)
	s.tick(context.Background())
	if job.runs != 2 {
		t.Errorf("the tick at the interval ran the job %d times in all, want 2", job.runs)
	}
}

// The acceptance: an overdue job at startup runs once now. A job due every
// hour that last ran five hours ago runs once when the scheduler starts,
// not five times, and its next firing is an hour from now rather than four
// hours ago.
func TestAnOverdueIntervalJobRunsOnceAtStartup(t *testing.T) {
	state := filepath.Join(t.TempDir(), "state.json")
	writeState(t, state, map[string]time.Time{"hourly": at(4, 0)})

	c := &clock{t: at(9, 0)}
	job := &counting{}
	var log bytes.Buffer
	s := &Scheduler{
		Jobs:      []Job{{Name: "hourly", Trigger: Interval{Every: time.Hour}, Run: job.run}},
		StatePath: state,
		Now:       c.now,
		Log:       &log,
	}
	mustStart(t, s)
	if !strings.Contains(log.String(), "runs once now") {
		t.Errorf("start did not say the job is overdue:\n%s", log.String())
	}

	next := s.tick(context.Background())
	if job.runs != 1 {
		t.Fatalf("the overdue job ran %d times at startup, want exactly 1", job.runs)
	}
	if want := at(10, 0); !next.Equal(want) {
		t.Errorf("next due = %v, want an hour from now %v, not a catch-up of the firings missed", next, want)
	}

	c.t = at(9, 30)
	s.tick(context.Background())
	if job.runs != 1 {
		t.Errorf("a tick half an hour later ran the job %d times in all, want still 1", job.runs)
	}
}

// The same for a cron job: missed at seven this morning, it runs once when
// the scheduler starts at nine and then at seven tomorrow.
func TestAnOverdueCronJobRunsOnceAtStartup(t *testing.T) {
	state := filepath.Join(t.TempDir(), "state.json")
	writeState(t, state, map[string]time.Time{"morning": at(7, 0).AddDate(0, 0, -1)})

	c := &clock{t: at(9, 0)}
	job := &counting{}
	s := &Scheduler{
		Jobs:      []Job{{Name: "morning", Trigger: mustCron(t, "0 7 * * *"), Run: job.run}},
		StatePath: state,
		Now:       c.now,
	}
	mustStart(t, s)

	next := s.tick(context.Background())
	if job.runs != 1 {
		t.Fatalf("the overdue job ran %d times at startup, want 1", job.runs)
	}
	if want := at(7, 0).AddDate(0, 0, 1); !next.Equal(want) {
		t.Errorf("next due = %v, want seven tomorrow %v", next, want)
	}
}

// A cron job that has never fired is not overdue: nothing was missed
// before it existed, so it waits for the next moment its expression names.
func TestACronJobWithNoHistoryWaitsForItsNextMoment(t *testing.T) {
	c := &clock{t: at(9, 0)}
	job := &counting{}
	s := &Scheduler{
		Jobs: []Job{{Name: "morning", Trigger: mustCron(t, "0 7 * * *"), Run: job.run}},
		Now:  c.now,
	}
	mustStart(t, s)

	next := s.tick(context.Background())
	if job.runs != 0 {
		t.Errorf("a cron job with no history ran %d times at startup, want 0", job.runs)
	}
	if want := at(7, 0).AddDate(0, 0, 1); !next.Equal(want) {
		t.Errorf("next due = %v, want %v", next, want)
	}

	c.t = at(7, 0).AddDate(0, 0, 1)
	s.tick(context.Background())
	if job.runs != 1 {
		t.Errorf("the tick at seven ran the job %d times, want 1", job.runs)
	}
}

// Firings are written the moment a job starts, and a fresh scheduler over
// the same file counts from them rather than from its own start. The file
// holds only the jobs in hand, so one dropped from the schedule is dropped
// from the file on the next write.
func TestFiringsAreRememberedAcrossRestarts(t *testing.T) {
	state := filepath.Join(t.TempDir(), "state.json")
	c := &clock{t: at(9, 0)}
	first := &counting{}
	old := &counting{}
	s := &Scheduler{
		Jobs: []Job{
			{Name: "hourly", Trigger: Interval{Every: time.Hour}, Run: first.run},
			{Name: "old", Trigger: Interval{Every: time.Hour}, Run: old.run},
		},
		StatePath: state,
		Now:       c.now,
	}
	mustStart(t, s)
	s.tick(context.Background())
	if got := readState(t, state); !got["hourly"].Equal(at(9, 0)) || !got["old"].Equal(at(9, 0)) {
		t.Fatalf("state after the first tick = %v, want both jobs fired at 09:00", got)
	}

	// Restart at half past, without the second job.
	c.t = at(9, 30)
	second := &counting{}
	s2 := &Scheduler{
		Jobs:      []Job{{Name: "hourly", Trigger: Interval{Every: time.Hour}, Run: second.run}},
		StatePath: state,
		Now:       c.now,
	}
	mustStart(t, s2)
	next := s2.tick(context.Background())
	if second.runs != 0 {
		t.Errorf("a restart half an hour after a firing ran the job %d times, want 0: the firing was remembered", second.runs)
	}
	if want := at(10, 0); !next.Equal(want) {
		t.Errorf("next due = %v, want %v counted from the remembered firing", next, want)
	}

	c.t = at(10, 0)
	s2.tick(context.Background())
	if second.runs != 1 {
		t.Fatalf("the tick at ten ran the job %d times, want 1", second.runs)
	}
	got := readState(t, state)
	if _, lingers := got["old"]; lingers {
		t.Errorf("state = %v, want the job no longer scheduled dropped from it", got)
	}
}

// Jobs due together run in the order they were given, and one failing
// neither stops the next nor the scheduler: the failure is logged, the
// job's next firing stands, and the rest of the tick goes on.
func TestJobsRunInOrderAndAFailureStopsNothing(t *testing.T) {
	c := &clock{t: at(9, 0)}
	var order []string
	var log bytes.Buffer
	s := &Scheduler{
		Jobs: []Job{
			{Name: "first", Trigger: Interval{Every: time.Hour}, Run: func(context.Context) error {
				order = append(order, "first")
				return errors.New("boom")
			}},
			{Name: "second", Trigger: Interval{Every: time.Hour}, Run: func(context.Context) error {
				order = append(order, "second")
				return nil
			}},
		},
		Now: c.now,
		Log: &log,
	}
	mustStart(t, s)
	next := s.tick(context.Background())

	if strings.Join(order, ",") != "first,second" {
		t.Errorf("jobs ran as %v, want first then second", order)
	}
	if !strings.Contains(log.String(), "job first: failed: boom") {
		t.Errorf("the failure is not in the log:\n%s", log.String())
	}
	if want := at(10, 0); !next.Equal(want) {
		t.Errorf("next due = %v, want %v: a failed job is not retried early", next, want)
	}
}

// Run is the loop: it ticks, sleeps until the next firing, and returns nil
// when its context ends. A job an hour away is never reached, and the
// return is prompt rather than after the hour.
func TestRunStopsWhenTheContextEnds(t *testing.T) {
	job := &counting{}
	s := &Scheduler{
		Jobs: []Job{{Name: "hourly", Trigger: Interval{Every: time.Hour}, Run: job.run}},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()

	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Run returned %v on a cancelled context, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after its context was cancelled")
	}
	if job.runs != 1 {
		t.Errorf("the job ran %d times, want the one firing at start", job.runs)
	}
}

// A context that has already ended runs nothing.
func TestRunDoesNothingOnAnEndedContext(t *testing.T) {
	job := &counting{}
	s := &Scheduler{
		Jobs: []Job{{Name: "hourly", Trigger: Interval{Every: time.Hour}, Run: job.run}},
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if job.runs != 0 {
		t.Errorf("the job ran %d times under an ended context, want 0", job.runs)
	}
}

func TestStartRefusesJobsItCannotRun(t *testing.T) {
	run := func(context.Context) error { return nil }
	tests := []struct {
		name string
		jobs []Job
		want string
	}{
		{"none", nil, "nothing to schedule"},
		{"unnamed", []Job{{Trigger: Interval{Every: time.Hour}, Run: run}}, "no name"},
		{"duplicate", []Job{
			{Name: "a", Trigger: Interval{Every: time.Hour}, Run: run},
			{Name: "a", Trigger: Interval{Every: time.Hour}, Run: run},
		}, `two jobs are named "a"`},
		{"no trigger", []Job{{Name: "a", Run: run}}, "no trigger"},
		{"nothing to run", []Job{{Name: "a", Trigger: Interval{Every: time.Hour}}}, "nothing to run"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := (&Scheduler{Jobs: tt.jobs}).start()
			if err == nil {
				t.Fatal("start accepted the jobs")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %q, want it to say %q", err, tt.want)
			}
		})
	}
}

// A state file that does not parse is refused rather than read as nothing
// remembered, since that would fire every interval job at once.
func TestStartRefusesAStateFileItCannotRead(t *testing.T) {
	state := filepath.Join(t.TempDir(), "state.json")
	if err := os.WriteFile(state, []byte("not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	s := &Scheduler{
		Jobs:      []Job{{Name: "a", Trigger: Interval{Every: time.Hour}, Run: func(context.Context) error { return nil }}},
		StatePath: state,
	}
	if err := s.start(); err == nil || !strings.Contains(err.Error(), "does not parse") {
		t.Errorf("start = %v, want a refusal naming the file", err)
	}
}

// A stop reaches the job in flight and starts no more. Every interval job
// is due at once on a first start, so one interrupt during the first
// would otherwise leave the rest to run to completion. Here the first job
// cancels the context it was given, the way Ctrl-C cancels the daemon's
// while a run is in flight: the second, due at the same moment, is not
// started, and stays due so a restart runs it.
func TestAStopDuringAJobStartsNoMoreJobs(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	second := &counting{}
	var log bytes.Buffer
	s := &Scheduler{
		Jobs: []Job{
			{Name: "first", Trigger: Interval{Every: time.Hour}, Run: func(ctx context.Context) error {
				cancel()
				return ctx.Err()
			}},
			{Name: "second", Trigger: Interval{Every: time.Hour}, Run: second.run},
		},
		Now: (&clock{t: at(9, 0)}).now,
		Log: &log,
	}
	mustStart(t, s)
	s.tick(ctx)

	if second.runs != 0 {
		t.Errorf("the second job ran %d times after the first job's stop, want 0", second.runs)
	}
	if !s.due["second"].Equal(at(9, 0)) {
		t.Errorf("the second job is due %v, want still %v so a restart runs it", s.due["second"], at(9, 0))
	}
	if !strings.Contains(log.String(), "job second: due, not started: stopping") {
		t.Errorf("the log does not say why the second job was not started:\n%s", log.String())
	}
}

// A job that outruns its interval is not owed the firings its own run
// covered, and is due again the moment it finishes: the next due time is
// counted from the firing, before the run, not from when the run
// returned. An hourly job whose run takes ninety minutes has its next
// firing half an hour in the past when it returns, so the next tick runs
// it again, once, and the firing after that is an hour from then.
func TestAJobThatOutrunsItsIntervalIsDueAgainWhenItFinishes(t *testing.T) {
	c := &clock{t: at(9, 0)}
	runs := 0
	s := &Scheduler{
		Jobs: []Job{{Name: "hourly", Trigger: Interval{Every: time.Hour}, Run: func(context.Context) error {
			runs++
			c.t = c.t.Add(90 * time.Minute)
			return nil
		}}},
		Now: c.now,
	}
	mustStart(t, s)

	next := s.tick(context.Background())
	if runs != 1 {
		t.Fatalf("the first tick ran the job %d times, want 1", runs)
	}
	if want := at(10, 0); !next.Equal(want) {
		t.Errorf("next due after a run from 09:00 to 10:30 = %v, want %v, an hour after the firing", next, want)
	}

	next = s.tick(context.Background())
	if runs != 2 {
		t.Errorf("the tick at 10:30 ran the job %d times in all, want 2: it was due again at 10:00", runs)
	}
	if want := at(11, 30); !next.Equal(want) {
		t.Errorf("next due after the second run = %v, want %v", next, want)
	}
}

// A firing is written to the state file before the job runs, so a run
// that takes the process down is not fired again on every restart. The
// job reads the file from inside its run and finds itself already there.
func TestAFiringIsRememberedBeforeTheJobRuns(t *testing.T) {
	state := filepath.Join(t.TempDir(), "state.json")
	var seen map[string]time.Time
	s := &Scheduler{
		Jobs: []Job{{Name: "crasher", Trigger: Interval{Every: time.Hour}, Run: func(context.Context) error {
			seen = readState(t, state)
			return nil
		}}},
		StatePath: state,
		Now:       (&clock{t: at(9, 0)}).now,
	}
	mustStart(t, s)
	s.tick(context.Background())
	if !seen["crasher"].Equal(at(9, 0)) {
		t.Errorf("from inside its run the job found the state file holding %v, want its own firing at %v already written", seen, at(9, 0))
	}
}

// A machine that slept through a firing notices it on waking. The
// scheduler sleeps in stretches no longer than its wake bound and reads
// the clock after each, so a job due at seven on a machine that slept
// from eleven to nine runs when it wakes at nine rather than when a timer
// armed at eleven for eight hours runs down, at five in the afternoon:
// the monotonic clock a timer counts does not run while the machine
// sleeps. The sleep is staged by moving the clock past the firing while
// the scheduler waits.
func TestAWakeAfterASleepThroughAFiringIsNoticed(t *testing.T) {
	c := &clock{t: at(23, 0)}
	ran := make(chan struct{}, 1)
	s := &Scheduler{
		Jobs: []Job{{Name: "morning", Trigger: mustCron(t, "0 7 * * *"), Run: func(context.Context) error {
			ran <- struct{}{}
			return nil
		}}},
		Now:  c.now,
		wake: time.Millisecond,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()

	select {
	case <-ran:
		t.Fatal("the job ran at eleven, before seven")
	case <-time.After(20 * time.Millisecond):
	}
	c.set(at(9, 0).AddDate(0, 0, 1))
	select {
	case <-ran:
	case <-time.After(2 * time.Second):
		t.Fatal("2s after the clock reached nine the job due at seven had not run: the scheduler was still on the timer it armed at eleven")
	}

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after its context was cancelled")
	}
}

// Housekeeping is first in line, not ahead of every schedule: on a
// restart it is due an hour after its last remembered pass, and a
// schedule missed in the meantime runs at once without waiting for it.
// Remembered at ten to nine, housekeeping is not due at nine; the hourly
// schedule remembered at seven is, and is the only job the first tick
// runs.
func TestAnOverdueScheduleDoesNotWaitForHousekeepingOnARestart(t *testing.T) {
	state := filepath.Join(t.TempDir(), "state.json")
	writeState(t, state, map[string]time.Time{HousekeepingJob: at(8, 50), "hourly": at(7, 0)})

	var order []string
	ran := func(name string) func(context.Context) error {
		return func(context.Context) error {
			order = append(order, name)
			return nil
		}
	}
	s := &Scheduler{
		Jobs: []Job{
			{Name: HousekeepingJob, Trigger: Interval{Every: HousekeepingEvery}, Run: ran(HousekeepingJob)},
			{Name: "hourly", Trigger: Interval{Every: time.Hour}, Run: ran("hourly")},
		},
		StatePath: state,
		Now:       (&clock{t: at(9, 0)}).now,
	}
	mustStart(t, s)
	next := s.tick(context.Background())
	if strings.Join(order, ",") != "hourly" {
		t.Errorf("the first tick ran %v, want only the overdue schedule", order)
	}
	if want := at(9, 50); !next.Equal(want) {
		t.Errorf("next due = %v, want housekeeping at %v", next, want)
	}
}

// slept is the reading time.Now gives on waking from a sleep: the wall
// clock has moved on by wall since base, and the monotonic clock, which
// does not count while the machine sleeps, by only running. time.Now
// packs both clocks into one Time and offers no way to move them apart,
// so the monotonic reading is set through the field that holds it. The
// result is checked against what the package documents: Sub between two
// readings that both carry a monotonic reading uses the monotonic clock,
// and between two stripped of it the wall clock, so a layout the helper
// no longer matches fails here rather than passing the test for nothing.
func slept(t *testing.T, base time.Time, wall, running time.Duration) time.Time {
	t.Helper()
	if !strings.Contains(base.String(), " m=") {
		t.Fatalf("base %v carries no monotonic reading", base)
	}
	woke := base.Add(wall)
	monotonic := func(at *time.Time) reflect.Value {
		f := reflect.ValueOf(at).Elem().FieldByName("ext")
		return reflect.NewAt(f.Type(), unsafe.Pointer(f.UnsafeAddr())).Elem()
	}
	monotonic(&woke).SetInt(monotonic(&base).Int() + int64(running))
	if got := woke.Sub(base); got != running {
		t.Fatalf("by the monotonic clock the wake is %v after base, want %v", got, running)
	}
	if got := woke.Round(0).Sub(base.Round(0)); got != wall {
		t.Fatalf("by the wall clock the wake is %v after base, want %v", got, wall)
	}
	return woke
}

// The wake after a sleep reaches interval jobs too, which is housekeeping
// and every "every" schedule. An interval's next firing is the firing
// plus the interval, and a firing read from time.Now carries a monotonic
// reading that Add keeps and After then compares, and the monotonic clock
// does not run while the machine sleeps: an hourly job fired at eleven
// was, on a wake at seven, still an hour from due by the clock the
// comparison used, while a cron job, whose next firing is built with
// time.Date and carries no such reading, ran. The scheduler reads its
// clock stripped of the monotonic reading, so every comparison is between
// wall clocks. The sleep is a reading eight hours on by the wall clock
// and a minute on by the monotonic one.
func TestAnIntervalJobDueDuringASleepRunsOnWake(t *testing.T) {
	base := time.Now()
	c := &clock{t: base}
	job := &counting{}
	s := &Scheduler{
		Jobs: []Job{{Name: "hourly", Trigger: Interval{Every: time.Hour}, Run: job.run}},
		Now:  c.now,
	}
	mustStart(t, s)
	s.tick(context.Background())
	if job.runs != 1 {
		t.Fatalf("the first tick ran the job %d times, want 1", job.runs)
	}

	c.set(slept(t, base, 8*time.Hour, time.Minute))
	next := s.tick(context.Background())
	if job.runs != 2 {
		t.Errorf("on a wake eight hours on by the wall clock and a minute on by the monotonic clock, the hourly job had run %d times in all, want 2: it was due seven hours ago", job.runs)
	}
	if want := base.Add(9 * time.Hour).Round(0); !next.Equal(want) {
		t.Errorf("next due = %v, want an hour after the wake %v", next, want)
	}
}

// A job whose trigger names no next firing is left idle, not fired on
// every tick. Cron.Next answers the zero time when no date it names lies
// within the years it searches, and the zero time is not after any now:
// a job that reached it was due on every tick and its wait was nothing,
// a hot loop. The twenty-ninth of February, 0 0 29 2 *, fired on
// 2096-02-29 is the case: the next is 2104-02-29, eight years on, which
// a search of five years did not reach. It runs once and is next due in
// 2104.
func TestAJobForTheLeapDayFiredIn2096IsDueIn2104(t *testing.T) {
	state := filepath.Join(t.TempDir(), "state.json")
	writeState(t, state, map[string]time.Time{"leap": time.Date(2092, time.February, 29, 0, 0, 0, 0, time.UTC)})
	c := &clock{t: time.Date(2096, time.February, 29, 0, 0, 0, 0, time.UTC)}
	job := &counting{}
	s := &Scheduler{
		Jobs:      []Job{{Name: "leap", Trigger: mustCron(t, "0 0 29 2 *"), Run: job.run}},
		StatePath: state,
		Now:       c.now,
	}
	mustStart(t, s)
	var next time.Time
	for i := 0; i < 5; i++ {
		next = s.tick(context.Background())
		c.t = c.t.Add(time.Minute)
	}
	if job.runs != 1 {
		t.Errorf("five ticks from 2096-02-29 ran the job %d times, want 1", job.runs)
	}
	if want := time.Date(2104, time.February, 29, 0, 0, 0, 0, time.UTC); !next.Equal(want) {
		t.Errorf("next due = %v, want %v", next, want)
	}
}

// And a trigger that names no next firing at all: the twenty-ninth of
// February on a Sunday, 0 0 29 2 */7, falls on 2088-02-29 and next on
// 2128-02-29, forty years on, beyond any search. The job fired in 2088
// runs once, is logged idle once, is not due again, and with nothing due
// ever the wait is a full stretch rather than nothing.
func TestAJobWhoseTriggerNamesNoNextFiringIsLeftIdle(t *testing.T) {
	c := &clock{t: time.Date(2088, time.February, 28, 23, 59, 0, 0, time.UTC)}
	job := &counting{}
	var log bytes.Buffer
	s := &Scheduler{
		Jobs: []Job{{Name: "leap sunday", Trigger: mustCron(t, "0 0 29 2 */7"), Run: job.run}},
		Now:  c.now,
		Log:  &log,
		wake: 30 * time.Millisecond,
	}
	mustStart(t, s)
	if next := s.tick(context.Background()); !next.Equal(time.Date(2088, time.February, 29, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("next due before the firing = %v, want 2088-02-29", next)
	}

	c.t = time.Date(2088, time.February, 29, 0, 0, 0, 0, time.UTC)
	var next time.Time
	for i := 0; i < 5; i++ {
		next = s.tick(context.Background())
		c.t = c.t.Add(time.Minute)
	}
	if job.runs != 1 {
		t.Errorf("five ticks from 2088-02-29 ran the job %d times, want 1: nothing is due after it", job.runs)
	}
	if !next.IsZero() {
		t.Errorf("next due = %v, want the zero time: nothing is due ever", next)
	}
	if n := strings.Count(log.String(), "idle"); n != 1 {
		t.Errorf("the log says idle %d times, want once:\n%s", n, log.String())
	}

	began := time.Now()
	if err := s.wait(context.Background(), next); err != nil {
		t.Fatalf("wait: %v", err)
	}
	if slept := time.Since(began); slept < 30*time.Millisecond {
		t.Errorf("with nothing due ever, wait returned after %v, want the full stretch of 30ms", slept)
	}
}

// A submitted firing is handed over before it is remembered. A process
// that dies between the two then hands it over again, where the other
// order would lose it.
func TestASubmittedFiringIsHandedOverBeforeItIsRemembered(t *testing.T) {
	state := filepath.Join(t.TempDir(), "state.json")
	submitted := 0
	s := &Scheduler{
		Jobs: []Job{{Name: "prices", Trigger: Interval{Every: time.Hour}, Submit: func(context.Context) (string, error) {
			submitted++
			if _, err := os.Stat(state); err == nil {
				t.Error("the firing was remembered before it was handed over")
			}
			return "queued as job 1", nil
		}}},
		StatePath: state,
		Now:       (&clock{t: at(9, 0)}).now,
	}
	mustStart(t, s)
	s.tick(context.Background())
	s.tick(context.Background())
	if submitted != 1 || !readState(t, state)["prices"].Equal(at(9, 0)) {
		t.Errorf("submitted %d times and remembered %v, want once at %v", submitted, readState(t, state), at(9, 0))
	}
}
