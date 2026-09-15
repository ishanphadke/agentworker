package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
)

// nightlyDef is a graph a schedule can run bare: one function node that
// takes no input and asks no permission, so it succeeds with no --set and
// no rules, which is all a scheduled run has.
const nightlyDef = `
version: v1
name: nightly
entry: note

state:
  digest: string

nodes:
  note:
    kind: function
    fn: record_empty_window
`

// gateDef parks at once: its entry is a human node, so a scheduled run of
// it exits parked rather than succeeding or failing.
const gateDef = `
version: v1
name: gate
entry: approver

state:
  digest: string

nodes:
  approver:
    kind: human
    prompt: Carry on?
    routes: [carry]
  done:
    kind: function
    fn: record_empty_window

edges:
  approver:
    carry: done
`

// brokenDef loads, since an fn no builtin implements is a warning rather
// than a load error, and fails at its first node, so a scheduled run of it
// exits 1.
const brokenDef = `
version: v1
name: broken
entry: boom

nodes:
  boom:
    kind: function
    fn: no_such_builtin
`

// writeSchedule puts a schedule.yaml in home, where "schedule run" looks
// for it when --schedules names none.
func writeSchedule(t *testing.T, home, body string) string {
	t.Helper()
	path := filepath.Join(home, schedulesName)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
	return path
}

// daemon is "schedule run" running over a home in the background. Its
// buffers are read only once it has returned, so nothing reads them while
// it is still writing.
type daemon struct {
	t         *testing.T
	home      string
	cancel    context.CancelFunc
	done      chan int
	out, errs bytes.Buffer
}

func serve(t *testing.T, home string) *daemon {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	d := &daemon{t: t, home: home, cancel: cancel, done: make(chan int, 1)}
	go func() { d.done <- serveSchedules(ctx, scheduleOptions{home: home}, &d.out, &d.errs) }()
	return d
}

// stop ends the daemon and hands back its exit code and output.
func (d *daemon) stop() (code int, stdout, stderr string) {
	d.t.Helper()
	d.cancel()
	select {
	case code := <-d.done:
		return code, d.out.String(), d.errs.String()
	case <-time.After(30 * time.Second):
		d.t.Fatal("schedule run did not stop after its context was cancelled")
		return 0, "", ""
	}
}

// waitForFiring polls the state file under the home until it remembers
// the named job firing, which the scheduler writes the moment the job
// starts. That is how a test observes a scheduled run without reading
// the daemon's output while it is still writing it and without opening
// the stores it holds open: a second handle taken while the daemon is
// writing would contend for the same file. A firing is recorded before
// the job runs, and stop returns only after the job in flight has
// finished, so what the job left behind is read after stop. A daemon
// that exits first fails the test with its output rather than waiting
// out the deadline.
func (d *daemon) waitForFiring(job string) {
	d.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	path := filepath.Join(d.home, scheduleStateName)
	for {
		select {
		case code := <-d.done:
			d.t.Fatalf("schedule run exited %d before %s fired\nstdout:\n%s\nstderr:\n%s", code, job, d.out.String(), d.errs.String())
		default:
		}
		// A partly written file does not parse and reads as not yet.
		var fired map[string]time.Time
		if data, err := os.ReadFile(path); err == nil && json.Unmarshal(data, &fired) == nil && !fired[job].IsZero() {
			return
		}
		if time.Now().After(deadline) {
			d.t.Fatalf("after 30s %s has not fired: %s holds %v", job, scheduleStateName, fired)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// storeThreads lists the home's checkpoint store, once nothing else holds
// it open.
func storeThreads(t *testing.T, home string) []string {
	t.Helper()
	cp, err := engine.OpenSQLite(filepath.Join(home, checkpointsName))
	if err != nil {
		t.Fatalf("opening the checkpoint store: %v", err)
	}
	defer cp.Close()
	threads, err := cp.Threads(context.Background())
	if err != nil {
		t.Fatalf("listing threads: %v", err)
	}
	return threads
}

func TestScheduleDispatch(t *testing.T) {
	tests := []struct {
		name       string
		args       []string
		wantCode   int
		wantStderr string
	}{
		{"no subcommand", []string{"schedule"}, 2, "missing subcommand, want: run"},
		{"unknown subcommand", []string{"schedule", "bogus"}, 2, `unknown subcommand "bogus"`},
		{"run takes no positional arguments", []string{"schedule", "run", "--home", t.TempDir(), "extra"}, 2, "usage: agentworker schedule run"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := run(tt.args, &stdout, &stderr); code != tt.wantCode {
				t.Errorf("exit code = %d, want %d\nstderr:\n%s", code, tt.wantCode, stderr.String())
			}
			if !strings.Contains(stderr.String(), tt.wantStderr) {
				t.Errorf("stderr does not say %q:\n%s", tt.wantStderr, stderr.String())
			}
		})
	}

	var stdout, stderr bytes.Buffer
	if code := run([]string{"help"}, &stdout, &stderr); code != 0 || !strings.Contains(stdout.String(), "schedule run") {
		t.Errorf("help does not list schedule run (exit %d):\n%s", code, stdout.String())
	}
}

// The default file missing is refused rather than read as nothing
// scheduled, and the refusal says where it looked and how to name one. A
// --schedules the user named is refused by its own name, with no hint
// about the default.
func TestScheduleRunRefusesAMissingScheduleFile(t *testing.T) {
	home := t.TempDir()
	var stdout, stderr bytes.Buffer
	if code := serveSchedules(context.Background(), scheduleOptions{home: home}, &stdout, &stderr); code != 1 {
		t.Fatalf("exit code = %d, want 1\nstderr:\n%s", code, stderr.String())
	}
	for _, want := range []string{"no " + schedulesName + " in " + home, "nothing is scheduled", "--schedules"} {
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("stderr does not say %q:\n%s", want, stderr.String())
		}
	}

	stderr.Reset()
	named := filepath.Join(home, "elsewhere.yaml")
	if code := serveSchedules(context.Background(), scheduleOptions{home: home, schedules: named}, &stdout, &stderr); code != 1 {
		t.Fatalf("exit code = %d, want 1\nstderr:\n%s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), named) || strings.Contains(stderr.String(), "nothing is scheduled") {
		t.Errorf("stderr should name the file the user asked for and not the default's hint:\n%s", stderr.String())
	}
}

// A file the scheduler cannot run is refused before anything ticks: one
// that does not parse, and one naming a definition that does not load.
func TestScheduleRunRefusesAScheduleItCannotRun(t *testing.T) {
	home := t.TempDir()
	path := writeSchedule(t, home, "schedules:\n  - {name: a, every: 1h}\n")
	var stdout, stderr bytes.Buffer
	if code := serveSchedules(context.Background(), scheduleOptions{home: home}, &stdout, &stderr); code != 1 {
		t.Fatalf("exit code = %d, want 1\nstderr:\n%s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), path) || !strings.Contains(stderr.String(), "no definition") {
		t.Errorf("stderr does not name the file and what is wrong with it:\n%s", stderr.String())
	}

	stderr.Reset()
	missing := filepath.Join(t.TempDir(), "missing.yaml")
	writeSchedule(t, home, "schedules:\n  - {name: nightly, every: 1h, definition: "+missing+"}\n")
	if code := serveSchedules(context.Background(), scheduleOptions{home: home}, &stdout, &stderr); code != 1 {
		t.Fatalf("exit code = %d, want 1\nstderr:\n%s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), `schedule "nightly"`) || !strings.Contains(stderr.String(), missing) {
		t.Errorf("stderr does not name the schedule and its definition:\n%s", stderr.String())
	}
	if stdout.Len() != 0 {
		t.Errorf("a refused schedule wrote to stdout:\n%s", stdout.String())
	}
}

// The acceptance at the command level: a due schedule runs once, as an
// "agent run" of its definition through the same function, under the
// runtime flags the entry names. An interval with no history is due at
// once. The proof is what the run leaves behind: a thread named for the
// graph, pruned to its last checkpoint by the retention the shared loop
// applies, with the schedule's flags recorded beside it the way "agent
// run" records its own, and a state file remembering both firings.
func TestScheduleRunRunsADueScheduleThroughAgentRun(t *testing.T) {
	home := t.TempDir()
	def := write(t, "nightly.yaml", nightlyDef)
	rules := write(t, "rules.yaml", "allow: []\n")
	models := write(t, "models.yaml", "aliases: {}\n")
	path := writeSchedule(t, home, `
schedules:
  - name: nightly
    every: 1h
    definition: `+def+`
    model_url: http://127.0.0.1:9/v1
    permissions: `+rules+`
    models: `+models+`
`)

	d := serve(t, home)
	d.waitForFiring("nightly")
	code, stdout, stderr := d.stop()
	threads := storeThreads(t, home)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	for _, want := range []string{
		"scheduling 2 jobs from " + path,
		"housekeeping keeps a failed run's checkpoints for 168h0m0s and spans for ever",
		"job housekeeping: running",
		"job nightly: running",
		`running "nightly" as thread nightly-`,
		"succeeded at checkpoint",
		"job nightly: done, next due",
		"stopped",
	} {
		if !strings.Contains(stdout, want) {
			t.Errorf("stdout does not say %q:\n%s", want, stdout)
		}
	}

	if len(threads) != 1 {
		t.Fatalf("the store holds %v, want the one thread the schedule ran", threads)
	}
	thread := threads[0]
	if got := threadCheckpoints(t, home, thread); got != 1 {
		t.Errorf("thread %s holds %d checkpoints, want only its last under report_only", thread, got)
	}

	store, err := openOptions(home)
	if err != nil {
		t.Fatalf("opening the options store: %v", err)
	}
	defer store.Close()
	got, found, err := store.Load(context.Background(), thread)
	if err != nil || !found {
		t.Fatalf("Load(%s) = %v, %v, %v; want the schedule's options recorded", thread, got, found, err)
	}
	want := threadOptions{ModelURL: "http://127.0.0.1:9/v1", Rules: rules, Models: models}
	if got != want {
		t.Errorf("stored options = %+v, want %+v", got, want)
	}

	data, err := os.ReadFile(filepath.Join(home, scheduleStateName))
	if err != nil {
		t.Fatalf("reading the state file: %v", err)
	}
	var fired map[string]time.Time
	if err := json.Unmarshal(data, &fired); err != nil {
		t.Fatalf("the state file does not parse: %v\n%s", err, data)
	}
	for _, job := range []string{"housekeeping", "nightly"} {
		if fired[job].IsZero() {
			t.Errorf("the state file does not remember %s firing:\n%s", job, data)
		}
	}
}

// A run that parks did what it was asked and is waiting, so the job is
// done, and its report says how to answer it. A run that fails is the job
// failing, reported with the exit code, and the scheduler goes on.
func TestScheduleRunReportsAParkedRunAsDoneAndAFailedRunAsFailed(t *testing.T) {
	home := t.TempDir()
	gate := write(t, "gate.yaml", gateDef)
	broken := write(t, "broken.yaml", brokenDef)
	writeSchedule(t, home, `
schedules:
  - {name: gate, every: 1h, definition: `+gate+`}
  - {name: broken, every: 1h, definition: `+broken+`}
`)

	d := serve(t, home)
	// broken is second, so its firing means gate has already run.
	d.waitForFiring("broken")
	code, stdout, stderr := d.stop()
	if code != 0 {
		t.Fatalf("exit code = %d, want 0: one job failing does not fail the scheduler\nstderr:\n%s", code, stderr)
	}

	for _, want := range []string{
		"is waiting for a person",
		"answer it with: agentworker agent resume",
		"job gate: done",
		"job broken: failed: agent run exited 1",
	} {
		if !strings.Contains(stdout, want) {
			t.Errorf("stdout does not say %q:\n%s", want, stdout)
		}
	}
	if strings.Contains(stdout, "job gate: failed") {
		t.Errorf("a parked run was reported as the job failing:\n%s", stdout)
	}
	if !strings.Contains(stderr, "no builtin registered") {
		t.Errorf("stderr does not carry the failed run's own report:\n%s", stderr)
	}
}

// Housekeeping is the first job and runs before any schedule, over the
// stores under the home: a failed run past the default lifetime is
// deleted, a span past the configured span_ttl is deleted, and both are
// reported before the first schedule runs.
func TestScheduleRunHousekeepsBeforeTheFirstSchedule(t *testing.T) {
	home := t.TempDir()
	ctx := context.Background()
	now := time.Now()

	cp, err := engine.OpenSQLite(filepath.Join(home, checkpointsName))
	if err != nil {
		t.Fatalf("opening the checkpoint store: %v", err)
	}
	for _, c := range []*engine.Checkpoint{
		{ThreadID: "stale-failure", Status: engine.StatusFailed, CreatedAt: now.Add(-30 * 24 * time.Hour)},
		{ThreadID: "fresh-failure", Status: engine.StatusFailed, CreatedAt: now.Add(-time.Hour)},
	} {
		if _, err := cp.Save(ctx, c); err != nil {
			t.Fatalf("seeding %s: %v", c.ThreadID, err)
		}
	}
	cp.Close()

	spans, err := observability.OpenSQLiteRecorder(filepath.Join(home, spansName))
	if err != nil {
		t.Fatalf("opening the span store: %v", err)
	}
	for session, at := range map[string]time.Time{"stale": now.Add(-10 * 24 * time.Hour), "fresh": now.Add(-time.Minute)} {
		if _, err := spans.Record(ctx, observability.Span{SessionID: session, Time: at, Tool: "shell", Surface: "ls", Verdict: permissions.VerdictDeny}); err != nil {
			t.Fatalf("seeding span %s: %v", session, err)
		}
	}
	spans.Close()

	def := write(t, "nightly.yaml", nightlyDef)
	writeSchedule(t, home, `
housekeeping:
  span_ttl: 1d
schedules:
  - {name: nightly, every: 1h, definition: `+def+`}
`)

	d := serve(t, home)
	d.waitForFiring("nightly")
	code, stdout, stderr := d.stop()
	threads := storeThreads(t, home)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}

	for _, want := range []string{
		"housekeeping keeps a failed run's checkpoints for 168h0m0s and spans for 24h0m0s",
		"housekeeping: deleted the checkpoints of 1 failed threads older than 168h0m0s: stale-failure",
		"housekeeping: deleted 1 spans older than 24h0m0s",
	} {
		if !strings.Contains(stdout, want) {
			t.Errorf("stdout does not say %q:\n%s", want, stdout)
		}
	}
	if swept, ran := strings.Index(stdout, "housekeeping: deleted"), strings.Index(stdout, "job nightly: running"); swept < 0 || ran < 0 || swept > ran {
		t.Errorf("housekeeping did not report before the first schedule ran:\n%s", stdout)
	}

	if len(threads) != 2 || threads[0] != "fresh-failure" || !strings.HasPrefix(threads[1], "nightly-") {
		t.Errorf("threads = %v, want the fresh failure kept, the stale one gone, and the schedule's run", threads)
	}
}
