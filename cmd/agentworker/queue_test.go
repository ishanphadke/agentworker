package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/jobs"
	"github.com/ishanphadke/agentworker/internal/mcp/mcptest"
	"github.com/ishanphadke/agentworker/internal/server"
)

// killable is a real "agentworker up" in a process of its own, which is
// the only kind a test can stop the way a power cut does.
type killable struct {
	api
	kill, stop func()
}

func startKillable(t *testing.T, home string) killable {
	t.Helper()
	cmd, stop, log := startUpProcessLogged(t, home)
	token, err := os.ReadFile(filepath.Join(home, tokenName))
	if err != nil {
		t.Fatal(err)
	}
	return killable{
		api:  api{t: t, base: listening.FindStringSubmatch(log())[1], token: strings.TrimSpace(string(token))},
		stop: stop,
		kill: func() {
			// SIGKILL, so nothing in the daemon gets to tidy up.
			if err := cmd.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			cmd.Wait()
		},
	}
}

// submit asks for a run and returns the job it was saved as.
func (a api) submit(body string) server.Job {
	a.t.Helper()
	status, got := a.call("POST", "/runs", body)
	if status != http.StatusAccepted {
		a.t.Fatalf("POST /runs: status %d, want 202\n%s", status, got)
	}
	var j server.Job
	if err := json.Unmarshal([]byte(got), &j); err != nil {
		a.t.Fatal(err)
	}
	return j
}

// until polls a job until it has the status, and returns it.
func (a api) until(id int64, status string) server.Job {
	a.t.Helper()
	var j server.Job
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		a.json("GET", fmt.Sprintf("/jobs/%d", id), "", &j)
		if j.Status == status {
			return j
		}
		time.Sleep(20 * time.Millisecond)
	}
	a.t.Fatalf("job %d is %s after 30s, want %s\nreason: %s\nstdout:\n%s\nstderr:\n%s", id, j.Status, status, j.Reason, j.Stdout, j.Stderr)
	return j
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("after 30s: %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// slowDef is one mounted tool call that takes as long as it is told to,
// standing in for a booking: a call the world sees and the daemon may not
// live to record.
const slowDef = `
version: v1
name: slow
entry: act
state:
  ms: integer
  fake_sleep: string
nodes:
  act: { kind: tool, tool: fake_sleep, args: { ms: ms } }
`

// writeCountedMCP mounts the fake server with extra appended to its entry,
// and returns how many fake_sleep calls have reached it. The count is the
// server's own, across every daemon that started one, so it says what the
// world saw rather than what the daemon recorded.
func writeCountedMCP(t *testing.T, home, extra string) func() int {
	t.Helper()
	seen := filepath.Join(t.TempDir(), "calls.log")
	script := fmt.Sprintf("exec '%s' %s 2>>'%s'", os.Args[0], mcptest.Arg, seen)
	writeFile(t, home, mcpName, fmt.Sprintf("mcp:\n  fake:\n    command: sh\n    args: [\"-c\", %q]\n%s", script, extra))
	return func() int {
		log, _ := os.ReadFile(seen)
		return strings.Count(string(log), "call "+mcptest.Sleep)
	}
}

// The acceptance for e3.7, over a real SIGKILL. The daemon dies inside a
// tool call with two jobs waiting behind it. The next daemon runs the two
// waiting jobs, does not make the call again, and says what it is unsure
// of. Only a person's answer makes the call a second time.
func TestAForcedStopKeepsWaitingJobsAndAsksBeforeRepeatingACall(t *testing.T) {
	home := t.TempDir()
	writeSchedule(t, home, "schedules: []\n")
	calls := writeCountedMCP(t, home, "")
	slow, shout := write(t, "slow.yaml", slowDef), write(t, "shout.yaml", shoutDef)

	d := startKillable(t, home)
	acting := d.submit(`{"definition":` + quoted(slow) + `,"set":["ms=2000"],"allow":["fake_sleep"]}`)
	waiting := []server.Job{
		d.submit(`{"definition":` + quoted(shout) + `,"set":["parts=[\"one\"]"],"allow":["uppercase"]}`),
		d.submit(`{"definition":` + quoted(shout) + `,"set":["parts=[\"two\"]"],"allow":["uppercase"]}`),
	}
	eventually(t, "the daemon never made the call", func() bool { return calls() == 1 })
	d.kill()

	d = startKillable(t, home)
	for i, want := range []string{`"ONE"`, `"TWO"`} {
		if j := d.until(waiting[i].ID, "done"); !strings.Contains(j.Stdout, want) || j.Thread != waiting[i].Thread {
			t.Errorf("a job that was waiting ended as %+v, want its own thread and %s", j, want)
		}
	}
	asking := d.until(acting.ID, "interrupted")
	for _, want := range []string{`fake_sleep({"ms":2000})`, "may already have happened"} {
		if !strings.Contains(asking.Reason, want) {
			t.Errorf("the job does not say %q:\n%s", want, asking.Reason)
		}
	}
	if n := calls(); n != 1 {
		t.Errorf("the interrupted call was made %d times with nobody asked, want 1", n)
	}

	// Its thread is held, so nothing else can be run on top of the doubt.
	if status, body := d.call("POST", "/runs", `{"definition":`+quoted(slow)+`,"thread":`+quoted(acting.Thread)+`}`); status != http.StatusConflict {
		t.Errorf("a new run on the interrupted thread: status %d, want 409\n%s", status, body)
	}

	var answered server.Job
	d.json("POST", fmt.Sprintf("/jobs/%d/answer", acting.ID), `{"action":"continue"}`, &answered)
	if j := d.until(acting.ID, "done"); !strings.Contains(j.Stdout, `fake_sleep = "woke"`) {
		t.Errorf("the continued run did not finish its work:\n%s\n%s", j.Stdout, j.Stderr)
	}
	if n := calls(); n != 2 {
		t.Errorf("the call was made %d times, want the cut-off one and the one that was approved", n)
	}
	d.stop()
}

// The same kill during a tool the machine says is safe to repeat: nobody
// is asked, and the run finishes on its own.
func TestAForcedStopDuringARepeatableCallCarriesOn(t *testing.T) {
	home := t.TempDir()
	writeSchedule(t, home, "schedules: []\n")
	calls := writeCountedMCP(t, home, "    repeatable: [fake_sleep]\n")

	d := startKillable(t, home)
	j := d.submit(`{"definition":` + quoted(write(t, "slow.yaml", slowDef)) + `,"set":["ms=1500"],"allow":["fake_sleep"]}`)
	eventually(t, "the daemon never made the call", func() bool { return calls() == 1 })
	d.kill()

	d = startKillable(t, home)
	if got := d.until(j.ID, "done"); got.Attempts != 2 || !strings.Contains(got.Stdout, `fake_sleep = "woke"`) {
		t.Errorf("the job ended as %+v, want it finished on its second start", got)
	}
	if n := calls(); n != 2 {
		t.Errorf("the call was made %d times, want 2", n)
	}
	d.stop()
}

// stepsDef does a tool call, then a model call, then a tool call.
const stepsDef = `
version: v1
name: steps
entry: count
state:
  a: integer
  b: integer
  sum: integer
  summary: string
  result: string
nodes:
  count: { kind: tool, tool: add, args: { a: a, b: b }, routes: [next] }
  think:
    kind: model
    model: fast
    prompt: Summarize the release.
    output_schema:
      type: object
      properties:
        summary: { type: string }
      required: [summary]
    outputs:
      summary: summary
    routes: [next]
  shout: { kind: tool, tool: uppercase, args: { text: summary } }
edges:
  count: { next: think }
  think: { next: shout }
`

// A run killed during a model call goes on from its last checkpoint: what
// was done stays done, and it goes on under the rules it was asked for
// with. The record of those is removed here, which is the crash that
// lands between a run's first checkpoint and that record, and the deny in
// the request has to hold all the same.
func TestAForcedStopDuringAModelCallContinuesUnderTheSameRules(t *testing.T) {
	var calls atomic.Int32
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
			return
		}
		chunk, _ := json.Marshal(map[string]any{"choices": []any{map[string]any{"index": 0, "delta": map[string]any{"content": `{"summary":"ok"}`}}}})
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", chunk)
	}))
	t.Cleanup(model.Close)

	home := t.TempDir()
	writeSchedule(t, home, "schedules: []\n")
	d := startKillable(t, home)
	j := d.submit(`{"definition":` + quoted(write(t, "steps.yaml", stepsDef)) + `,"model_url":` + quoted(model.URL) +
		`,"set":["a=1","b=2"],"allow":["add"],"deny":["uppercase"]}`)
	eventually(t, "the run never reached its model", func() bool { return calls.Load() == 1 })
	d.kill()

	db, err := sql.Open("sqlite", filepath.Join(home, checkpointsName))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`DELETE FROM thread_options WHERE thread_id = ?`, j.Thread); err != nil {
		t.Fatal(err)
	}
	db.Close()

	d = startKillable(t, home)
	got := d.until(j.ID, "failed")
	if !strings.Contains(got.Stderr, "denied") {
		t.Errorf("the continued run was not denied uppercase:\n%s\n%s", got.Stdout, got.Stderr)
	}
	if tools := spanTools(t, home, j.Thread); strings.Join(tools, " ") != "add uppercase" {
		t.Errorf("spans = %v, want add made once, before the kill, and uppercase denied after", tools)
	}
	if n := calls.Load(); n != 2 {
		t.Errorf("the model was called %d times, want the cut-off call and one more", n)
	}
	d.stop()
}

// leaveRunning saves a job and marks it running starts times over, which
// is what a daemon that died that often during it leaves.
func leaveRunning(t *testing.T, home string, spec jobs.Spec, payload any, starts int) int64 {
	t.Helper()
	s, err := jobs.Open(filepath.Join(home, jobsName))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()
	if spec.Payload, err = json.Marshal(payload); err != nil {
		t.Fatal(err)
	}
	j, err := s.Submit(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	for i := range starts {
		if i > 0 {
			if err := s.Requeue(ctx, j.ID); err != nil {
				t.Fatal(err)
			}
		}
		if _, ok, err := s.Claim(ctx); !ok || err != nil {
			t.Fatalf("Claim: %v %v", ok, err)
		}
	}
	return j.ID
}

// A daemon can die after the work and before the job says so. The thread's
// own checkpoint settles it, whichever way the run had gone, and nothing
// is done twice.
func TestAJobWhoseThreadGotFurtherIsSettledByTheThread(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)
	run := func(thread string) server.RunRequest {
		return server.RunRequest{Definition: path, Thread: thread, Set: []string{`parts=["hi"]`}}
	}
	spec := func(thread, kind string) jobs.Spec { return jobs.Spec{Thread: thread, Kind: kind, Definition: path} }
	cli := func(want int, args ...string) {
		t.Helper()
		var out, errs strings.Builder
		if code := runAgent(args, &out, &errs); code != want {
			t.Fatalf("%v exited %d, want %d\n%s\n%s", args, code, want, out.String(), errs.String())
		}
	}
	start := func(thread string, want int, flags ...string) {
		t.Helper()
		cli(want, append(append([]string{"run", "--home", home, "--thread", thread, "--set", `parts=["hi"]`}, flags...), path)...)
	}

	start("finished", 0, "--allow", "uppercase")
	start("parked", exitParked)
	start("unanswered", exitParked)
	start("answered", exitParked)
	cli(0, "resume", "--home", home, path, "answered", "approve")

	at := 2
	approve := server.ResumeRequest{Definition: path, Route: "approve", At: &at}
	finished := leaveRunning(t, home, spec("finished", kindRun), run("finished"), 1)
	parked := leaveRunning(t, home, spec("parked", kindRun), run("parked"), 1)
	unanswered := leaveRunning(t, home, spec("unanswered", kindResume), approve, 1)
	answered := leaveRunning(t, home, spec("answered", kindResume), approve, 1)
	unstarted := leaveRunning(t, home, spec("unstarted", kindRun), run("unstarted"), 1)

	a := backendServer(t, home)
	a.until(finished, "done")
	a.until(parked, "parked")
	a.until(unanswered, "done")
	a.until(answered, "done")
	a.until(unstarted, "parked")
	for _, thread := range []string{"finished", "unanswered", "answered"} {
		ran := 0
		var spans []server.Span
		a.json("GET", "/threads/"+thread+"/spans", "", &spans)
		for _, s := range spans {
			if s.Tool == "uppercase" {
				ran++
			}
		}
		if ran != 1 {
			t.Errorf("thread %s has %d uppercase spans, want 1", thread, ran)
		}
	}
}

// A job that has taken the daemon down each time it ran is not started a
// fourth time, and abandoning it ends its thread.
func TestAJobThatKeepsStoppingTheDaemonIsAskedAbout(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)
	id := leaveRunning(t, home, jobs.Spec{Thread: "crasher", Kind: kindRun, Definition: path},
		server.RunRequest{Definition: path, Thread: "crasher", Set: []string{`parts=["hi"]`}}, maxStarts)

	// Where it got to: started, and in the middle of something.
	g, err := load(path)
	if err != nil {
		t.Fatal(err)
	}
	cp, err := engine.OpenSQLite(filepath.Join(home, checkpointsName))
	if err != nil {
		t.Fatal(err)
	}
	defer cp.Close()
	if _, err := (&engine.Executor{Graph: g, Checkpointer: cp}).Start(context.Background(), "crasher", engine.Writes{"parts": []any{"hi"}}); err != nil {
		t.Fatal(err)
	}

	a := backendServer(t, home)
	if j := a.until(id, "interrupted"); !strings.Contains(j.Reason, "started 3 times") {
		t.Errorf("reason = %q", j.Reason)
	}

	// The command lists it with what to type, and takes the answer.
	var out, errs strings.Builder
	if code := run([]string{"jobs", "--home", home}, &out, &errs); code != 0 || !strings.Contains(out.String(), fmt.Sprintf("agentworker jobs abandon %d", id)) {
		t.Errorf("jobs exited %d\n%s\n%s", code, out.String(), errs.String())
	}
	if code := run([]string{"jobs", "--home", home, "abandon", fmt.Sprint(id)}, &out, &errs); code != 0 {
		t.Fatalf("jobs abandon exited %d\n%s", code, errs.String())
	}
	a.until(id, "abandoned")
	latest, err := cp.Latest(context.Background(), "crasher")
	if err != nil || latest.Status != engine.StatusCancelled {
		t.Errorf("the abandoned job's thread is %+v (err %v), want it cancelled", latest, err)
	}
	if code := run([]string{"jobs", "--home", home, "continue", fmt.Sprint(id)}, &out, &errs); code != 1 {
		t.Errorf("a second answer exited %d, want 1", code)
	}
}

// An answer from the command line, which is another process, reaches a
// daemon that is idle.
func TestAnAnswerFromTheCommandLineWakesTheDaemon(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)
	id := leaveRunning(t, home, jobs.Spec{Thread: "again", Kind: kindRun, Definition: path},
		server.RunRequest{Definition: path, Thread: "again", Set: []string{`parts=["hi"]`}, Allow: []string{"uppercase"}}, maxStarts)
	a := backendServer(t, home)
	a.until(id, "interrupted")
	var out, errs strings.Builder
	if code := run([]string{"jobs", "--home", home, "continue", fmt.Sprint(id)}, &out, &errs); code != 0 {
		t.Fatalf("jobs continue exited %d\n%s", code, errs.String())
	}
	if j := a.until(id, "done"); !strings.Contains(j.Stdout, `"HI"`) {
		t.Errorf("stdout:\n%s", j.Stdout)
	}
}

// A run cannot be continued under a definition that is not the one it was
// started under.
func TestAnInterruptedRunIsNotContinuedUnderAChangedDefinition(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)
	g, err := load(path)
	if err != nil {
		t.Fatal(err)
	}
	cp, err := engine.OpenSQLite(filepath.Join(home, checkpointsName))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := (&engine.Executor{Graph: g, Checkpointer: cp}).Start(context.Background(), "old", engine.Writes{"parts": []any{"hi"}}); err != nil {
		t.Fatal(err)
	}
	cp.Close()
	id := leaveRunning(t, home, jobs.Spec{Thread: "old", Kind: kindRun, Definition: path},
		server.RunRequest{Definition: path, Thread: "old", Allow: []string{"uppercase"}}, 1)
	if err := os.WriteFile(path, []byte(strings.Replace(shoutDef, "      text: brief", "      text: result", 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	a := backendServer(t, home)
	if j := a.until(id, "failed"); !strings.Contains(j.Stderr, "has changed since") {
		t.Errorf("stderr:\n%s", j.Stderr)
	}
}

// A clean stop leaves what was waiting in line, and the next daemon runs
// it. The job in flight is told to stop and says it was cancelled.
func TestACleanStopLeavesWaitingJobsWaiting(t *testing.T) {
	reached := make(chan struct{}, 1)
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		reached <- struct{}{}
		<-r.Context().Done()
	}))
	t.Cleanup(model.Close)
	home := t.TempDir()
	writeSchedule(t, home, "schedules: []\n")
	d, a, _ := startUp(t, home)
	inFlight := a.submit(`{"definition":` + quoted(write(t, "slow.yaml", modelDef)) + `,"model_url":` + quoted(model.URL) + `}`)
	waiting := a.submit(`{"definition":` + quoted(write(t, "shout.yaml", shoutDef)) + `,"set":["parts=[\"later\"]"],"allow":["uppercase"]}`)
	<-reached
	if code, _, stderr := d.stop(); code != 0 {
		t.Fatalf("up exited %d\n%s", code, stderr)
	}

	d, a, _ = startUp(t, home)
	defer d.stop()
	if j := a.until(waiting.ID, "done"); !strings.Contains(j.Stdout, `"LATER"`) || j.Attempts != 1 {
		t.Errorf("the waiting job ended as %+v", j)
	}
	a.until(inFlight.ID, "cancelled")
}

// What the schedule fires goes through the same line as what the API is
// asked for, so the two never run at once.
func TestScheduledRunsAreJobs(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", strings.Replace(shoutDef, "  shout:\n    kind: tool\n    tool: uppercase\n    args:\n      text: brief\n", "  shout:\n    kind: function\n    fn: assemble_brief\n    args:\n      parts: parts\n", 1))
	writeSchedule(t, home, "schedules:\n  - name: prices\n    every: 1h\n    definition: "+path+"\n")
	d, a, _ := startUp(t, home)
	defer d.stop()
	d.waitFor("job prices: queued as job")
	var list []server.Job
	eventually(t, "the scheduled jobs never ended", func() bool {
		a.json("GET", "/jobs", "", &list)
		ended := 0
		for _, j := range list {
			if j.Finished != nil {
				ended++
			}
		}
		return ended == 2
	})
	if list[0].Schedule != "prices" || list[0].Priority != "scheduled" || list[1].Schedule != "housekeeping" || list[1].Status != "done" {
		t.Errorf("jobs = %+v", list)
	}
}

// A job that panics is one failed job, and the next still runs.
func TestAPanickingJobDoesNotStopTheQueue(t *testing.T) {
	store, err := jobs.Open(filepath.Join(t.TempDir(), jobsName))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	q := newWorkQueue(t.TempDir(), store, engine.NewMemoryCheckpointer(), newBroker(), io.Discard, io.Discard)
	ran := 0
	q.housekeeping = func(context.Context) error {
		if ran++; ran == 1 {
			panic("bad job")
		}
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	first, _ := store.Submit(ctx, jobs.Spec{Kind: kindHousekeeping})
	second, _ := store.Submit(ctx, jobs.Spec{Kind: kindHousekeeping})
	q.start(ctx)
	defer func() { cancel(); <-q.done }()
	if j, err := q.Wait(ctx, first.ID); err != nil || j.Status != jobs.Failed || !strings.Contains(j.Stderr, "bad job") {
		t.Errorf("the panicking job = %+v, %v", j, err)
	}
	if j, err := q.Wait(ctx, second.ID); err != nil || j.Status != jobs.Done {
		t.Errorf("the next job = %+v, %v", j, err)
	}
}
