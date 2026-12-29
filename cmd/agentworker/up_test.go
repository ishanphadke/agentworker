package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/server"
)

// api is a client for one daemon: a base URL and the token to send.
type api struct {
	t     *testing.T
	base  string
	token string
}

// call makes one request, with the token unless it is empty, and returns
// the status and the body.
func (a api) call(method, path, body string) (int, string) {
	a.t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, a.base+path, rd)
	if err != nil {
		a.t.Fatal(err)
	}
	if a.token != "" {
		req.Header.Set("Authorization", "Bearer "+a.token)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		a.t.Fatal(err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		a.t.Fatal(err)
	}
	return res.StatusCode, string(data)
}

// json makes the request and decodes the body into v, failing on any
// status but 200.
func (a api) json(method, path, body string, v any) {
	a.t.Helper()
	status, got := a.call(method, path, body)
	if status != http.StatusOK {
		a.t.Fatalf("%s %s: status %d\n%s", method, path, status, got)
	}
	if err := json.Unmarshal([]byte(got), v); err != nil {
		a.t.Fatalf("%s %s: response is not the JSON expected: %v\n%s", method, path, err, got)
	}
}

// backendServer is the real handler over the real backend, as "up" wires
// it, served by httptest so the test needs no port and no token file.
func backendServer(t *testing.T, home string) api {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	b, queue, closeStores, err := daemonBackend(home, "", filepath.Join(home, tokenName), newBroker(), io.Discard, io.Discard)
	if err != nil {
		t.Fatalf("daemonBackend: %v", err)
	}
	queue.start(ctx)
	t.Cleanup(func() {
		cancel()
		<-queue.done
		closeStores()
	})
	const token = "test-token"
	h, err := server.New(b, token)
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	ts := httptest.NewServer(h)
	t.Cleanup(ts.Close)
	return api{t: t, base: ts.URL, token: token}
}

// upDaemon is "up" running over a home in the background.
type upDaemon struct {
	t         *testing.T
	cancel    context.CancelFunc
	done      chan int
	out, errs syncBuffer
}

var listening = regexp.MustCompile(`listening on (http://[^,]+), token in (.+)\n`)

// startUp runs "up" over home on a loopback port of the system's choosing
// and waits for it to say where it listens.
func startUp(t *testing.T, home string) (*upDaemon, api, string) {
	t.Helper()
	return startUpWith(t, upOptions{home: home, addr: "127.0.0.1:0"})
}

// startUpWith is startUp over the options given, for a test whose point
// is one of them.
func startUpWith(t *testing.T, o upOptions) (*upDaemon, api, string) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	d := &upDaemon{t: t, cancel: cancel, done: make(chan int, 1)}
	go func() {
		d.done <- serveDaemon(ctx, o, &d.out, &d.errs)
	}()

	deadline := time.Now().Add(30 * time.Second)
	for {
		select {
		case code := <-d.done:
			t.Fatalf("up exited %d before listening\nstdout:\n%s\nstderr:\n%s", code, d.out.String(), d.errs.String())
		default:
		}
		if m := listening.FindStringSubmatch(d.out.String()); m != nil {
			data, err := os.ReadFile(m[2])
			if err != nil {
				t.Fatalf("reading the token the daemon named: %v", err)
			}
			return d, api{t: t, base: m[1], token: strings.TrimSpace(string(data))}, m[2]
		}
		if time.Now().After(deadline) {
			t.Fatalf("after 30s up has not said where it listens:\n%s\n%s", d.out.String(), d.errs.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// waitFor polls the daemon's output until it says want, or fails with
// what it did say.
func (d *upDaemon) waitFor(want string) {
	d.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !strings.Contains(d.out.String(), want) {
		select {
		case code := <-d.done:
			d.t.Fatalf("up exited %d before saying %q\nstdout:\n%s\nstderr:\n%s", code, want, d.out.String(), d.errs.String())
		default:
		}
		if time.Now().After(deadline) {
			d.t.Fatalf("after 30s up has not said %q:\n%s", want, d.out.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// stop ends the daemon and hands back its exit code and output.
func (d *upDaemon) stop() (code int, stdout, stderr string) {
	d.t.Helper()
	d.cancel()
	select {
	case code := <-d.done:
		return code, d.out.String(), d.errs.String()
	case <-time.After(45 * time.Second):
		d.t.Fatal("up did not stop after its context was cancelled")
		return 0, "", ""
	}
}

// An address other than loopback is refused before anything is written
// or opened: no token file appears, and the refusal names the flag.
func TestUpRefusesANonLoopbackAddressWithoutTheFlag(t *testing.T) {
	home := t.TempDir()
	var stdout, stderr bytes.Buffer
	code := serveDaemon(context.Background(), upOptions{home: home, addr: "0.0.0.0:0"}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
	}
	for _, want := range []string{"refusing to bind 0.0.0.0:0", "--allow-remote"} {
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("stderr does not say %q:\n%s", want, stderr.String())
		}
	}
	if _, err := os.Stat(filepath.Join(home, tokenName)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a refused bind wrote the token file (stat err = %v)", err)
	}
	if stdout.Len() != 0 {
		t.Errorf("a refused bind wrote to stdout:\n%s", stdout.String())
	}
}

// refusedDaemon runs "up" over o and returns its exit code and output,
// for a test whose point is that it refuses. The context is bounded, so
// a daemon that is not refused fails the test where it was expected to
// refuse rather than serving until the whole run times out.
func refusedDaemon(t *testing.T, o upOptions) (code int, stdout, stderr string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var out, errs syncBuffer
	code = serveDaemon(ctx, o, &out, &errs)
	if ctx.Err() != nil {
		t.Fatalf("up stayed up for 30s, want it refused\nstdout:\n%s\nstderr:\n%s", out.String(), errs.String())
	}
	return code, out.String(), errs.String()
}

// startUpProcess re-execs this binary as a real second "agentworker up"
// over home and waits until it says where it listens. A separate
// process is the whole point: the holder file skips this pid, since a
// second handle inside one process is the previous-handle-mid-close
// case it is not about. It is interrupted and reaped when the test
// ends.
func startUpProcess(t *testing.T, home string) (*exec.Cmd, func()) {
	t.Helper()
	cmd, stop, _ := startUpProcessLogged(t, home)
	return cmd, stop
}

// startUpProcessLogged is startUpProcess for a test that reads what the
// daemon printed.
func startUpProcessLogged(t *testing.T, home string) (*exec.Cmd, func(), func() string) {
	t.Helper()
	outPath := filepath.Join(t.TempDir(), "up.stdout")
	outFile, err := os.Create(outPath)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], cliSubprocessArg, "up", "--home", home, "--addr", "127.0.0.1:0")
	cmd.Stdout = outFile
	cmd.Stderr = outFile
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		cmd.Process.Signal(os.Interrupt)
		cmd.Wait()
	}
	t.Cleanup(func() {
		stop()
		cmd.Process.Kill()
		cmd.Wait()
		outFile.Close()
	})

	deadline := time.Now().Add(30 * time.Second)
	for {
		out, _ := os.ReadFile(outPath)
		if strings.Contains(string(out), "listening on") {
			return cmd, stop, func() string {
				out, _ := os.ReadFile(outPath)
				return string(out)
			}
		}
		if cmd.ProcessState != nil {
			t.Fatalf("the first daemon exited before it listened:\n%s", out)
		}
		if time.Now().After(deadline) {
			t.Fatalf("the first daemon did not listen in time:\n%s", out)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// readDaemonHolder reads the holder file the daemon leaves in the home.
func readDaemonHolder(t *testing.T, home string) (pid int, command string, ok bool) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(home, daemonHolderName))
	if errors.Is(err, fs.ErrNotExist) {
		return 0, "", false
	}
	if err != nil {
		t.Fatal(err)
	}
	var h struct {
		PID     int    `json:"pid"`
		Command string `json:"command"`
	}
	if err := json.Unmarshal(data, &h); err != nil {
		t.Fatalf("the holder file is not the holder's JSON: %v\n%s", err, data)
	}
	return h.PID, h.Command, true
}

// One daemon per home, across a real process boundary. Two of them are
// not two clients of one machine: each runs the same schedule.yaml
// against the same schedule-state.json, each housekeeps the same
// stores, and each serves the same token on whatever address it was
// given, so only a default-port collision was stopping the common case.
// The second is refused naming the first by pid and command, and the
// home is free again once the first stops.
func TestTwoDaemonsCannotShareOneHome(t *testing.T) {
	home := t.TempDir()
	writeSchedule(t, home, "schedules: []\n")
	first, stopFirst := startUpProcess(t, home)

	pid, command, ok := readDaemonHolder(t, home)
	if !ok || pid != first.Process.Pid {
		t.Fatalf("holder = %d %q, want the first daemon's pid %d", pid, command, first.Process.Pid)
	}

	code, stdout, stderr := refusedDaemon(t, upOptions{home: home, addr: "127.0.0.1:0"})
	if code != 1 {
		t.Fatalf("a second daemon over the same home exited %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	for _, want := range []string{"home " + home + " is held by", fmt.Sprintf("pid %d", first.Process.Pid), daemonHolderName} {
		if !strings.Contains(stderr, want) {
			t.Errorf("the refusal does not say %q:\n%s", want, stderr)
		}
	}
	if strings.Contains(stdout, "listening on") {
		t.Errorf("the second daemon served anyway:\n%s", stdout)
	}
	if got, _, _ := readDaemonHolder(t, home); got != first.Process.Pid {
		t.Errorf("the refused daemon took the holder file: pid %d", got)
	}

	// A clean stop gives the home back, so the next daemon starts.
	stopFirst()
	if _, _, ok := readDaemonHolder(t, home); ok {
		t.Error("the first daemon left its holder file behind")
	}
	d, _, _ := startUp(t, home)
	if pid, _, ok := readDaemonHolder(t, home); !ok || pid != os.Getpid() {
		t.Errorf("holder = %d, want this process %d", pid, os.Getpid())
	}
	d.stop()
	if _, _, ok := readDaemonHolder(t, home); ok {
		t.Error("a stopped daemon left its holder file behind")
	}
}

// A holder naming a process that is gone is a crash, not a lock: the
// daemon that left it is not running the schedule or serving anything,
// so the next start takes the home rather than refusing on a dead pid.
func TestUpHealsAHolderLeftByADeadDaemon(t *testing.T) {
	home := t.TempDir()
	writeSchedule(t, home, "schedules: []\n")
	// A pid no process has: the os allocates them well below this.
	stale := []byte(`{"pid":2147480000,"command":"agentworker up --home ` + home + `"}`)
	if err := os.WriteFile(filepath.Join(home, daemonHolderName), stale, 0o600); err != nil {
		t.Fatal(err)
	}

	d, _, _ := startUp(t, home)
	if pid, _, ok := readDaemonHolder(t, home); !ok || pid != os.Getpid() {
		t.Errorf("holder = %d, want the stale one replaced by this process %d", pid, os.Getpid())
	}
	d.stop()
}

// A home other users of the machine can write to is refused before
// anything is bound or written. The token's whole argument is that only
// this user can put a file there, and in a directory others can write
// to they can replace it with a token they know, whatever mode the
// daemon wrote it with. MkdirAll leaves a directory that is already
// there as it found it, so the mode is checked and not only set.
func TestUpRefusesAHomeOtherUsersCanWriteTo(t *testing.T) {
	home := t.TempDir()
	writeSchedule(t, home, "schedules: []\n")
	if err := os.Chmod(home, 0o777); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(home, 0o700) })

	code, stdout, stderr := refusedDaemon(t, upOptions{home: home, addr: "127.0.0.1:0"})
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	for _, want := range []string{home, "0777", "writable by other users", "chmod 700 " + home} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr does not say %q:\n%s", want, stderr)
		}
	}
	if _, err := os.Stat(filepath.Join(home, tokenName)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a refused home wrote the token file (stat err = %v)", err)
	}
	if stdout != "" {
		t.Errorf("a refused home wrote to stdout:\n%s", stdout)
	}

	// The same home at 0700 is the one that is accepted, so the test
	// pins the mode and not the path.
	if err := os.Chmod(home, 0o700); err != nil {
		t.Fatal(err)
	}
	d, _, _ := startUp(t, home)
	d.stop()
}

// A token file that is a symbolic link is refused by the daemon, not
// just by the function: a link others could plant points it at a token
// they chose, and the mode check would land on the target.
func TestUpRefusesASymlinkedTokenFile(t *testing.T) {
	home := t.TempDir()
	writeSchedule(t, home, "schedules: []\n")
	planted := filepath.Join(t.TempDir(), "planted")
	if err := os.WriteFile(planted, []byte("sneaky-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(planted, filepath.Join(home, tokenName)); err != nil {
		t.Fatal(err)
	}

	code, stdout, stderr := refusedDaemon(t, upOptions{home: home, addr: "127.0.0.1:0"})
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	for _, want := range []string{"symbolic link", planted} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr does not say %q:\n%s", want, stderr)
		}
	}
	if strings.Contains(stdout, "listening on") {
		t.Errorf("the daemon served under the planted token:\n%s", stdout)
	}
}

// The token is written beside models.yaml, 0600, on the first start and
// read back on the next; the scheduler runs in the process; the API
// answers with the token and refuses without it; and a stop ends it
// cleanly.
func TestUpWritesTheTokenAndRunsTheSchedulerInProcess(t *testing.T) {
	home := t.TempDir()
	writeSchedule(t, home, "schedules: []\n")

	d, client, tokenPath := startUp(t, home)
	if tokenPath != filepath.Join(home, tokenName) {
		t.Errorf("token in %s, want it beside models.yaml at %s", tokenPath, filepath.Join(home, tokenName))
	}
	info, err := os.Stat(tokenPath)
	if err != nil {
		t.Fatalf("stat token: %v", err)
	}
	if mode := info.Mode().Perm(); mode != 0o600 {
		t.Errorf("token file mode = %04o, want 0600", mode)
	}
	if len(client.token) != 64 {
		t.Errorf("token %q is %d characters, want 64", client.token, len(client.token))
	}

	var sched server.Schedule
	client.json("GET", "/schedule", "", &sched)
	if sched.Path != filepath.Join(home, schedulesName) || len(sched.Schedules) != 0 {
		t.Errorf("schedule = %+v, want the empty file in the home", sched)
	}

	anon := client
	anon.token = ""
	if status, body := anon.call("GET", "/schedule", ""); status != http.StatusUnauthorized || !strings.Contains(body, tokenPath) {
		t.Errorf("without the token: status %d, want 401 naming %s\n%s", status, tokenPath, body)
	}

	// Housekeeping is due at once on a first start, so its first pass is
	// what shows the scheduler ticking in this process. Waited for rather
	// than assumed, since the stop reaches a job in flight.
	d.waitFor("job housekeeping: done")

	code, stdout, stderr := d.stop()
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	for _, want := range []string{"scheduling 1 jobs from " + filepath.Join(home, schedulesName), "job housekeeping: running", "stopped"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("stdout does not say %q, so the scheduler did not run in the process:\n%s", want, stdout)
		}
	}
	// One process, one word for its end. "schedule run" prints it when
	// its loop ends and "up" embeds that command whole, so a line of
	// the daemon's own would be the second.
	if n := strings.Count(stdout, "stopped"); n != 1 {
		t.Errorf("stdout says \"stopped\" %d times, want once:\n%s", n, stdout)
	}

	d2, client2, _ := startUp(t, home)
	defer d2.stop()
	if client2.token != client.token {
		t.Errorf("second start serves token %q, want the first start's %q", client2.token, client.token)
	}
}

// A run over the API gets the daemon's context, which is what the
// README promises and what nothing else in the suite tells apart from a
// fresh one: with context.Background() in its place every other test
// still passes, because every other run finishes on its own.
//
// The run here does not. Its model node's server answers only when
// released, so the run is inside the model call when the daemon is
// stopped, and the stop is the only thing that can end it. What comes
// back is the run cancelled and checkpointed, with the exit code the
// command would have given, over the connection the client was still
// holding. This is the same shape as the scheduler's own stop test, one
// surface over.
func TestUpStopsARunInFlightOverTheAPI(t *testing.T) {
	reached := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached <- struct{}{}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(release) })
		srv.Close()
	})

	home := t.TempDir()
	writeSchedule(t, home, "schedules: []\n")
	path := write(t, "slow.yaml", modelDef)
	d, client, _ := startUp(t, home)

	// The request is made by hand rather than through the client's
	// helpers, since those report a failure on the test's goroutine and
	// this one is not on it.
	type answer struct {
		status int
		body   string
		err    error
	}
	answered := make(chan answer, 1)
	go func() {
		body := `{"definition":` + quoted(path) + `,"model_url":` + quoted(srv.URL) + `,"thread":"in-flight"}`
		req, err := http.NewRequest("POST", client.base+"/runs?wait=true", strings.NewReader(body))
		if err != nil {
			answered <- answer{err: err}
			return
		}
		req.Header.Set("Authorization", "Bearer "+client.token)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			answered <- answer{err: err}
			return
		}
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		answered <- answer{status: res.StatusCode, body: string(data), err: err}
	}()

	select {
	case <-reached:
	case a := <-answered:
		t.Fatalf("the run answered (status %d, err %v) before it reached its model server\n%s", a.status, a.err, a.body)
	case <-time.After(30 * time.Second):
		t.Fatal("the run did not reach its model server")
	}

	stopped := time.Now()
	code, stdout, stderr := d.stop()
	t.Logf("up returned %v after the stop", time.Since(stopped).Round(time.Millisecond))
	if code != 0 {
		t.Errorf("exit code = %d, want 0: a stop is not a failure\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if strings.Contains(stderr, "still in flight after") {
		t.Errorf("the stop waited out the shutdown grace, so the run did not hear it:\n%s", stderr)
	}

	var a answer
	select {
	case a = <-answered:
	case <-time.After(30 * time.Second):
		t.Fatal("the run's request never answered, so the stop did not reach it")
	}
	if a.err != nil {
		t.Fatalf("the run's request failed: %v", a.err)
	}
	if a.status != http.StatusOK {
		t.Fatalf("the run answered %d, want 200\n%s", a.status, a.body)
	}
	var rep server.Report
	if err := json.Unmarshal([]byte(a.body), &rep); err != nil {
		t.Fatalf("the run's answer is not a report: %v\n%s", err, a.body)
	}
	if rep.Exit != 1 {
		t.Errorf("exit = %d, want 1: a cancelled run is a run that did not finish\nstdout:\n%s\nstderr:\n%s", rep.Exit, rep.Stdout, rep.Stderr)
	}
	if !strings.Contains(rep.Stderr, "ended cancelled") {
		t.Errorf("the report does not say the run was cancelled:\nstdout:\n%s\nstderr:\n%s", rep.Stdout, rep.Stderr)
	}
}

// Bound past loopback, the 401 does not name the token file. On this
// machine the path is a hint to a person who could read it out of "ps"
// anyway, and off it the same line hands an unauthenticated stranger
// the OS user's name and the layout of their home. Nothing else about
// the refusal changes.
func TestUpKeepsTheTokenPathOutOfARemoteRefusal(t *testing.T) {
	home := t.TempDir()
	writeSchedule(t, home, "schedules: []\n")

	// Every interface, since a test cannot make "localhost" resolve
	// somewhere else and this is the other way to a socket that is not
	// on loopback. A machine that will not allow it skips.
	probe, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Skipf("this machine will not bind 0.0.0.0, so a non-loopback daemon cannot be started: %v", err)
	}
	probe.Close()

	d, client, tokenPath := startUpWith(t, upOptions{home: home, addr: "0.0.0.0:0", allowRemote: true})
	defer d.stop()

	anon := client
	anon.token = ""
	status, body := anon.call("GET", "/schedule", "")
	if status != http.StatusUnauthorized {
		t.Fatalf("status %d, want 401\n%s", status, body)
	}
	if !strings.Contains(body, "missing or wrong bearer token") {
		t.Errorf("the refusal does not say what was wrong:\n%s", body)
	}
	for _, leak := range []string{tokenPath, home, tokenName} {
		if strings.Contains(body, leak) {
			t.Errorf("a refusal off loopback leaks %q:\n%s", leak, body)
		}
	}
	// The token still works, so what changed is the hint and not the
	// auth.
	if status, body := client.call("GET", "/schedule", ""); status != http.StatusOK {
		t.Errorf("with the token: status %d, want 200\n%s", status, body)
	}
}

// What "schedule run" refuses, "up" refuses with the same words, and does
// not stay up serving the API with no heartbeat.
func TestUpRefusesWhatScheduleRunRefuses(t *testing.T) {
	home := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var stdout, stderr syncBuffer
	code := serveDaemon(ctx, upOptions{home: home, addr: "127.0.0.1:0"}, &stdout, &stderr)
	if ctx.Err() != nil {
		t.Fatalf("up stayed up for 30s with no schedule.yaml, want it to stop\nstdout:\n%s\nstderr:\n%s", stdout.String(), stderr.String())
	}
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\nstderr:\n%s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "no "+schedulesName+" in "+home) {
		t.Errorf("stderr does not carry the scheduler's refusal:\n%s", stderr.String())
	}
}

// The whole loop over the real handler and the real stores: a run over
// the API parks on the default ask, the inbox lists it, a resume with
// approve finishes it through the same dispatch, and the trace shows the
// answered ask. Every one of those is the function the command calls.
func TestUpServesTheInboxApprovesAParkedThreadAndReadsSpans(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)
	client := backendServer(t, home)

	var run server.Report
	client.json("POST", "/runs?wait=true", `{"definition":`+quoted(path)+`,"set":["parts=[\"hello, world\"]"]}`, &run)
	if run.Exit != exitParked {
		t.Fatalf("run exit = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", run.Exit, exitParked, run.Stdout, run.Stderr)
	}
	if !strings.HasPrefix(run.Thread, "shout-") {
		t.Errorf("run thread = %q, want one derived from the graph's name", run.Thread)
	}
	if !strings.Contains(run.Stdout, "thread "+run.Thread+" is waiting for a person") {
		t.Errorf("run stdout does not carry the parked report:\n%s", run.Stdout)
	}

	var asks []server.Ask
	client.json("GET", "/inbox?definition="+path, "", &asks)
	if len(asks) != 1 {
		t.Fatalf("inbox lists %d threads, want the parked one\n%+v", len(asks), asks)
	}
	ask := asks[0]
	if ask.Thread != run.Thread || ask.Node != "shout" || ask.Kind != "tool" || ask.Surface != "hello, world" || strings.Join(ask.Routes, "|") != "approve|deny" {
		t.Errorf("inbox entry = %+v", ask)
	}

	anon := client
	anon.token = ""
	if status, body := anon.call("GET", "/inbox?definition="+path, ""); status != http.StatusUnauthorized {
		t.Errorf("inbox without the token: status %d, want 401\n%s", status, body)
	}

	var resumed server.Report
	client.json("POST", "/threads/"+run.Thread+"/resume?wait=true", `{"definition":`+quoted(path)+`,"route":"approve","at":`+fmt.Sprint(ask.Seq)+`}`, &resumed)
	if resumed.Exit != 0 {
		t.Fatalf("resume exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", resumed.Exit, resumed.Stdout, resumed.Stderr)
	}
	for _, want := range []string{"runtime options for thread " + run.Thread, "thread " + run.Thread + " succeeded", `"HELLO, WORLD"`} {
		if !strings.Contains(resumed.Stdout, want) {
			t.Errorf("resume stdout does not say %q:\n%s", want, resumed.Stdout)
		}
	}

	client.json("GET", "/inbox?definition="+path, "", &asks)
	if len(asks) != 0 {
		t.Errorf("inbox still lists %+v after the approval", asks)
	}

	var spans []server.Span
	client.json("GET", "/threads/"+run.Thread+"/spans", "", &spans)
	answered := false
	for _, s := range spans {
		if s.Thread != run.Thread {
			t.Errorf("span for another thread in the trace: %+v", s)
		}
		if s.Tool == "uppercase" && s.Verdict == "ask" && s.Ask != nil && s.Ask.Approved {
			answered = true
			if s.Rule != nil {
				t.Errorf("the default ask carries a rule %q, want null", *s.Rule)
			}
			if s.Surface != "hello, world" {
				t.Errorf("ask span surface = %q", s.Surface)
			}
		}
	}
	if !answered {
		t.Errorf("the trace has no approved ask for uppercase:\n%+v", spans)
	}

	// A stale answer is refused by Approve, through the same guard the
	// command reaches, and the report carries its words.
	client.json("POST", "/runs?wait=true", `{"definition":`+quoted(path)+`,"thread":"named","set":["parts=[\"again\"]"]}`, &run)
	if run.Thread != "named" || run.Exit != exitParked {
		t.Fatalf("named run = %+v", run)
	}
	client.json("POST", "/threads/named/resume?wait=true", `{"definition":`+quoted(path)+`,"route":"approve","at":0}`, &resumed)
	if resumed.Exit != 1 || !strings.Contains(resumed.Stderr, "answering thread named") {
		t.Errorf("a stale answer: exit %d\nstderr:\n%s", resumed.Exit, resumed.Stderr)
	}

	// A runtime key in the body is a flag passed, reported as such in the
	// options block and refused where "agent resume" would refuse it,
	// before the answer is recorded.
	var overridden server.Report
	client.json("POST", "/threads/named/resume?wait=true", `{"definition":`+quoted(path)+`,"route":"approve","models":"/no/models.yaml"}`, &overridden)
	if overridden.Exit != 1 || !strings.Contains(overridden.Stderr, "model configuration /no/models.yaml") {
		t.Errorf("an override the command refuses: exit %d\nstderr:\n%s", overridden.Exit, overridden.Stderr)
	}
	if !strings.Contains(overridden.Stdout, "from the command line") || !strings.Contains(overridden.Stdout, "/no/models.yaml") {
		t.Errorf("the options block does not report the override:\n%s", overridden.Stdout)
	}
	client.json("GET", "/inbox?definition="+path, "", &asks)
	if len(asks) != 1 || asks[0].Thread != "named" {
		t.Errorf("a refused resume changed the inbox: %+v", asks)
	}

	var validated server.Report
	client.json("GET", "/validate?definition="+path, "", &validated)
	if validated.Exit != 0 || !strings.Contains(validated.Stdout, path+" is valid") {
		t.Errorf("validate = %+v", validated)
	}
}

// A run over the API is "agent run" with the same flags: an allow rule in
// the request lets the same call through unattended, and a definition
// that does not load is refused in the loader's words with exit 1.
func TestUpRunsWithTheRequestsFlags(t *testing.T) {
	home := t.TempDir()
	path := write(t, "shout.yaml", shoutDef)
	client := backendServer(t, home)

	var run server.Report
	client.json("POST", "/runs?wait=true", `{"definition":`+quoted(path)+`,"set":["parts=[\"ship it\"]"],"allow":["uppercase(ship*)"]}`, &run)
	if run.Exit != 0 || !strings.Contains(run.Stdout, `"SHIP IT"`) {
		t.Errorf("allowed run = %+v", run)
	}

	var missing server.Report
	client.json("POST", "/runs?wait=true", `{"definition":"/no/such.yaml"}`, &missing)
	if missing.Exit != 1 || missing.Thread != "" || !strings.Contains(missing.Stderr, "/no/such.yaml: no such file") {
		t.Errorf("missing definition run = %+v", missing)
	}

	status, body := client.call("GET", "/inbox?definition=/no/such.yaml", "")
	if status != http.StatusInternalServerError || !strings.Contains(body, "/no/such.yaml: no such file") {
		t.Errorf("inbox under a missing definition: status %d\n%s", status, body)
	}
}

func quoted(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}
