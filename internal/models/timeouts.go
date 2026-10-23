package models

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"
)

// DefaultFirstTokenTimeout bounds how long a chat completion may go
// without its first token when Timeouts.FirstToken is unset.
//
// The wait before the first token is prompt processing, and on a local
// model that grows with the conversation. Measured cold at 16k tokens of
// context, bench-ornith-35b took 8.8 seconds to its first token and
// bench-gemma-4-31b took 68. Prefill grows at least linearly with the
// prompt, so the slower of the two needs over two minutes at 32k and
// around nine at 128k, before any cost of loading the model. Ten minutes
// clears a 128k prompt on the slowest model measured. It is also double
// the five-minute total that used to bound the whole response, so no
// call that finished under the old bound can fail this one.
const DefaultFirstTokenTimeout = 10 * time.Minute

// DefaultIdleTimeout bounds the gap between two chunks of a streamed
// answer once tokens have started arriving, when Timeouts.Idle is unset.
//
// A healthy server sends a chunk every few tens of milliseconds while it
// generates, so ordinary prose never comes near this. The long gaps a
// healthy server does leave are the ones where it holds tokens back:
// Ollama buffers a tool call until it has parsed the whole call, so a
// large argument, such as a file being written, arrives as one chunk
// after all of it has been generated. Five minutes is the old total
// bound, which every one of those responses already fitted inside, so a
// gap that ran under the old bound runs under this one too.
const DefaultIdleTimeout = 5 * time.Minute

// FirstTokenTimeoutEnv and IdleTimeoutEnv are the environment variables
// TimeoutsFromEnv reads, each a Go duration such as "15m" or "90s".
//
// They are environment variables for the reason APIKeyEnv gives for the
// key: how long a model may take is a fact about the machine and the
// model it runs, not about a workflow, so it belongs neither in a shared
// definition nor in a thread's saved options, where a resume on a faster
// machine would inherit a slower machine's patience.
const (
	FirstTokenTimeoutEnv = "AGENTWORKER_MODEL_FIRST_TOKEN_TIMEOUT"
	IdleTimeoutEnv       = "AGENTWORKER_MODEL_IDLE_TIMEOUT"
)

// Timeouts bounds one chat completion by phase rather than as a whole.
//
// A single total deadline cannot tell a slow model from a dead one: a
// long prompt on a large local model can spend minutes before the first
// token and minutes more generating, and a total long enough for that is
// long enough to hide a server that stopped answering. Two bounds can:
//
//   - FirstToken bounds the wait from sending the request to the first
//     token, which is prompt processing. For a request answered whole the
//     first token is the first byte of the body, so it bounds the whole
//     generation, which is why agent turns stream.
//   - Idle bounds each gap between tokens once they are arriving.
//
// A token here is an SSE data line on a stream and a read of any bytes
// on a whole body. SSE comment lines do not count, so a server that sends
// keepalive comments while it works is still held to both bounds.
//
// Cancelling the request's context ends it at once whatever either bound
// says. A zero field takes its default.
type Timeouts struct {
	FirstToken time.Duration
	Idle       time.Duration
}

// TimeoutsFromEnv reads FirstTokenTimeoutEnv and IdleTimeoutEnv. A
// variable unset or empty leaves its field zero, which is the default. A
// value that is not a positive duration is an error rather than a
// default, since a typo silently restoring the default is the failure
// the variable was set to prevent.
func TimeoutsFromEnv() (Timeouts, error) {
	first, err := durationFromEnv(FirstTokenTimeoutEnv)
	if err != nil {
		return Timeouts{}, err
	}
	idle, err := durationFromEnv(IdleTimeoutEnv)
	if err != nil {
		return Timeouts{}, err
	}
	return Timeouts{FirstToken: first, Idle: idle}, nil
}

func durationFromEnv(name string) (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s=%q: %w", name, raw, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("%s=%q: the bound must be positive", name, raw)
	}
	return d, nil
}

func (t Timeouts) firstToken() time.Duration {
	if t.FirstToken <= 0 {
		return DefaultFirstTokenTimeout
	}
	return t.FirstToken
}

func (t Timeouts) idle() time.Duration {
	if t.Idle <= 0 {
		return DefaultIdleTimeout
	}
	return t.Idle
}

// TimeoutError reports which of a completion's bounds ended it and how
// long it had waited. Idle is false for the first-token bound.
type TimeoutError struct {
	Idle  bool
	After time.Duration
}

func (e *TimeoutError) Error() string {
	if e.Idle {
		return fmt.Sprintf("the stream went quiet for %s after tokens had started arriving: the server stopped sending without ending the answer (%s raises this bound)", shortDuration(e.After), IdleTimeoutEnv)
	}
	return fmt.Sprintf("no first token after %s: the server took the request and sent nothing back (a long prompt on a slow local model can take this long; %s raises this bound)", shortDuration(e.After), FirstTokenTimeoutEnv)
}

// Timeout reports true, which is how net.Error and the errors that wrap
// it say a deadline was the cause.
func (e *TimeoutError) Timeout() bool { return true }

// shortDuration drops the trailing zero units time.Duration prints, so
// ten minutes reads "10m" rather than "10m0s".
func shortDuration(d time.Duration) string {
	s := d.String()
	if strings.HasSuffix(s, "m0s") {
		s = strings.TrimSuffix(s, "0s")
	}
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	return s
}

// watchdog enforces Timeouts on one request by cancelling its context
// with a *TimeoutError as the cause, so whatever the transport was
// blocked in returns and explain can say which bound it was.
//
// One timer serves both phases: armed for the first token, and re-armed
// for the idle bound on every token. deadline is what makes a stale
// firing harmless. A token can arrive just as the timer fires, and Reset
// then schedules a second firing rather than cancelling the first, so the
// first has to see that the deadline it was armed for has moved and do
// nothing.
type watchdog struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	idle   time.Duration

	mu       sync.Mutex
	timer    *time.Timer
	flowing  bool
	deadline time.Time
}

func (t Timeouts) watch(parent context.Context) (context.Context, *watchdog) {
	ctx, cancel := context.WithCancelCause(parent)
	first := t.firstToken()
	w := &watchdog{ctx: ctx, cancel: cancel, idle: t.idle()}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.deadline = time.Now().Add(first)
	w.timer = time.AfterFunc(first, func() { w.fire(first) })
	return ctx, w
}

func (w *watchdog) fire(first time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if time.Now().Before(w.deadline) {
		return
	}
	if w.flowing {
		w.cancel(&TimeoutError{Idle: true, After: w.idle})
		return
	}
	w.cancel(&TimeoutError{After: first})
}

// progress records a token: the first-token bound is met, and the idle
// bound starts again from now.
func (w *watchdog) progress() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.flowing = true
	w.deadline = time.Now().Add(w.idle)
	w.timer.Reset(w.idle)
}

func (w *watchdog) stop() {
	w.timer.Stop()
	w.cancel(nil)
}

// explain replaces an error the watchdog caused with the bound that
// caused it. The transport carries the cause inside its own account,
// which differs by where the request was when the bound ran out ("Post
// <url>: ..." while sending, "reading response: ..." after), so the same
// stall would read differently by phase. An error the watchdog did not
// cause, the caller's own cancellation included, passes through.
func (w *watchdog) explain(err error) error {
	var te *TimeoutError
	if errors.As(context.Cause(w.ctx), &te) {
		return te
	}
	return err
}

// progressReader reports every read that returned bytes, which is what a
// token is on a body that arrives whole.
type progressReader struct {
	r        io.Reader
	progress func()
}

func (p progressReader) Read(b []byte) (int, error) {
	n, err := p.r.Read(b)
	if n > 0 {
		p.progress()
	}
	return n, err
}
