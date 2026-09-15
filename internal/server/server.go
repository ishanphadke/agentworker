// Package server is the HTTP layer "agentworker up" serves: JSON over
// HTTP, on loopback by default, behind one bearer token, with every
// endpoint a function the CLI already calls. README.md holds the design;
// cmd/agentworker does the wiring, since the functions live there.
//
// The package adds no logic of its own to what it serves. A Backend is a
// set of functions the composition root hands in, and a handler decodes a
// request into the arguments one of them takes, calls it, and encodes what
// came back. A run over the API is "agent run" with the same flags, and a
// resume is "agent resume", to the letter: the outcome is the exit code
// the command would have given and the text it would have printed. What
// that buys is that a tool call reached over HTTP dispatches through
// tools.ToolRunner.Dispatch because the function it reached builds its
// registry the way the command does, and nothing here could build a
// second one.
package server

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/scheduler"
)

// Backend is what the daemon serves: the CLI's own functions, each handed
// in by cmd/agentworker over the stores the daemon holds open. Every
// field but Events is required; New refuses a Backend with one missing,
// since an endpoint with nothing behind it would answer with a guess.
type Backend struct {
	// Inbox is engine.Pending under the given definition, composed the
	// way "agent list" composes it.
	Inbox func(ctx context.Context, definition string) ([]engine.PendingAsk, error)

	// Spans is the trace, the store "agent spans" reads.
	Spans observability.Reader

	// Run is "agent run" of the request, returning the thread it ran as
	// and the exit code the command would have given. Which context the
	// run gets is the composition root's decision, as it is for the CLI
	// and the scheduler, so none is passed here.
	Run func(r RunRequest, stdout, stderr io.Writer) (thread string, exit int)

	// Resume is "agent resume" of the thread with the request, returning
	// the exit code the command would have given.
	Resume func(thread string, r ResumeRequest, stdout, stderr io.Writer) int

	// Validate is "agent validate" of the request, returning the exit
	// code the command would have given.
	Validate func(r ValidateRequest, stdout, stderr io.Writer) int

	// Schedule is the machine's schedule as the scheduler read it, with
	// the path it was read from.
	Schedule func() (*scheduler.Config, string, error)

	// Events subscribes to what a running thread is doing, and is the
	// one field that may be nil: a daemon built without an event source
	// refuses the stream endpoint rather than holding a connection open
	// that will never carry anything. Every other endpoint answers out
	// of a store or a command, and a missing one could be guessed at; a
	// live stream cannot be.
	//
	// The channel carries the thread's events in the order they
	// happened and is closed when the run ends. ctx is the request's,
	// so the subscription ends when the client goes away, and a
	// publisher must not block on a reader that has left.
	//
	// It is a subscription rather than a lookup because a thread that
	// has not started yet is a thread worth subscribing to: POST /runs
	// holds its connection for the whole run, so watching from the
	// first token means subscribing before the run is asked for.
	Events func(ctx context.Context, thread string) (<-chan Event, error)

	// TokenPath is where the bearer token lives, named in a refusal so
	// the person at the machine can find it. Empty leaves it out of the
	// refusal, which is what the daemon does when it is not bound to
	// loopback: on this machine the path is a hint to someone who could
	// read it from "ps" anyway, and off it the path is the OS user's
	// name and the layout of their home, handed to a stranger who has
	// not authenticated.
	TokenPath string
}

// RunRequest is "agent run" as JSON: the definition and the flags the
// command takes, under the keys schedule.yaml spells them with, so a
// person who has written one has learned the other. Set, Deny, Ask and
// Allow are the repeatable flags, one entry per occurrence, in the
// syntax the flag takes.
type RunRequest struct {
	Definition  string   `json:"definition"`
	Thread      string   `json:"thread,omitempty"`
	Set         []string `json:"set,omitempty"`
	Deny        []string `json:"deny,omitempty"`
	Ask         []string `json:"ask,omitempty"`
	Allow       []string `json:"allow,omitempty"`
	ModelURL    string   `json:"model_url,omitempty"`
	Permissions string   `json:"permissions,omitempty"`
	Models      string   `json:"models,omitempty"`
	MemoryDir   string   `json:"memory_dir,omitempty"`
	MemoryGroup string   `json:"memory_group,omitempty"`
}

// ResumeRequest is "agent resume" as JSON. The five runtime keys are
// pointers because the command tells a flag left out from one passed
// empty, and only the first means inherit what the thread's run used: a
// key absent from the body is a flag left out, and one present, even
// empty, is an override.
type ResumeRequest struct {
	Definition  string   `json:"definition"`
	Route       string   `json:"route"`
	At          *int     `json:"at,omitempty"`
	Set         []string `json:"set,omitempty"`
	Grant       bool     `json:"grant,omitempty"`
	ModelURL    *string  `json:"model_url,omitempty"`
	Permissions *string  `json:"permissions,omitempty"`
	Models      *string  `json:"models,omitempty"`
	MemoryDir   *string  `json:"memory_dir,omitempty"`
	MemoryGroup *string  `json:"memory_group,omitempty"`
}

// ValidateRequest is "agent validate" as a query: the definition and,
// optionally, the models file its aliases are checked against.
type ValidateRequest struct {
	Definition string
	Models     string
}

// Report is what a run, a resume or a validation answers with: the exit
// code the command would have given, with the CLI's meaning (0 succeeded,
// 1 failed, 3 stopped to wait for a person), and what it would have
// printed. Thread is set on a run, naming the thread it ran as.
type Report struct {
	Thread string `json:"thread,omitempty"`
	Exit   int    `json:"exit"`
	Stdout string `json:"stdout"`
	Stderr string `json:"stderr"`
}

// Ask is one waiting thread as the inbox lists it: engine.PendingAsk with
// its kind spelled out and nothing claimed the engine did not resolve.
// Kind is left out for a thread another graph parked, whose node the
// given definition cannot describe, rather than rendered as the zero
// value's name.
type Ask struct {
	Thread  string     `json:"thread"`
	Seq     int        `json:"seq"`
	Node    string     `json:"node"`
	Kind    string     `json:"kind,omitempty"`
	Graph   string     `json:"graph,omitempty"`
	Prompt  string     `json:"prompt,omitempty"`
	Surface string     `json:"surface,omitempty"`
	Routes  []string   `json:"routes,omitempty"`
	Since   time.Time  `json:"since"`
	Expires *time.Time `json:"expires,omitempty"`
	Note    string     `json:"note,omitempty"`
}

// Span is one recorded verdict as the trace lists it, every field
// observability.Span carries. Rule is null exactly when the store holds
// none, which is the default ask having applied with nothing configured
// to name, the case the read path exists to make visible. Durations are
// in Go's own notation ("1.5s").
type Span struct {
	Thread    string      `json:"thread"`
	Seq       int         `json:"seq"`
	Time      time.Time   `json:"time"`
	Tool      string      `json:"tool,omitempty"`
	Surface   string      `json:"surface,omitempty"`
	Verdict   string      `json:"verdict"`
	Rule      *string     `json:"rule"`
	Outcome   string      `json:"outcome,omitempty"`
	Ask       *SpanAnswer `json:"ask,omitempty"`
	Abandoned bool        `json:"abandoned,omitempty"`
	Waited    string      `json:"waited,omitempty"`
	Ref       string      `json:"ref,omitempty"`
}

// SpanAnswer is a person's answer to an ask span.
type SpanAnswer struct {
	Approved bool   `json:"approved"`
	Latency  string `json:"latency"`
}

// Schedule is schedule.yaml as the scheduler read it: the path, the
// housekeeping lifetimes with "never" for a zero one, and each job with
// its trigger rendered the way the file wrote it.
type Schedule struct {
	Path          string        `json:"path"`
	CheckpointTTL string        `json:"checkpoint_ttl"`
	SpanTTL       string        `json:"span_ttl"`
	Schedules     []ScheduleJob `json:"schedules"`
}

// ScheduleJob is one schedule, under the keys the file spells its runtime
// flags with.
type ScheduleJob struct {
	Name        string `json:"name"`
	Trigger     string `json:"trigger"`
	Definition  string `json:"definition"`
	ModelURL    string `json:"model_url,omitempty"`
	MemoryDir   string `json:"memory_dir,omitempty"`
	MemoryGroup string `json:"memory_group,omitempty"`
	Permissions string `json:"permissions,omitempty"`
	Models      string `json:"models,omitempty"`
}

// maxBody bounds a request body. Every body here is a command line as
// JSON, and one larger than this is not one.
const maxBody = 1 << 20

// handler serves the API over a Backend.
type handler struct {
	b     Backend
	token []byte
	mux   *http.ServeMux

	// inFlight names what holds the run slot, and is non-empty for
	// exactly as long as it is held, so the daemon runs one run or
	// resume at a time the way the scheduler does: a second alongside
	// the first would be a second handle on a memory store embedded Dolt
	// locks exclusively. A request that finds the slot held is refused
	// naming what is in it rather than queued behind a run that may take
	// minutes with nothing said. The scheduler's own jobs are not under
	// it, which cmd/agentworker/README.md says, along with what a
	// collision between the two costs.
	//
	// mu guards the field rather than a TryLock on a second mutex
	// standing for the slot. A failed TryLock synchronises nothing, so
	// the loser would read the name while the winner wrote it, which is
	// a data race and a torn string in the refusal it prints. Holding
	// one mutex across both the test and the write also closes the
	// window in which the slot is taken but not yet named.
	mu       sync.Mutex
	inFlight string
}

// New returns the API over b, every request judged against token.
func New(b Backend, token string) (http.Handler, error) {
	switch {
	case b.Inbox == nil:
		return nil, errors.New("server: the Backend has no Inbox")
	case b.Spans == nil:
		return nil, errors.New("server: the Backend has no Spans")
	case b.Run == nil:
		return nil, errors.New("server: the Backend has no Run")
	case b.Resume == nil:
		return nil, errors.New("server: the Backend has no Resume")
	case b.Validate == nil:
		return nil, errors.New("server: the Backend has no Validate")
	case b.Schedule == nil:
		return nil, errors.New("server: the Backend has no Schedule")
	case token == "":
		return nil, errors.New("server: an empty token would let every request through")
	}

	h := &handler{b: b, token: []byte(token), mux: http.NewServeMux()}
	h.mux.HandleFunc("GET /inbox", h.inbox)
	h.mux.HandleFunc("GET /threads/{thread}/spans", h.spans)
	h.mux.HandleFunc("GET /threads/{thread}/stream", h.stream)
	h.mux.HandleFunc("POST /threads/{thread}/resume", h.resume)
	h.mux.HandleFunc("POST /runs", h.run)
	h.mux.HandleFunc("GET /validate", h.validate)
	h.mux.HandleFunc("GET /schedule", h.schedule)
	return h, nil
}

// ServeHTTP checks the token before anything routes, so an unauthenticated
// request learns nothing, not even which paths exist.
func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !h.authorized(r) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="agentworker"`)
		writeError(w, http.StatusUnauthorized, h.refusal())
		return
	}
	h.mux.ServeHTTP(w, r)
}

// refusal is what a request without the token is told: where the token
// is when the Backend named it, and nothing more than that it was wrong
// when it did not.
func (h *handler) refusal() string {
	if h.b.TokenPath == "" {
		return "missing or wrong bearer token"
	}
	return fmt.Sprintf("missing or wrong bearer token: the daemon's is in %s", h.b.TokenPath)
}

// authorized reports whether r carries the token, compared in constant
// time so the comparison itself leaks nothing about it.
func (h *handler) authorized(r *http.Request) bool {
	const prefix = "Bearer "
	auth := r.Header.Get("Authorization")
	if !strings.HasPrefix(auth, prefix) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(strings.TrimSpace(auth[len(prefix):])), h.token) == 1
}

func (h *handler) inbox(w http.ResponseWriter, r *http.Request) {
	definition := r.URL.Query().Get("definition")
	if definition == "" {
		writeError(w, http.StatusBadRequest, "definition is required: a waiting thread's prompt and routes live on the graph, not the checkpoint")
		return
	}
	asks, err := h.b.Inbox(r.Context(), definition)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	out := make([]Ask, 0, len(asks))
	for _, a := range asks {
		out = append(out, askView(a))
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *handler) spans(w http.ResponseWriter, r *http.Request) {
	thread := r.PathValue("thread")
	if err := checkThread(thread); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	spans, err := h.b.Spans.Spans(r.Context(), observability.Filter{SessionID: thread})
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("reading spans: %v", err))
		return
	}
	out := make([]Span, 0, len(spans))
	for _, s := range spans {
		out = append(out, spanView(s))
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *handler) run(w http.ResponseWriter, r *http.Request) {
	var req RunRequest
	if err := decode(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.Definition == "" {
		writeError(w, http.StatusBadRequest, "definition is required")
		return
	}
	// An empty thread is the request asking for one to be derived, which
	// is what leaving --thread off does. A thread that is given has to be
	// one the daemon can put under the home.
	if req.Thread != "" {
		if err := checkThread(req.Thread); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	// The pairing "agent run" checks at parse time, checked where the
	// request is parsed for the same reason.
	if (req.MemoryDir == "") != (req.MemoryGroup == "") {
		writeError(w, http.StatusBadRequest, "memory_dir and memory_group configure memory together: give both or neither")
		return
	}

	release, ok := h.claim(w, "run of "+req.Definition)
	if !ok {
		return
	}
	defer release()

	var stdout, stderr strings.Builder
	thread, exit := h.b.Run(req, &stdout, &stderr)
	writeJSON(w, http.StatusOK, Report{Thread: thread, Exit: exit, Stdout: stdout.String(), Stderr: stderr.String()})
}

func (h *handler) resume(w http.ResponseWriter, r *http.Request) {
	thread := r.PathValue("thread")
	if err := checkThread(thread); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	var req ResumeRequest
	if err := decode(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	switch {
	case req.Definition == "":
		writeError(w, http.StatusBadRequest, "definition is required")
		return
	case req.Route == "":
		writeError(w, http.StatusBadRequest, "route is required: the answer the person gives, one of the routes the inbox lists")
		return
	case req.At != nil && *req.At < 0:
		writeError(w, http.StatusBadRequest, "at names a checkpoint, and a checkpoint is not negative")
		return
	}

	release, ok := h.claim(w, "thread "+thread)
	if !ok {
		return
	}
	defer release()

	var stdout, stderr strings.Builder
	exit := h.b.Resume(thread, req, &stdout, &stderr)
	writeJSON(w, http.StatusOK, Report{Thread: thread, Exit: exit, Stdout: stdout.String(), Stderr: stderr.String()})
}

func (h *handler) validate(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	req := ValidateRequest{Definition: q.Get("definition"), Models: q.Get("models")}
	if req.Definition == "" {
		writeError(w, http.StatusBadRequest, "definition is required")
		return
	}
	var stdout, stderr strings.Builder
	exit := h.b.Validate(req, &stdout, &stderr)
	writeJSON(w, http.StatusOK, Report{Exit: exit, Stdout: stdout.String(), Stderr: stderr.String()})
}

func (h *handler) schedule(w http.ResponseWriter, r *http.Request) {
	cfg, path, err := h.b.Schedule()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, scheduleView(cfg, path))
}

// checkThread refuses a thread id that is not one safe path segment.
//
// A thread id reaches the filesystem. A resume with grant writes the
// thread's durable grants to <home>/grants/<thread>.yaml, so the id is
// the path, and a path joined from it is cleaned: an id with ".." in it
// climbs out of the home and the grant lands wherever it leads, written
// with no rule evaluated, no dispatch, and no span to say it happened.
//
// Go's mux does not settle this. A literal slash splits the path, so
// /threads/a/b/resume matches no pattern and 404s, but %2F is unescaped
// into PathValue, so "..%2F..%2Fpwn" arrives here as "../../pwn" and
// looks like an ordinary id. The hole is older than the API, since
// "agent run --thread" reaches it too, and a person typing their own
// --thread is not the same risk as a socket taking one from whoever
// holds the token, so it is closed here, where the socket is.
//
// One segment of ASCII letters, digits, "-", "_" and ".", and not a
// name made only of dots. That is what the daemon's own ids are (a
// slug of the graph's name, a dash, and eight hex digits, where the
// slug is already reduced to that alphabet), so nothing it generates is
// refused, and it leaves "." and ".." out, which are the two names that
// are directory entries rather than files.
func checkThread(thread string) error {
	const rule = `a thread is one path segment of ASCII letters, digits, "-", "_" and ".", and not a name made only of dots, since it names a file under the home and anything else names one somewhere else`
	if thread == "" {
		return errors.New("thread is required: " + rule)
	}
	dots := true
	for _, r := range thread {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
			dots = false
		case r == '.':
		default:
			return fmt.Errorf("thread %q is not a thread id: %s", thread, rule)
		}
	}
	if dots {
		return fmt.Errorf("thread %q is not a thread id: %s", thread, rule)
	}
	return nil
}

// claim takes the run slot for the caller, or refuses the request naming
// what holds it. The returned release gives it back. what is the name
// the refusal prints and is never empty, since an empty one would read
// as a free slot.
func (h *handler) claim(w http.ResponseWriter, what string) (release func(), ok bool) {
	h.mu.Lock()
	if held := h.inFlight; held != "" {
		h.mu.Unlock()
		writeError(w, http.StatusConflict, fmt.Sprintf("%s is in flight, and the daemon runs one at a time as the scheduler does: try again when it has finished", held))
		return nil, false
	}
	h.inFlight = what
	h.mu.Unlock()
	return func() {
		h.mu.Lock()
		h.inFlight = ""
		h.mu.Unlock()
	}, true
}

// decode reads a JSON body into v, refusing an unknown key the way
// schedule.yaml is read strictly: a misspelled flag silently ignored is a
// run under different flags than the caller asked for.
func decode(w http.ResponseWriter, r *http.Request, v any) error {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("request body: %w", err)
	}
	if dec.More() {
		return errors.New("request body: one JSON object, and something follows it")
	}
	return nil
}

func askView(a engine.PendingAsk) Ask {
	out := Ask{
		Thread:  a.ThreadID,
		Seq:     a.Seq,
		Node:    a.Node,
		Graph:   a.Graph,
		Prompt:  strings.TrimSpace(a.Prompt),
		Surface: a.Surface,
		Routes:  a.Routes,
		Since:   a.Since,
		Note:    a.Note,
	}
	if a.Kind != engine.KindInvalid {
		out.Kind = a.Kind.String()
	}
	if !a.Expires.IsZero() {
		expires := a.Expires
		out.Expires = &expires
	}
	return out
}

func spanView(s observability.Span) Span {
	out := Span{
		Thread:    s.SessionID,
		Seq:       s.Seq,
		Time:      s.Time.UTC(),
		Tool:      s.Tool,
		Surface:   s.Surface,
		Verdict:   s.Verdict.String(),
		Outcome:   string(s.Outcome),
		Abandoned: s.Abandoned,
		Ref:       s.Ref,
	}
	if s.Rule != nil {
		rule := s.Rule.String()
		out.Rule = &rule
	}
	if s.Ask != nil {
		out.Ask = &SpanAnswer{Approved: s.Ask.Approved, Latency: s.Ask.Latency.String()}
	}
	if s.Abandoned {
		out.Waited = s.Waited.String()
	}
	return out
}

func scheduleView(cfg *scheduler.Config, path string) Schedule {
	out := Schedule{
		Path:          path,
		CheckpointTTL: lifetime(cfg.CheckpointTTL),
		SpanTTL:       lifetime(cfg.SpanTTL),
		Schedules:     make([]ScheduleJob, 0, len(cfg.Schedules)),
	}
	for _, s := range cfg.Schedules {
		out.Schedules = append(out.Schedules, ScheduleJob{
			Name:        s.Name,
			Trigger:     s.Trigger.String(),
			Definition:  s.Definition,
			ModelURL:    s.Options.ModelURL,
			MemoryDir:   s.Options.MemoryDir,
			MemoryGroup: s.Options.MemoryGroup,
			Permissions: s.Options.Rules,
			Models:      s.Options.Models,
		})
	}
	return out
}

// lifetime renders a housekeeping lifetime, where zero is the file's own
// word for it.
func lifetime(d time.Duration) string {
	if d == 0 {
		return "never"
	}
	return d.String()
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
