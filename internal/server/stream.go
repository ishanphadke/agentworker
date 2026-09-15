package server

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

// EventKind says what an Event reports. The set is closed: a client
// listens for these names and nothing else, and a publisher that could
// invent one would be an API this package does not document.
type EventKind string

const (
	// EventDelta is a fragment of the model's output, as the provider
	// sent it. Text is the fragment, Node the node generating it, and
	// Start says it opens a new block (see Event.Start).
	EventDelta EventKind = "delta"

	// EventNode is a transition: Node is the node the thread has
	// entered, and Route the label the node before it left by, empty for
	// the first node of a run.
	EventNode EventKind = "node"

	// EventError ends the stream with a run that failed. Text is why.
	EventError EventKind = "error"

	// EventDone ends the stream with a run that did not. It is the
	// handler's own, written when the backend closes the channel, and
	// never published: a client that reads it knows the run ended,
	// where a connection that simply stopped could as easily be a
	// dropped one.
	EventDone EventKind = "done"
)

// Event is one thing that happened inside a running thread, as the
// stream endpoint reports it.
//
// It carries no thread, because a client subscribed to one thread and
// every event on that stream is that thread's, and no timestamp,
// because the trace is what a run is read back from afterwards. This is
// the live view: what is happening, now, in the order it happened.
type Event struct {
	Kind  EventKind `json:"kind"`
	Node  string    `json:"node,omitempty"`
	Text  string    `json:"text,omitempty"`
	Route string    `json:"route,omitempty"`

	// Start marks a delta that opens a block: the first fragment of one
	// model call. One node can make several calls with nothing between
	// them, because a model node re-prompts itself when an answer will
	// not parse and an agent loop takes a turn at a time, and a client
	// that rendered them as one run of text would show a rejected
	// answer and the answer that replaced it as one answer. It says
	// where a call began, not whether that call was kept: which attempt
	// survived is settled after the last fragment, so a client showing
	// live output marks a block superseded when the next one starts.
	Start bool `json:"start,omitempty"`
}

// stream is GET /threads/{thread}/stream: the thread's events as they
// happen, in the text/event-stream format.
//
// It does not take the run slot. A stream of a running thread that
// waited for the run to finish would be a recording, and one requested
// while a run is in flight is the case the endpoint exists for; it
// reads nothing the run writes, so there is nothing for the slot to
// protect.
//
// A thread that is not running is not refused. Subscribing and then
// starting the run is the only order a client can watch a run from its
// first token, since POST /runs holds its connection until the run
// finishes.
//
// The id is judged by checkThread all the same, as it is on every other
// {thread} route. It keys a subscription here rather than a file, which
// is a reason to close the hole cheaply now and not a reason to leave
// one route out of a rule the package states: a publisher keyed by
// whatever the caller sent is one edit away from being a path, and the
// mux hands "..%2F..%2Fpwn" over as an ordinary-looking id.
func (h *handler) stream(w http.ResponseWriter, r *http.Request) {
	// Before anything the daemon's wiring decides, because an id that is
	// not an id is a bad request whatever this daemon was built with.
	thread := r.PathValue("thread")
	if err := checkThread(thread); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if h.b.Events == nil {
		writeError(w, http.StatusServiceUnavailable, "this daemon publishes no events, so there is nothing to stream: it was built without an event source")
		return
	}
	// Without a flush every event sits in the response buffer until the
	// run ends, which is a recording again. Refuse rather than serve one.
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "this connection cannot be flushed, so events could not be sent as they happen")
		return
	}

	events, err := h.b.Events(r.Context(), thread)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("subscribing to %s: %v", thread, err))
		return
	}
	if events == nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("subscribing to %s returned no events and no reason", thread))
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	// Before any event, so a client knows it is subscribed rather than
	// waiting on a request that has not been accepted yet. This is the
	// point after which starting the run is safe.
	flusher.Flush()

	for {
		select {
		case <-r.Context().Done():
			// The client went away. The context is the backend's
			// unsubscribe, which is why the subscription took it.
			return
		case e, open := <-events:
			if !open {
				writeEvent(w, Event{Kind: EventDone})
				flusher.Flush()
				return
			}
			writeEvent(w, e)
			flusher.Flush()
		}
	}
}

// writeEvent writes one event in the SSE format: the kind as the event
// name, so a client can listen for one kind, and the whole event as
// JSON data, so the payload is read the way every other answer this
// package gives is read.
//
// JSON is also what makes the text safe to send. A model's output
// contains newlines, and a raw newline inside a data field ends the
// field; encoded, it is an escape sequence and the event stays one line.
//
// The encoding cannot fail: an Event is four strings.
func writeEvent(w io.Writer, e Event) {
	data, _ := json.Marshal(e)
	fmt.Fprintf(w, "event: %s\ndata: %s\n\n", e.Kind, data)
}
