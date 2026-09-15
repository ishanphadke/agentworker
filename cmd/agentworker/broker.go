package main

import (
	"context"
	"strings"
	"sync"

	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/server"
)

// live is where a run publishes itself while it runs: the model's
// output as it arrives, and each node as the run reaches it. The zero
// value is a run nobody is watching, which is every run started from a
// terminal and every run the scheduler fires; the daemon fills both in
// from its broker.
//
// It is two function values rather than the broker itself so that
// runDefinition and resumeDefinition depend on the hooks they set and
// not on the daemon, which is what keeps "agent run" from importing the
// API's event model.
type live struct {
	delta models.DeltaFunc
	enter func(node, route string)
}

// watching reports whether anything is watching the run.
func (l live) watching() bool { return l.delta != nil || l.enter != nil }

// watcherBuffer is how far behind a watcher may fall before it starts
// missing fragments. A client reading its connection keeps up easily:
// the handler's loop is a write and a flush, and this is more events
// than a model produces in a second. The number exists for the client
// that has stopped reading without closing, which the socket does not
// report for as long as the operating system will buffer for it.
const watcherBuffer = 256

// broker is the daemon's live view of the run it is running: one
// publisher, and any number of clients watching over the API's stream
// endpoint.
//
// It is the piece internal/server deliberately does not own. That
// package renders events and this one produces them, out of the two
// hooks the layers below expose: models.Runner.Stream for the model's
// output and engine.Executor.Enter for the nodes a run moves through.
// Both are set on the run's own Runner and Executor, so nothing but the
// daemon's own runs publishes and a "agent run" from a terminal is the
// run it always was.
//
// It holds the thread and the node as state because neither hook
// carries them: a DeltaFunc receives text and an Enter receives a node,
// and which thread they belong to is the run in flight. That is sound
// because the daemon runs one at a time, under the run slot
// internal/server holds for exactly that reason, and publish is the
// only writer of either field.
//
// A watcher that cannot keep up misses fragments rather than holding
// the run up. The stream is the live view and the spans are what a run
// is read back from, so a dashboard that stalls is a dashboard with a
// gap in it, where a dashboard that could block would be a daemon one
// dead connection can stop.
type broker struct {
	mu       sync.Mutex
	thread   string
	node     string
	watchers map[*watcher]struct{}
}

// watcher is one client's subscription: the thread it asked for and the
// channel the stream handler is reading.
type watcher struct {
	thread string
	ch     chan server.Event
}

func newBroker() *broker {
	return &broker{watchers: map[*watcher]struct{}{}}
}

// live is what a run is given to publish itself through.
func (b *broker) live() live {
	return live{delta: b.Delta, enter: b.Enter}
}

// Events is server.Backend.Events: a subscription to one thread, ended
// by ctx.
//
// A thread that is not running is not refused, because subscribing and
// then asking for the run is the only order a client can watch a run
// from its first token.
func (b *broker) Events(ctx context.Context, thread string) (<-chan server.Event, error) {
	w := &watcher{thread: thread, ch: make(chan server.Event, watcherBuffer)}

	b.mu.Lock()
	b.watchers[w] = struct{}{}
	b.mu.Unlock()

	// The context is the unsubscribe, which is what the Backend.Events
	// contract asks for: the client going away ends the subscription.
	go func() {
		<-ctx.Done()
		b.drop(w)
	}()
	return w.ch, nil
}

// drop unsubscribes and closes, doing both under the lock so a publish
// can never reach a channel that is closing.
func (b *broker) drop(w *watcher) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.watchers[w]; !ok {
		return
	}
	delete(b.watchers, w)
	close(w.ch)
}

// begin starts publishing a thread's run, and returns the func that
// ends it: an error event when the run failed, and then the close that
// the handler turns into done.
//
// exit carries the CLI's meaning, so 1 is a failure and 3 is a run that
// stopped to wait for a person. A parked run ends the stream without an
// error, because it did not fail: what it is waiting for is in the
// inbox.
func (b *broker) begin(thread string) func(exit int, stderr string) {
	b.mu.Lock()
	b.thread, b.node = thread, ""
	b.mu.Unlock()

	return func(exit int, stderr string) {
		if exit == 1 {
			text := strings.TrimSpace(stderr)
			if text == "" {
				text = "the run failed"
			}
			b.publish(server.Event{Kind: server.EventError, Text: text})
		}
		b.mu.Lock()
		defer b.mu.Unlock()
		for w := range b.watchers {
			if w.thread != b.thread {
				continue
			}
			delete(b.watchers, w)
			close(w.ch)
		}
		b.thread, b.node = "", ""
	}
}

// Enter is engine.Executor.Enter: the run has reached a node.
func (b *broker) Enter(node, route string) {
	b.mu.Lock()
	b.node = node
	b.mu.Unlock()
	b.publish(server.Event{Kind: server.EventNode, Node: node, Route: route})
}

// Delta is models.DeltaFunc: the model produced a fragment. The node is
// the one Enter last named, which is the node whose call this is, since
// the executor runs a node's call between entering it and entering the
// next.
func (b *broker) Delta(d models.Delta) {
	b.publish(server.Event{Kind: server.EventDelta, Text: d.Text, Start: d.Start})
}

// publish hands one event to every watcher of the thread being
// published, filling in the node the run is on.
//
// The send never blocks. A watcher whose buffer is full is behind, and
// the event is dropped rather than waited on: see the type's doc.
func (b *broker) publish(e server.Event) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.thread == "" {
		// Nothing is being published. A hook still firing here belongs
		// to a run the daemon did not start, and it has no thread to be
		// attributed to.
		return
	}
	if e.Node == "" {
		e.Node = b.node
	}
	for w := range b.watchers {
		if w.thread != b.thread {
			continue
		}
		select {
		case w.ch <- e:
		default:
		}
	}
}
