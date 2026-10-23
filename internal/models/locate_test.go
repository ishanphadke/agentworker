package models

import "testing"

// The system prompt read happens inside a model node's attempt, and its
// span says so the way a dispatched tool call's does: node, attempt,
// entry and step, placed by Span.At with engine.Where's values. runModelGraph seeds the
// thread with Start, so the seed is seq 0 and the node's one step, and so
// its entry, writes seq 1.
func TestSystemPromptSpanNamesTheNodeAttemptItWasReadIn(t *testing.T) {
	srv, _ := newFakeServer(t, `{"summary":"short"}`)
	rec := &spyRecorder{}
	r := &Runner{BaseURL: srv.URL, SystemPrompt: &stubPrompt{prompt: "p", ref: "r1"}, Recorder: rec}

	runModelGraph(t, r, "t-locate")

	spans := rec.recorded()
	if len(spans) != 1 {
		t.Fatalf("recorded %d spans, want the one prompt read", len(spans))
	}
	got := spans[0]
	if got.Node != "assess" || got.Attempt != 1 || got.Entry != 1 || got.Step != 1 {
		t.Errorf("prompt read span node %q attempt %d entry %d step %d, want assess, 1, 1, 1", got.Node, got.Attempt, got.Entry, got.Step)
	}
}
