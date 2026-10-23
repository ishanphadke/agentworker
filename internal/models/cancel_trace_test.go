package models

import (
	"context"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/observability"
)

// cancellingPrompt cancels the run while the prompt is read, the way
// Ctrl-C or the daemon would mid-read.
type cancellingPrompt struct{ cancel context.CancelFunc }

func (c cancellingPrompt) SystemPrompt(context.Context) (string, string, error) {
	c.cancel()
	return "p", "r1", nil
}

// The prompt read is traced even when the run is cancelled during it: the
// read happened, so a recorder refusing the write on the dead context
// would leave it off the record. Recorded through a real SQLite store,
// which refuses a cancelled context.
func TestSystemPromptReadIsTracedWhenTheRunIsCancelledDuringIt(t *testing.T) {
	rec, err := observability.OpenSQLiteRecorder(":memory:")
	if err != nil {
		t.Fatalf("OpenSQLiteRecorder: %v", err)
	}
	defer rec.Close()
	ctx, cancel := context.WithCancel(engine.WithThreadID(context.Background(), "t1"))
	r := &Runner{SystemPrompt: cancellingPrompt{cancel}, Recorder: rec}

	if _, err := r.systemPrompt(ctx); err != nil {
		t.Fatalf("systemPrompt: %v", err)
	}
	spans, err := rec.Spans(context.Background(), observability.Filter{SessionID: "t1"})
	if err != nil {
		t.Fatalf("Spans: %v", err)
	}
	if len(spans) != 1 || spans[0].Tool != spanToolSystemPrompt || spans[0].Ref != "r1" {
		t.Errorf("spans = %+v, want the one prompt read at r1", spans)
	}
}
