package engine_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/models"
)

// aboveExactFloat is 2^53+1, the smallest positive integer a float64
// cannot hold. It and 2^53 share one float64, so a value that passes
// through a float64 on its way back out of the store comes back as its
// neighbour and nothing says so.
const aboveExactFloat = 9007199254740993

// aboveExactFloatJSON is that integer written out, which is what the store
// holds and what a reader has to get back.
const aboveExactFloatJSON = "9007199254740993"

// stateWith builds state the way the executor does: zero values first,
// then one merge.
func stateWith(t *testing.T, channels []engine.Channel, writes engine.Writes) *engine.State {
	t.Helper()
	s := engine.NewState(channels)
	if err := s.Merge(channels, map[string]engine.Writes{"seed": writes}); err != nil {
		t.Fatalf("seeding state: %v", err)
	}
	return s
}

// roundTripState saves state to a real SQLite store and reads it back,
// which is what a resumed run does and the only place the loss happens. A
// test that stays in one process never encodes anything and so never sees
// it.
func roundTripState(t *testing.T, s *engine.State) *engine.State {
	t.Helper()
	cp, err := engine.OpenSQLite(":memory:")
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	t.Cleanup(func() { cp.Close() })

	ctx := context.Background()
	if _, err := cp.Save(ctx, &engine.Checkpoint{ThreadID: "t1", Node: "n", State: s.Clone()}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	loaded, err := cp.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	return loaded.State
}

// encoded renders a channel the way everything that reads state back out
// eventually does, so the check does not depend on which Go numeric type
// the decode chose.
func encoded(t *testing.T, s *engine.State, channel string) string {
	t.Helper()
	v, ok := s.Get(channel)
	if !ok {
		t.Fatalf("state has no channel %q", channel)
	}
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("encoding channel %q: %v", channel, err)
	}
	return string(b)
}

// A checkpoint is the run's memory, so a value that changes on the way
// through it is a run that resumes as a different run. An integer past
// 2^53 is where a float64 stops being able to hold what was written.
func TestSQLiteKeepsLargeIntegersExact(t *testing.T) {
	channels := []engine.Channel{{Name: "processed", Type: engine.TypeInteger}}
	live := stateWith(t, channels, engine.Writes{"processed": int64(aboveExactFloat)})
	resumed := roundTripState(t, live)

	if got := encoded(t, resumed, "processed"); got != aboveExactFloatJSON {
		t.Errorf("processed came back as %s, want %s: the checkpoint changed the number the run wrote", got, aboveExactFloatJSON)
	}
}

// The same has to hold inside a collection, since a channel of counts is
// as ordinary as a bare count and goes through the same decode.
func TestSQLiteKeepsLargeIntegersExactInsideCollections(t *testing.T) {
	channels := []engine.Channel{
		{Name: "ids", Type: engine.TypeArray, Reducer: engine.ReducerAppend},
		{Name: "totals", Type: engine.TypeObject},
	}
	live := stateWith(t, channels, engine.Writes{
		"ids":    []any{int64(aboveExactFloat)},
		"totals": map[string]any{"seen": int64(aboveExactFloat)},
	})
	resumed := roundTripState(t, live)

	if got, want := encoded(t, resumed, "ids"), "["+aboveExactFloatJSON+"]"; got != want {
		t.Errorf("ids came back as %s, want %s", got, want)
	}
	if got, want := encoded(t, resumed, "totals"), `{"seen":`+aboveExactFloatJSON+"}"; got != want {
		t.Errorf("totals came back as %s, want %s", got, want)
	}
}

// Ordinary numbers have to come back as they went in too. A fix for the
// large ones that changed the small ones would be a wider break than the
// one it closed.
func TestSQLiteRoundTripsOrdinaryNumbersUnchanged(t *testing.T) {
	channels := []engine.Channel{
		{Name: "count", Type: engine.TypeInteger},
		{Name: "rate", Type: engine.TypeNumber},
		{Name: "negative", Type: engine.TypeInteger},
		{Name: "zero", Type: engine.TypeInteger},
	}
	live := stateWith(t, channels, engine.Writes{
		"count":    123456789,
		"rate":     0.125,
		"negative": -int64(aboveExactFloat),
		"zero":     0,
	})
	resumed := roundTripState(t, live)

	for channel, want := range map[string]string{
		"count":    "123456789",
		"rate":     "0.125",
		"negative": "-" + aboveExactFloatJSON,
		"zero":     "0",
	} {
		if got := encoded(t, resumed, channel); got != want {
			t.Errorf("%s came back as %s, want %s", channel, got, want)
		}
	}
}

// The consequence the whole thing is about, measured rather than argued.
// A model node renders the channels its inputs name into the turn it
// sends, so a value the checkpoint changed is a different prompt for the
// same node, and whether a run was ever interrupted decides which one the
// model sees. That is the contract that re-running a node is safe, broken
// silently and in a way no single-process test can reach.
func TestModelPromptIsUnchangedByACheckpointRoundTrip(t *testing.T) {
	channels := []engine.Channel{{Name: "processed", Type: engine.TypeInteger}}
	live := stateWith(t, channels, engine.Writes{"processed": int64(aboveExactFloat)})
	resumed := roundTripState(t, live)

	node := &engine.Node{
		ID:   "summarise",
		Kind: engine.KindModel,
		Model: &engine.ModelNode{
			Model:  "test-model",
			Prompt: "Report the count.",
			Inputs: map[string]string{"processed": "processed"},
		},
	}

	before := promptSentFor(t, node, live)
	after := promptSentFor(t, node, resumed)
	if before != after {
		t.Errorf("the same node sends\n  %s\nbefore a checkpoint and\n  %s\nafter resuming from one", before, after)
	}
}

// promptSentFor runs a model node against a server that records what it
// was asked and answers the least it can, and returns the request body
// verbatim. The bytes on the wire are the prompt, so comparing them is the
// whole question.
func promptSentFor(t *testing.T, n *engine.Node, s *engine.State) string {
	t.Helper()

	var sent string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("reading the request the runner sent: %v", err)
		}
		sent = string(body)
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"message":{"content":"done"}}]}`)
	}))
	t.Cleanup(srv.Close)

	runner := models.NewRunner(srv.URL)
	if _, err := runner.Run(context.Background(), n, s); err != nil {
		t.Fatalf("running the model node: %v", err)
	}
	return sent
}
