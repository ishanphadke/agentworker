package models

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// scriptedSend replays one canned response per call, in order, and records
// every request it saw. It stands in for the network so the repair loop's
// re-prompt logic can be tested without a transport.
type scriptedSend struct {
	responses []string // one per call; if shorter than the call count, the last repeats
	errs      []error
	calls     []chatRequest
}

func (s *scriptedSend) send(ctx context.Context, req chatRequest) (string, error) {
	i := len(s.calls)
	s.calls = append(s.calls, req)
	if i < len(s.errs) && s.errs[i] != nil {
		return "", s.errs[i]
	}
	if i < len(s.responses) {
		return s.responses[i], nil
	}
	return s.responses[len(s.responses)-1], nil
}

func TestResolveSucceedsOnTheFirstValidResponse(t *testing.T) {
	s := &scriptedSend{responses: []string{`{"risk_level":"low","risks":[]}`}}

	writes, route, err := resolve(context.Background(), s.send, "smart",
		contractReviewSchema(), contractReviewOutputs(), "risk_level", []string{"low", "medium", "high"},
		initialMessages("assess", nil), 2)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if route != "low" {
		t.Errorf("route = %q, want low", route)
	}
	if writes["risk_level"] != "low" {
		t.Errorf("writes[risk_level] = %v, want low", writes["risk_level"])
	}
	if len(s.calls) != 1 {
		t.Errorf("made %d calls, want exactly 1: a clean response needs no repair", len(s.calls))
	}
}

// An out-of-enum value on the first attempt should trigger exactly one
// repair round trip, whose request carries the specific problem, and
// succeed once the second response is valid.
func TestResolveRepairsAnOutOfEnumValue(t *testing.T) {
	s := &scriptedSend{responses: []string{
		`{"risk_level":"critical","risks":[]}`, // not a declared enum value
		`{"risk_level":"high","risks":["auto-renews"]}`,
	}}

	writes, route, err := resolve(context.Background(), s.send, "smart",
		contractReviewSchema(), contractReviewOutputs(), "risk_level", []string{"low", "medium", "high"},
		initialMessages("assess", nil), 2)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if route != "high" {
		t.Errorf("route = %q, want high", route)
	}
	if writes["risks"] == nil {
		t.Errorf("writes[risks] missing from the repaired response")
	}
	if len(s.calls) != 2 {
		t.Fatalf("made %d calls, want 2 (initial + one repair)", len(s.calls))
	}

	repairTurn := s.calls[1].Messages
	last := repairTurn[len(repairTurn)-1]
	if last.Role != "user" {
		t.Fatalf("last message role = %q, want user", last.Role)
	}
	if !strings.Contains(last.Content, "critical") {
		t.Errorf("repair prompt = %q, want it to name the specific bad value, not a generic retry message", last.Content)
	}
}

// Malformed JSON should funnel through the same repair path as an
// out-of-enum value, not a different one.
func TestResolveRepairsMalformedJSON(t *testing.T) {
	s := &scriptedSend{responses: []string{
		`{"risk_level": "low"`, // truncated, invalid JSON
		`{"risk_level":"low","risks":[]}`,
	}}

	_, route, err := resolve(context.Background(), s.send, "smart",
		contractReviewSchema(), contractReviewOutputs(), "risk_level", []string{"low", "medium", "high"},
		initialMessages("assess", nil), 2)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if route != "low" {
		t.Errorf("route = %q, want low", route)
	}
	if len(s.calls) != 2 {
		t.Fatalf("made %d calls, want 2 (initial + one repair)", len(s.calls))
	}

	repairTurn := s.calls[1].Messages
	last := repairTurn[len(repairTurn)-1]
	if !strings.Contains(last.Content, "not a valid JSON object") {
		t.Errorf("repair prompt = %q, want it to name the JSON problem", last.Content)
	}
}

// A response that drops a field output_schema lists in required is the same
// class of failure as an out-of-enum route label, and belongs on the same
// repair path. Accepting it instead lets the node succeed while the channel
// is never written, so the next node reads a zero value that is
// indistinguishable from the model having answered with one.
func TestResolveRepairsAMissingRequiredField(t *testing.T) {
	s := &scriptedSend{responses: []string{
		`{"risk_level":"low"}`, // risks is required and absent
		`{"risk_level":"low","risks":["auto-renews"]}`,
	}}

	writes, route, err := resolve(context.Background(), s.send, "smart",
		contractReviewSchema(), contractReviewOutputs(), "risk_level", []string{"low", "medium", "high"},
		initialMessages("assess", nil), 2)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if route != "low" {
		t.Errorf("route = %q, want low", route)
	}
	if writes["risks"] == nil {
		t.Error("writes[risks] missing from the repaired response")
	}
	if len(s.calls) != 2 {
		t.Fatalf("made %d calls, want 2 (initial + one repair)", len(s.calls))
	}

	repairTurn := s.calls[1].Messages
	last := repairTurn[len(repairTurn)-1]
	if !strings.Contains(last.Content, "risks") {
		t.Errorf("repair prompt = %q, want it to name the field that was missing", last.Content)
	}
}

// A model that never gets the shape right exhausts repairAttempts and
// falls through to an error, which is what lets the executor's own
// error-route/retry-ceiling machinery take over (see execute.go's
// hasErrorRoute and runNode).
func TestResolveGivesUpAfterRepairAttemptsAreExhausted(t *testing.T) {
	s := &scriptedSend{responses: []string{
		`not json at all`,
		`still not json`,
		`nope`,
	}}

	_, _, err := resolve(context.Background(), s.send, "smart",
		contractReviewSchema(), contractReviewOutputs(), "risk_level", []string{"low", "medium", "high"},
		initialMessages("assess", nil), 2)
	if err == nil {
		t.Fatal("resolve should have given up and returned an error")
	}
	if !strings.Contains(err.Error(), "gave up after 2 repair attempt") {
		t.Errorf("err = %v, want it to say how many repair attempts were spent", err)
	}
	if len(s.calls) != 3 {
		t.Fatalf("made %d calls, want 3 (initial + 2 repairs, exactly repairAttempts)", len(s.calls))
	}
}

// A protocol-level failure (network, HTTP status, an envelope this package
// cannot parse) is not what the repair loop exists for: resolve.go's own
// doc comment draws this line, and it matters because re-prompting a
// broken connection cannot fix it, only spend attempts pointlessly. It
// should return immediately, in a single call.
func TestResolveDoesNotRepairAProtocolLevelFailure(t *testing.T) {
	s := &scriptedSend{errs: []error{errors.New("connection refused")}}

	_, _, err := resolve(context.Background(), s.send, "smart",
		contractReviewSchema(), contractReviewOutputs(), "risk_level", []string{"low", "medium", "high"},
		initialMessages("assess", nil), 2)
	if err == nil {
		t.Fatal("want an error")
	}
	if !strings.Contains(err.Error(), "connection refused") {
		t.Errorf("err = %v, want the transport error surfaced directly", err)
	}
	if len(s.calls) != 1 {
		t.Errorf("made %d calls, want exactly 1: a transport failure should not spend a repair attempt", len(s.calls))
	}
}

// A single-route node has nothing to extract, so a response that parses as
// JSON at all should succeed without a route property to check.
func TestResolveWithASingleRouteNeedsNoEnumMatch(t *testing.T) {
	s := &scriptedSend{responses: []string{`{"redlines":"strike clause 4"}`}}
	schema := map[string]any{
		"type":       "object",
		"properties": map[string]any{"redlines": map[string]any{"type": "string"}},
	}

	writes, route, err := resolve(context.Background(), s.send, "smart",
		schema, map[string]string{"redlines": "redlines"}, "",
		[]string{"drafted"}, initialMessages("draft", nil), 2)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if route != "drafted" {
		t.Errorf("route = %q, want the sole declared route", route)
	}
	if writes["redlines"] != "strike clause 4" {
		t.Errorf("writes[redlines] = %v, want the drafted text", writes["redlines"])
	}
}

// A required property set to null is a missing one with the key named,
// and belongs on the same repair path. Before agentworker-anw it passed
// checkRequired, so the repair loop never had a turn and the nil was the
// next reader's to fail on.
func TestResolveRepairsANullRequiredField(t *testing.T) {
	s := &scriptedSend{responses: []string{
		`{"risk_level":"low","risks":null}`, // risks is required and null
		`{"risk_level":"low","risks":["auto-renews"]}`,
	}}

	writes, _, err := resolve(context.Background(), s.send, "smart",
		contractReviewSchema(), contractReviewOutputs(), "risk_level", []string{"low", "medium", "high"},
		initialMessages("assess", nil), 2)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if writes["risks"] == nil {
		t.Error("writes[risks] missing from the repaired response")
	}
	if len(s.calls) != 2 {
		t.Fatalf("made %d calls, want 2 (initial + one repair)", len(s.calls))
	}

	repairTurn := s.calls[1].Messages
	last := repairTurn[len(repairTurn)-1]
	if !strings.Contains(last.Content, "risks") || !strings.Contains(last.Content, "null") {
		t.Errorf("repair prompt = %q, want it to name the field and say it was null", last.Content)
	}
}
