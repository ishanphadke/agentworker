package engine

import (
	"strings"
	"testing"
)

// parkedQuestion stands in for whatever a Runner needs handed back to it,
// which the engine stores verbatim and never decodes.
type parkedQuestion struct {
	Rule  string `json:"rule,omitempty"`
	Count int    `json:"count"`
}

// ParkFor and AnswerPayload are the two halves of one round trip: what a
// Runner parked with is what it reads back, and neither half is a place a
// Runner should be hand-rolling a codec. The surface rides beside the
// payload, uninterpreted, for the person rather than the Runner.
func TestParkForAndAnswerPayloadRoundTrip(t *testing.T) {
	want := parkedQuestion{Rule: "uppercase(hel*)", Count: 2}

	res, err := ParkFor(want, "hello")
	if err != nil {
		t.Fatalf("ParkFor: %v", err)
	}
	if !res.Park {
		t.Error("ParkFor produced a Result that does not park")
	}
	if res.ParkSurface != "hello" {
		t.Errorf("ParkSurface = %q, want the surface the Runner parked with", res.ParkSurface)
	}

	got, err := AnswerPayload[parkedQuestion](Answer{Node: "guarded", Payload: res.ParkPayload})
	if err != nil {
		t.Fatalf("AnswerPayload: %v", err)
	}
	if got != want {
		t.Errorf("payload = %+v, want what was parked with, %+v", got, want)
	}
}

// A payload that never arrived means the engine dropped it between the park
// and the answer. Handing back a zero T would let a Runner finish a call it
// can no longer describe, so it fails instead.
func TestAnswerPayloadRejectsAMissingPayload(t *testing.T) {
	_, err := AnswerPayload[parkedQuestion](Answer{Node: "guarded", Route: "approve"})
	if err == nil {
		t.Fatal("an answer carrying no payload should not decode to a zero value")
	}
	if !strings.Contains(err.Error(), "guarded") {
		t.Errorf("error should name the node that resumed, got: %v", err)
	}
}

// A question that will not encode has to fail at the park, rather than
// stopping the run for a person and only then finding it saved nothing the
// Runner could read back.
func TestParkForRejectsAQuestionThatWillNotEncode(t *testing.T) {
	res, err := ParkFor(make(chan int), "")
	if err == nil {
		t.Fatal("a question that cannot be encoded should not produce a park")
	}
	if res.Park {
		t.Error("the failed park still asked the run to stop")
	}
}
