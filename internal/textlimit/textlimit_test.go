package textlimit

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestTruncateLeavesAMessageWithinTheLimitAlone(t *testing.T) {
	for _, msg := range []string{"", "short", strings.Repeat("x", MaxBytes)} {
		if got := Truncate(msg); got != msg {
			t.Errorf("Truncate of a %d-byte message changed it to %d bytes", len(msg), len(got))
		}
	}
}

// One byte and then two-byte runes, so the cut point lands inside a rune
// and the cut has to back off to keep it whole.
func TestTruncateCutsAtARuneBoundaryAndMarksTheCut(t *testing.T) {
	long := "x" + strings.Repeat("é", MaxBytes)
	got := Truncate(long)
	if len(got) > MaxBytes || len(got) < MaxBytes-utf8.UTFMax {
		t.Errorf("cut message is %d bytes, want just under %d", len(got), MaxBytes)
	}
	if !utf8.ValidString(got) {
		t.Errorf("cut message is not valid UTF-8")
	}
	if !strings.HasSuffix(got, Marker) || !strings.HasPrefix(long, strings.TrimSuffix(got, Marker)) {
		t.Errorf("cut message is not a marked prefix of the original")
	}
}
