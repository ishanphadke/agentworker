package tools

import (
	"errors"
	"testing"
)

// A reported error is as correctable as an argument error, and says only
// that the tool reported it, not that the arguments were the cause.
func TestReportedfSaysTheToolReportedIt(t *testing.T) {
	err := Reportedf("file is locked by %s", "another process")
	var invalid *ArgumentError
	if !errors.As(err, &invalid) || !invalid.Reported {
		t.Fatalf("err = %#v, want an *ArgumentError marked reported", err)
	}
	stamped := &ArgumentError{Tool: "write_file", Err: err, Reported: invalid.Reported}
	if got, want := stamped.Error(), `tool "write_file" reported an error: file is locked by another process`; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	plain := &ArgumentError{Tool: "write_file", Err: Invalidf("needs a mode")}
	if got, want := plain.Error(), `tool "write_file" cannot use these arguments: needs a mode`; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}
