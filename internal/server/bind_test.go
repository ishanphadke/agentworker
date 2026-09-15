package server

import (
	"strings"
	"testing"
)

// Without the flag only loopback binds: a literal loopback address or the
// name localhost. An empty host, which is every interface, an address on
// another interface, and any other name are refused, and the refusal
// names the flag. With the flag the check does not apply.
func TestListenRefusesANonLoopbackAddressWithoutTheFlag(t *testing.T) {
	loopback := []string{"127.0.0.1:0", "[::1]:0", "localhost:0", "127.0.0.2:0"}
	for _, addr := range loopback {
		if err := checkLoopback(addr); err != nil {
			t.Errorf("%s refused without the flag: %v", addr, err)
		}
	}

	exposed := []string{":0", "0.0.0.0:0", "[::]:0", "192.168.1.5:0", "example.com:0"}
	for _, addr := range exposed {
		err := checkLoopback(addr)
		if err == nil {
			t.Errorf("%s was allowed without the flag", addr)
			continue
		}
		for _, want := range []string{"refusing to bind " + addr, "--allow-remote", "TLS"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%s: refusal does not say %q: %v", addr, want, err)
			}
		}
	}

	// Listen is the one that applies the check, so the refusal has to
	// come from it and not only from the helper it calls.
	if ln, err := Listen("0.0.0.0:0", false); err == nil {
		ln.Close()
		t.Fatal("Listen bound 0.0.0.0 without the flag")
	} else if !strings.Contains(err.Error(), "--allow-remote") {
		t.Errorf("Listen's refusal does not name the flag: %v", err)
	}

	ln, err := Listen("127.0.0.1:0", false)
	if err != nil {
		t.Fatalf("Listen refused loopback: %v", err)
	}
	ln.Close()
}

// A malformed address is refused as malformed, not let through as one
// the check could not classify.
func TestListenRefusesAnAddressItCannotRead(t *testing.T) {
	if _, err := Listen("no-port", false); err == nil || !strings.Contains(err.Error(), `address "no-port"`) {
		t.Fatalf("a malformed address was not refused as such: %v", err)
	}
}

// With the flag the loopback check does not apply: an address on a
// network this machine has no route to reaches the bind itself, and
// fails there, in the listener's words rather than the check's. TEST-NET-1
// is used so the test binds nothing real.
func TestListenSkipsTheCheckWithTheFlag(t *testing.T) {
	ln, err := Listen("192.0.2.1:0", true)
	if err == nil {
		ln.Close()
		t.Skip("192.0.2.1 is routable on this machine, so the bind succeeded and the test cannot tell the check apart from it")
	}
	if strings.Contains(err.Error(), "--allow-remote") {
		t.Fatalf("the check applied with the flag: %v", err)
	}
	if !strings.Contains(err.Error(), "listening on 192.0.2.1:0") {
		t.Errorf("the failure is not the listener's: %v", err)
	}
}
