package server

import (
	"errors"
	"net"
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

// fakeAddr is a real listener reporting an address it is not on, which
// is what a hosts file or an NSS module pointing "localhost" at a LAN
// address produces: the name passes the string check and the socket is
// somewhere else.
type fakeAddr struct {
	net.Listener
	addr net.Addr
}

func (f fakeAddr) Addr() net.Addr { return f.addr }

// The string the caller passed is not the address that got bound. Only
// what the socket says settles it, so the check reads the listener, and
// a socket that is not on loopback is closed rather than served.
func TestListenRefusesASocketThatIsNotLoopbackWhateverTheNameResolvedTo(t *testing.T) {
	lan := &net.TCPAddr{IP: net.ParseIP("192.168.1.5"), Port: 7317}
	var bound net.Listener
	ln, err := listen("localhost:0", false, func(network, address string) (net.Listener, error) {
		real, err := net.Listen(network, "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		bound = real
		return fakeAddr{Listener: real, addr: lan}, nil
	})
	if err == nil {
		ln.Close()
		t.Fatal(`"localhost" resolving to a LAN address was served`)
	}
	for _, want := range []string{"192.168.1.5:7317", "localhost:0", "--allow-remote"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal does not say %q: %v", want, err)
		}
	}
	if bound == nil {
		t.Fatal("nothing was bound, so the test did not reach the check")
	}
	if _, err := bound.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Errorf("the refused socket was left open: Accept returned %v", err)
	}

	// With the flag the socket is not second-guessed either, since the
	// flag is the caller saying they mean it.
	ln, err = listen("localhost:0", true, func(network, address string) (net.Listener, error) {
		real, err := net.Listen(network, "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		return fakeAddr{Listener: real, addr: lan}, nil
	})
	if err != nil {
		t.Fatalf("the flag did not skip the check on the bound address: %v", err)
	}
	ln.Close()
}

// What Loopback answers, which is what both the check and the daemon's
// decision about naming the token file rest on.
func TestLoopback(t *testing.T) {
	yes := []net.Addr{
		&net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 1},
		&net.TCPAddr{IP: net.ParseIP("127.0.0.2"), Port: 1},
		&net.TCPAddr{IP: net.ParseIP("::1"), Port: 1},
	}
	for _, a := range yes {
		if !Loopback(a) {
			t.Errorf("Loopback(%s) = false", a)
		}
	}
	no := []net.Addr{
		&net.TCPAddr{IP: net.IPv4zero, Port: 1},
		&net.TCPAddr{IP: net.IPv6unspecified, Port: 1},
		&net.TCPAddr{IP: net.ParseIP("192.168.1.5"), Port: 1},
		&net.UnixAddr{Name: "/tmp/s", Net: "unix"},
	}
	for _, a := range no {
		if Loopback(a) {
			t.Errorf("Loopback(%s) = true", a)
		}
	}
}
