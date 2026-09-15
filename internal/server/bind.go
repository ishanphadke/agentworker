package server

import (
	"fmt"
	"net"
)

// Listen binds addr for the daemon, refusing an address that is not
// loopback unless allowRemote says the caller means it.
//
// Loopback is the default because the API runs graphs that dispatch tools
// under the machine's rules and writes grants on approval, over one shared
// token and no TLS (see README.md). An address other than loopback puts
// that on the network, and a daemon that did so because ":7317" was easier
// to type than "127.0.0.1:7317" is the silent failure. So it is refused,
// and the refusal names the flag that says it is meant and what to put in
// front of it.
//
// Only a literal loopback address or the name "localhost" passes without
// the flag. An empty host binds every interface, and a name other than
// localhost is whatever the resolver says it is, which is not something to
// pass on a guess.
//
// The socket is checked as well as the string. "localhost" is also
// whatever the resolver says it is: a hosts file or an NSS module can
// point it at an address on the network, and then the name passes the
// string check and the daemon is on the network anyway. What was bound
// is the thing that decides, so it is read back from the listener and a
// socket that is not on loopback is closed rather than served.
func Listen(addr string, allowRemote bool) (net.Listener, error) {
	return listen(addr, allowRemote, net.Listen)
}

// listen is Listen over the function it binds with, so a test can hand
// it a socket reporting an address the machine's resolver would have to
// be lying to produce.
func listen(addr string, allowRemote bool, bind func(network, address string) (net.Listener, error)) (net.Listener, error) {
	if !allowRemote {
		if err := checkLoopback(addr); err != nil {
			return nil, err
		}
	}
	ln, err := bind("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listening on %s: %w", addr, err)
	}
	if !allowRemote && !Loopback(ln.Addr()) {
		ln.Close()
		return nil, fmt.Errorf("refusing to serve on %s: %s is not a loopback address, whatever %s looked like, so this machine's resolver puts the API on the network. "+
			"Pass --allow-remote to do it anyway, behind a reverse proxy that terminates TLS, or give --addr a loopback literal", ln.Addr(), ln.Addr(), addr)
	}
	return ln, nil
}

// Loopback reports whether a bound address is on the loopback
// interface. It is what the check above applies, and it is exported
// because the daemon asks the same question of what it bound: a refusal
// that names the token file is a hint to the person at the machine on
// loopback and the OS user's name and home layout handed to an
// unauthenticated stranger anywhere else.
func Loopback(addr net.Addr) bool {
	a, ok := addr.(*net.TCPAddr)
	return ok && a.IP.IsLoopback()
}

// checkLoopback is the refusal Listen applies without the flag.
func checkLoopback(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("address %q: %w", addr, err)
	}
	if host == "localhost" {
		return nil
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return nil
	}
	return fmt.Errorf("refusing to bind %s: an address other than loopback exposes the API beyond this machine, with no TLS and one shared token; "+
		"pass --allow-remote to do it anyway, behind a reverse proxy that terminates TLS", addr)
}
