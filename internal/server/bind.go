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
func Listen(addr string, allowRemote bool) (net.Listener, error) {
	if !allowRemote {
		if err := checkLoopback(addr); err != nil {
			return nil, err
		}
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listening on %s: %w", addr, err)
	}
	return ln, nil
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
