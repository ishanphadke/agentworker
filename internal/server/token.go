package server

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
)

// LoadOrCreateToken returns the bearer token every request must carry,
// reading it from path or, on the daemon's first start, generating one
// and writing it there.
//
// The file is created 0600 and refused if it is found wider. The token is
// what ties a request to the person whose home the daemon runs over: a
// caller that can read this file can do what that person can, so a file
// other users of the machine can read is a token they hold too. Refusing
// it says which file and what to run, rather than serving under a secret
// that is not one.
//
// Why loopback alone is not enough: an address on the loopback interface
// says where a caller is, not who. Every process on the machine, under
// every user, can connect to 127.0.0.1, and so can any web page open in a
// browser on it, which may POST to a local port on the person's behalf
// without their knowing. The token is in a file only the owning user can
// read, so a request that carries it came from something running as that
// user, and that is the whole of what the API needs to know before it
// runs a graph or approves a parked one under their rules.
func LoadOrCreateToken(path string) (string, error) {
	data, err := os.ReadFile(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return createToken(path)
	case err != nil:
		return "", fmt.Errorf("reading the API token %s: %w", path, err)
	}

	info, err := os.Stat(path)
	if err != nil {
		return "", fmt.Errorf("reading the API token %s: %w", path, err)
	}
	if mode := info.Mode().Perm(); mode&0o077 != 0 {
		return "", fmt.Errorf("the API token %s is mode %04o, readable by other users of this machine, and a token they can read is a token they hold: chmod 600 it, or delete it and a fresh one is generated on the next start", path, mode)
	}

	token := strings.TrimSpace(string(data))
	if token == "" {
		return "", fmt.Errorf("the API token %s is empty: delete it and a fresh one is generated on the next start", path)
	}
	return token, nil
}

// createToken generates a token and writes it to path, refusing to
// replace a file that appeared meanwhile: two daemons starting together
// over one home must not each write their own and serve different ones.
func createToken(path string) (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generating an API token: %w", err)
	}
	token := hex.EncodeToString(b[:])

	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", fmt.Errorf("writing the API token %s: %w", path, err)
	}
	if _, err := f.WriteString(token + "\n"); err != nil {
		f.Close()
		return "", fmt.Errorf("writing the API token %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return "", fmt.Errorf("writing the API token %s: %w", path, err)
	}
	return token, nil
}
