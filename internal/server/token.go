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
// A symbolic link in its place is refused rather than followed. The mode
// that vouches for a token is the file's own, and a link's target can be
// 0600 while the token in it is one somebody else chose and already
// knows, so following one would serve their secret under this user's
// name. Anything that is not a regular file is refused for the same
// reason, and because a fifo would hang the read. That leaves who may
// put a file there at all, which is the mode of the directory it sits
// in: the home, checked where the home is opened (see openHome in
// cmd/agentworker), since a home others can write to is a token they
// can replace whatever this file's own mode says.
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
	// Lstat rather than Stat, and before the read rather than after it,
	// so what is judged is the file at this path and not whatever a link
	// there points at.
	info, err := os.Lstat(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return createToken(path)
	case err != nil:
		return "", fmt.Errorf("reading the API token %s: %w", path, err)
	}
	if info.Mode()&fs.ModeSymlink != 0 {
		return "", fmt.Errorf("the API token %s is a symbolic link to %s, and the daemon will not follow one: the mode that vouches for a token is the file's own, so a link points it at a secret somebody else chose and can read. Remove the link, and a fresh token is generated on the next start", path, linkTarget(path))
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("the API token %s is not a regular file (mode %s): remove it, and a fresh token is generated on the next start", path, info.Mode())
	}
	if mode := info.Mode().Perm(); mode&0o077 != 0 {
		return "", fmt.Errorf("the API token %s is mode %04o, readable by other users of this machine, and a token they can read is a token they hold: chmod 600 it, or delete it and a fresh one is generated on the next start", path, mode)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("reading the API token %s: %w", path, err)
	}

	token := strings.TrimSpace(string(data))
	if token == "" {
		return "", fmt.Errorf("the API token %s is empty: delete it and a fresh one is generated on the next start", path)
	}
	return token, nil
}

// linkTarget is what a symbolic link points at, for the refusal to name,
// or the word for a link that cannot be read. It is asked only to write
// an error.
func linkTarget(path string) string {
	target, err := os.Readlink(path)
	if err != nil {
		return "somewhere this process cannot read"
	}
	return target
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
