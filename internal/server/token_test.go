package server

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A first start writes the token 0600 and a second start reads the same
// one back, so a client configured once keeps working across restarts.
func TestLoadOrCreateTokenWritesItOnceWith0600(t *testing.T) {
	path := filepath.Join(t.TempDir(), "api-token")

	first, err := LoadOrCreateToken(path)
	if err != nil {
		t.Fatalf("first start: %v", err)
	}
	if len(first) != 64 {
		t.Errorf("token %q is %d characters, want 64 hex", first, len(first))
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if mode := info.Mode().Perm(); mode != 0o600 {
		t.Errorf("token file mode = %04o, want 0600", mode)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if strings.TrimSpace(string(data)) != first {
		t.Errorf("file holds %q, want the token returned %q", data, first)
	}

	second, err := LoadOrCreateToken(path)
	if err != nil {
		t.Fatalf("second start: %v", err)
	}
	if second != first {
		t.Errorf("second start returned %q, want the first start's %q", second, first)
	}
}

// A token anyone but its owner can read is refused, naming the file and
// the mode, rather than served as if it were a secret. Every bit of the
// group and other triads counts, not the world-readable one only: a
// token the group can read is a token the group holds.
func TestLoadOrCreateTokenRefusesAFileOthersCanRead(t *testing.T) {
	for _, mode := range []os.FileMode{0o644, 0o640, 0o604, 0o660, 0o606} {
		path := filepath.Join(t.TempDir(), "api-token")
		if err := os.WriteFile(path, []byte("abc\n"), mode); err != nil {
			t.Fatal(err)
		}
		// WriteFile is subject to the umask, so the file is put right
		// before it is judged.
		if err := os.Chmod(path, mode); err != nil {
			t.Fatal(err)
		}

		got, err := LoadOrCreateToken(path)
		if err == nil {
			t.Errorf("a %04o token file was accepted, serving %q", mode.Perm(), got)
			continue
		}
		for _, want := range []string{path, fmt.Sprintf("%04o", mode.Perm()), "chmod 600"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%04o: error does not say %q: %v", mode.Perm(), want, err)
			}
		}
	}

	// 0600 and 0400 are the owner's alone, and are read.
	for _, mode := range []os.FileMode{0o600, 0o400} {
		path := filepath.Join(t.TempDir(), "api-token")
		if err := os.WriteFile(path, []byte("abc\n"), mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, mode); err != nil {
			t.Fatal(err)
		}
		if got, err := LoadOrCreateToken(path); err != nil || got != "abc" {
			t.Errorf("a %04o token file was refused: %q, %v", mode.Perm(), got, err)
		}
	}
}

// An empty file is refused rather than read as an empty token, which
// New would refuse anyway, with the remedy named here.
func TestLoadOrCreateTokenRefusesAnEmptyFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "api-token")
	if err := os.WriteFile(path, []byte("\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := LoadOrCreateToken(path)
	if err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("an empty token file was not refused as empty: %v", err)
	}
}

// A symbolic link where the token belongs is refused, not followed. The
// link's target is 0600 and holds a token of the attacker's choosing,
// which is the whole attack: the mode the daemon checks would be the
// target's, so it would pass, and the daemon would serve a secret
// somebody else already knows. The refusal names the link and the
// target.
func TestLoadOrCreateTokenRefusesASymlink(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "api-token")
	target := filepath.Join(dir, "planted")
	if err := os.WriteFile(target, []byte("sneaky-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}

	got, err := LoadOrCreateToken(path)
	if err == nil {
		t.Fatalf("a symlinked token file was followed and served %q", got)
	}
	if got != "" {
		t.Errorf("the refusal still returned a token %q", got)
	}
	for _, want := range []string{path, target, "symbolic link"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal does not say %q: %v", want, err)
		}
	}
}

// A link pointing at nothing is refused as a link rather than read
// through as a missing file and replaced: what is at the end of it is
// not this process's to create, and createToken's O_EXCL, which caught
// this before, says nothing about why.
func TestLoadOrCreateTokenRefusesADanglingSymlink(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "api-token")
	target := filepath.Join(dir, "not-there")
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadOrCreateToken(path); err == nil || !strings.Contains(err.Error(), "symbolic link") {
		t.Fatalf("a dangling symlink was not refused as a link: %v", err)
	}
	if _, err := os.Lstat(target); err == nil {
		t.Error("the refusal wrote a token through the link")
	}
}

// Anything that is not a regular file is refused rather than read: a
// directory here is a mistake, and a fifo would hang the read.
func TestLoadOrCreateTokenRefusesWhatIsNotARegularFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "api-token")
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadOrCreateToken(path); err == nil || !strings.Contains(err.Error(), "not a regular file") {
		t.Fatalf("a directory in the token's place was not refused as one: %v", err)
	}
}

// createToken will not write over a file that is already there. It is
// reached when the path did not exist a moment earlier, so what it
// guards is the moment between: two daemons starting together over one
// home must not each generate a token and serve a different one, and
// the one that loses must not silently truncate the winner's.
func TestCreateTokenWillNotReplaceAFileThatAppeared(t *testing.T) {
	path := filepath.Join(t.TempDir(), "api-token")
	if err := os.WriteFile(path, []byte("the-other-daemons-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	got, err := createToken(path)
	if err == nil {
		t.Fatalf("createToken wrote over a file that was already there, returning %q", got)
	}
	data, readErr := os.ReadFile(path)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if strings.TrimSpace(string(data)) != "the-other-daemons-token" {
		t.Errorf("the file holds %q, want the token that was there untouched", data)
	}
}
