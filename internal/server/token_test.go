package server

import (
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

// A token other users can read is refused, naming the file and the mode,
// rather than served as if it were a secret.
func TestLoadOrCreateTokenRefusesAWorldReadableFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "api-token")
	if err := os.WriteFile(path, []byte("abc\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	_, err := LoadOrCreateToken(path)
	if err == nil {
		t.Fatal("a 0644 token file was accepted")
	}
	for _, want := range []string{path, "0644", "chmod 600"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not say %q: %v", want, err)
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
