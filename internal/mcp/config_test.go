package mcp

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "mcp.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
	return path
}

func TestReadConfigReadsEveryServer(t *testing.T) {
	path := writeConfig(t, `
mcp:
  docs:
    command: npx
    args: ["-y", "@modelcontextprotocol/server-filesystem", "/srv/docs"]
  bare:
    command: ./server
`)
	cfg, err := ReadConfig(path)
	if err != nil {
		t.Fatalf("ReadConfig: %v", err)
	}
	want := map[string]Server{
		"docs": {Command: "npx", Args: []string{"-y", "@modelcontextprotocol/server-filesystem", "/srv/docs"}},
		"bare": {Command: "./server"},
	}
	if !reflect.DeepEqual(cfg.Servers, want) {
		t.Errorf("servers = %#v, want %#v", cfg.Servers, want)
	}
	if got, want := cfg.names(), []string{"bare", "docs"}; !reflect.DeepEqual(got, want) {
		t.Errorf("names = %v, want %v sorted", got, want)
	}
}

// A file that is absent is the ordinary state of a machine that mounts
// nothing, and the caller decides what that means, so the underlying
// error has to survive the wrapping.
func TestReadConfigReportsAMissingFileAsSuch(t *testing.T) {
	_, err := ReadConfig(filepath.Join(t.TempDir(), "mcp.yaml"))
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("err = %v, want one wrapping fs.ErrNotExist", err)
	}
}

// A key the file spells wrongly beside an otherwise complete entry is
// refused rather than ignored: read loosely, this server would start
// with no arguments and fail later in a way nothing points back at the
// file.
func TestReadConfigRefusesAKeyItDoesNotKnow(t *testing.T) {
	path := writeConfig(t, `
mcp:
  docs:
    command: npx
    arg: ["-y", "@modelcontextprotocol/server-filesystem"]
`)
	_, err := ReadConfig(path)
	if err == nil {
		t.Fatal("a misspelled key parsed, so the server would start without the arguments it was given")
	}
	if !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), "arg") {
		t.Errorf("err = %v, want it to name %s and the key", err, path)
	}
}

func TestReadConfigRefusesAServerWithNoCommand(t *testing.T) {
	path := writeConfig(t, `
mcp:
  docs:
    args: ["--root", "/srv/docs"]
`)
	_, err := ReadConfig(path)
	if err == nil || !strings.Contains(err.Error(), `server "docs" names no command`) {
		t.Fatalf("err = %v, want the server named as having no command", err)
	}
}

func TestReadConfigWithNoServersIsEmpty(t *testing.T) {
	cfg, err := ReadConfig(writeConfig(t, "mcp:\n"))
	if err != nil {
		t.Fatalf("ReadConfig: %v", err)
	}
	if len(cfg.Servers) != 0 {
		t.Errorf("servers = %v, want none", cfg.Servers)
	}
}
