package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/permissions"
)

// initCLI drives "agentworker init" against a home directory of its own,
// so no test touches the user's real one.
func initCLI(t *testing.T, home string, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errs bytes.Buffer
	full := append([]string{"init", "--home", home}, args...)
	code = run(full, &out, &errs)
	return code, out.String(), errs.String()
}

// A fresh home gets the three starters, and each one is usable by the
// command that reads it: the rules file parses through the same path
// "agent run" takes, the model file through readModels, and the starter
// agent loads as a definition.
func TestInitCreatesTheHomeDirectoryAndStarters(t *testing.T) {
	home := filepath.Join(t.TempDir(), "home")

	code, stdout, stderr := initCLI(t, home)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	rulesPath := filepath.Join(home, rulesName)
	modelsPath := filepath.Join(home, modelsName)
	agentPath := filepath.Join(home, agentsDirName, starterAgentName)
	for _, p := range []string{rulesPath, modelsPath, agentPath} {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("init did not create %s: %v", p, err)
		}
		if !strings.Contains(stdout, "wrote "+p) {
			t.Errorf("stdout does not say it wrote %s:\n%s", p, stdout)
		}
	}

	f, err := readRules(home, "")
	if err != nil {
		t.Fatalf("the starter rules file does not read back: %v", err)
	}
	if _, err := permissions.ParseRuleSet(f.Deny, f.Ask, f.Allow); err != nil {
		t.Errorf("the starter rules file does not parse: %v", err)
	}

	if _, _, err := readModels(home, ""); err != nil {
		t.Errorf("the starter model configuration does not read back: %v", err)
	}

	var vout, verr bytes.Buffer
	if code := validateFile(agentPath, &vout, &verr); code != 0 {
		t.Errorf("the starter agent does not validate (exit %d):\n%s", code, verr.String())
	}
}

// The copy init writes is the shipped sample, byte for byte. Two files
// that can drift would mean the starter a user gets is not the one the
// repository documents and tests.
func TestStarterAgentIsTheShippedSample(t *testing.T) {
	shipped, err := os.ReadFile(filepath.Join("..", "..", "agents", starterAgentName))
	if err != nil {
		t.Fatalf("reading the shipped sample: %v", err)
	}
	if !bytes.Equal(shipped, starterAgent) {
		t.Errorf("cmd/agentworker/%s has drifted from agents/%s: copy the shipped sample over it", starterAgentName, starterAgentName)
	}
}

// A second init is a no-op that says so. The rules file a user has edited
// is the one that matters most: clobbering it would silently widen or
// narrow what every run on the machine may do.
func TestInitLeavesExistingFilesAlone(t *testing.T) {
	home := t.TempDir()
	rulesPath := filepath.Join(home, rulesName)
	edited := "deny:\n  - shell\nask:\nallow:\n  - uppercase(hello*)\n"
	if err := os.WriteFile(rulesPath, []byte(edited), 0o600); err != nil {
		t.Fatalf("writing the edited rules: %v", err)
	}

	code, stdout, stderr := initCLI(t, home)
	if code != 0 {
		t.Fatalf("first init: exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if !strings.Contains(stdout, "kept "+rulesPath) {
		t.Errorf("first init does not say it kept %s:\n%s", rulesPath, stdout)
	}

	modelsPath := filepath.Join(home, modelsName)
	before, err := os.ReadFile(modelsPath)
	if err != nil {
		t.Fatalf("the first init did not write %s: %v", modelsPath, err)
	}

	code, stdout, stderr = initCLI(t, home)
	if code != 0 {
		t.Fatalf("second init: exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	for _, p := range []string{rulesPath, modelsPath, filepath.Join(home, agentsDirName, starterAgentName)} {
		if !strings.Contains(stdout, "kept "+p) {
			t.Errorf("second init does not say it kept %s:\n%s", p, stdout)
		}
		if strings.Contains(stdout, "wrote "+p) {
			t.Errorf("second init claims to have written %s:\n%s", p, stdout)
		}
	}

	got, err := os.ReadFile(rulesPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != edited {
		t.Errorf("init overwrote the edited rules file:\n%s", got)
	}
	after, err := os.ReadFile(modelsPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Errorf("the second init rewrote %s", modelsPath)
	}
}
