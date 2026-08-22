package main

import (
	_ "embed"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
)

// agentsDirName is the directory under the home that holds the starter
// agent, and where a user's own definitions may go.
const agentsDirName = "agents"

// starterAgentName is the shipped sample init copies into the home. It is
// hello-world.yaml and not example.yaml on purpose: example.yaml reaches
// for capabilities nothing implements yet and does not load
// (agentworker-98s), and a starter that does not run is worse than none.
const starterAgentName = "hello-world.yaml"

// starterAgent is agents/hello-world.yaml, embedded so the binary can
// write it without the repository on disk. Go's embed cannot reach above
// the package directory, so this is a copy, and TestStarterAgentIsThe
// ShippedSample keeps it byte for byte the sample the repository documents
// and tests.
//
//go:embed hello-world.yaml
var starterAgent []byte

// starterRules is the permissions.yaml a fresh home gets: every section
// present and empty, so the file reads back through readRules as the no
// rules default "agent run" already has, and the comment says what the
// sections mean and where a first rule would go.
const starterRules = `# Permission rules for every run on this machine. "agent run" reads this
# file unless --permissions names another, and layers its --deny, --ask
# and --allow flags on top for the run in front of you.
#
# Rules are grouped by verdict, and deny beats ask beats allow whatever
# order they are written in:
#   deny:  the call is refused
#   ask:   the run parks until a person answers
#   allow: the call runs unattended
#
# A rule is a bare tool name (shell, matching every call to it) or a tool
# scoping a pattern (shell(rm *)). agents/README.md in the repository
# documents the grammar.
#
# No rules is the default, and it fails closed: a call matching nothing is
# an ask, so an unfamiliar graph stops and says what it wanted to do
# instead of doing it. Add allows here as you come to trust them. The
# starter agent's one call, for example:
#
#   allow:
#     - uppercase(hello*)
deny:
ask:
allow:
`

// starterModels is the models.yaml a fresh home gets: the aliases section
// readModels reads, as a commented template for the user to fill in.
const starterModels = `# Model aliases: the names definitions use (model: smart) mapped to the
# models installed on this machine. "agent run" and "agent validate" read
# this file unless --models names another. One level deep: a target is a
# model name, never another alias.
#
# Uncomment and edit for the models installed here.
aliases:
  # fast: llama3.2:3b
  # smart: gemma3:27b
  # embed: nomic-embed-text
`

// initOptions is everything "init" takes from the command line.
type initOptions struct {
	home string
}

func runInit(args []string, stdout, stderr io.Writer) int {
	var o initOptions

	fset := flag.NewFlagSet("init", flag.ContinueOnError)
	fset.SetOutput(stderr)
	fset.Usage = func() {
		fmt.Fprintln(stderr, "usage: agentworker init [flags]")
		fset.PrintDefaults()
	}
	fset.StringVar(&o.home, "home", "", "directory to create and fill (default ~/"+homeName+")")
	if err := fset.Parse(args); err != nil {
		return 2
	}
	if fset.NArg() != 0 {
		fset.Usage()
		return 2
	}

	return initHome(o, stdout, stderr)
}

// initHome creates the home directory "agent run" keeps its state in and
// writes the starters into it, leaving alone any file that is already
// there. Refusing to clobber is the whole point: permissions.yaml in
// particular is what every run on the machine may do, and a second init
// that rewrote it would silently widen or narrow that. So a second init is
// a no-op that says what it kept and exits 0.
func initHome(o initOptions, stdout, stderr io.Writer) int {
	existed := true
	if dir, err := homeDir(o.home); err == nil {
		_, statErr := os.Stat(dir)
		existed = statErr == nil
	}
	home, err := openHome(o.home)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if existed {
		fmt.Fprintf(stdout, "home %s (already there)\n", home)
	} else {
		fmt.Fprintf(stdout, "created %s\n", home)
	}

	agentPath := filepath.Join(home, agentsDirName, starterAgentName)
	starters := []struct {
		path string
		body []byte
	}{
		{filepath.Join(home, rulesName), []byte(starterRules)},
		{agentPath, starterAgent},
		{filepath.Join(home, modelsName), []byte(starterModels)},
	}
	for _, s := range starters {
		wrote, err := writeStarter(s.path, s.body)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		if wrote {
			fmt.Fprintf(stdout, "wrote %s\n", s.path)
		} else {
			fmt.Fprintf(stdout, "kept %s (already there)\n", s.path)
		}
	}

	fmt.Fprintln(stdout, "try the starter agent:")
	fmt.Fprintf(stdout, "  agentworker agent run --set 'who=[\"hello, world\"]' %s\n", agentPath)
	return 0
}

// writeStarter creates path with body unless it already exists, reporting
// which. Create-or-fail rather than stat-then-write, so two inits racing
// cannot both decide the file is absent and one overwrite the other's.
// 0o600 and 0o700 match openHome: configuration is the user's and nobody
// else's business.
func writeStarter(path string, body []byte) (wrote bool, err error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return false, fmt.Errorf("creating %s: %w", filepath.Dir(path), err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		if errors.Is(err, fs.ErrExist) {
			return false, nil
		}
		return false, fmt.Errorf("writing %s: %w", path, err)
	}
	if _, err := f.Write(body); err != nil {
		f.Close()
		return false, fmt.Errorf("writing %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return false, fmt.Errorf("writing %s: %w", path, err)
	}
	return true, nil
}
