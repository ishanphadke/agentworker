// Command agentworker is the CLI entrypoint described in cmd/agentworker/README.md.
//
// Only "agent validate" is implemented so far. Every other command prints a
// clear "not implemented yet" message instead of pretending to work.
package main

import (
	"fmt"
	"io"
	"os"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run is main's body, factored out so tests can drive it without touching
// os.Args or the process's actual stdout, stderr, and exit code.
func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return 2
	}

	switch args[0] {
	case "agent":
		return runAgent(args[1:], stdout, stderr)
	case "init", "chat", "up":
		fmt.Fprintf(stderr, "agentworker %s: not implemented yet\n", args[0])
		return 1
	case "-h", "--help", "help":
		usage(stdout)
		return 0
	default:
		fmt.Fprintf(stderr, "agentworker: unknown command %q\n\n", args[0])
		usage(stderr)
		return 2
	}
}

func runAgent(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "agentworker agent: missing subcommand, want one of: validate, list, run")
		return 2
	}

	switch args[0] {
	case "validate":
		return runAgentValidate(args[1:], stdout, stderr)
	case "list", "run":
		fmt.Fprintf(stderr, "agentworker agent %s: not implemented yet\n", args[0])
		return 1
	default:
		fmt.Fprintf(stderr, "agentworker agent: unknown subcommand %q, want one of: validate, list, run\n", args[0])
		return 2
	}
}

func usage(w io.Writer) {
	fmt.Fprint(w, `usage: agentworker <command> [arguments]

Commands:
  agent validate <path>   validate an agent definition
  agent list               not implemented yet
  agent run                not implemented yet
  init                     not implemented yet
  chat                     not implemented yet
  up                       not implemented yet
`)
}
