// Command agentworker is the CLI entrypoint described in cmd/agentworker/README.md.
//
// "init", "agent validate", "agent run", "agent list", "agent resume",
// "agent spans", "memory serve", "schedule run", "chat", "jobs" and "up" are
// implemented, which is every command this binary offers.
//
// Exit codes are shared across the subcommands: 0 succeeded, 1 the command
// ran and the answer was no, 2 the command line was wrong, and 3 the run
// stopped to wait for a person (see exitParked).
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
	case "init":
		return runInit(args[1:], stdout, stderr)
	case "memory":
		return runMemory(args[1:], stdout, stderr)
	case "schedule":
		return runSchedule(args[1:], stdout, stderr)
	case "jobs":
		return runJobs(args[1:], stdout, stderr)
	case "up":
		return runUp(args[1:], stdout, stderr)
	case "chat":
		return runChat(args[1:], stdout, stderr)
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
		fmt.Fprintln(stderr, "agentworker agent: missing subcommand, want one of: validate, run, list, resume, spans")
		return 2
	}

	switch args[0] {
	case "validate":
		return runAgentValidate(args[1:], stdout, stderr)
	case "run":
		return runAgentRun(args[1:], stdout, stderr)
	case "list":
		return runAgentList(args[1:], stdout, stderr)
	case "resume":
		return runAgentResume(args[1:], stdout, stderr)
	case "spans":
		return runAgentSpans(args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "agentworker agent: unknown subcommand %q, want one of: validate, run, list, resume, spans\n", args[0])
		return 2
	}
}

func usage(w io.Writer) {
	fmt.Fprint(w, `usage: agentworker <command> [arguments]

Commands:
  agent validate <path>              validate an agent definition
  agent run <path>                   run an agent definition to completion or to a pause
  agent list <definition>            show the threads waiting for a person
  agent resume <def> <thread> [<route>]  answer a parked thread and continue it
  agent spans <thread>               show every tool call recorded for a thread
  init                               create ~/.agentworker with starter configuration
  memory serve --memory-dir DIR      serve a memory store to an MCP client over stdio
  schedule run                       run housekeeping and the machine's schedule.yaml until interrupted
  chat                               talk to a model, with this machine's tools, until you end it
  jobs                               show the daemon's queue, and answer a job a crash interrupted
  up                                 run the scheduler and serve the API over the same functions until interrupted
`)
}
