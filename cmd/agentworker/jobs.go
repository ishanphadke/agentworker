package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/jobs"
)

// jobsShown bounds "agentworker jobs", newest first.
const jobsShown = 20

// runJobs is "agentworker jobs": the daemon's queue, read from its
// database rather than its API, so it answers whether or not the daemon is
// up. An answer given here is picked up by a running daemon within
// queuePoll, and by the next one otherwise.
func runJobs(args []string, stdout, stderr io.Writer) int {
	var home string
	fset := flag.NewFlagSet("jobs", flag.ContinueOnError)
	fset.SetOutput(stderr)
	fset.Usage = func() {
		fmt.Fprintln(stderr, "usage: agentworker jobs [flags]")
		fmt.Fprintln(stderr, "       agentworker jobs [flags] continue|abandon <job>")
		fset.PrintDefaults()
	}
	fset.StringVar(&home, "home", "", "directory holding the queue (default ~/"+homeName+")")
	if err := fset.Parse(args); err != nil {
		return 2
	}

	var (
		action jobs.Action
		id     int64
	)
	switch fset.NArg() {
	case 0:
	case 2:
		action = jobs.Action(fset.Arg(0))
		n, err := strconv.ParseInt(fset.Arg(1), 10, 64)
		if err != nil || (action != jobs.Continue && action != jobs.Abandon) {
			fset.Usage()
			return 2
		}
		id = n
	default:
		fset.Usage()
		return 2
	}

	dir, err := homeDir(home)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	// Opening the queue would create one, so a missing file is checked for
	// first, as "agent list" does.
	path := filepath.Join(dir, jobsName)
	if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
		if action != "" {
			fmt.Fprintf(stderr, "no job %d: the daemon has never queued anything in %s\n", id, dir)
			return 1
		}
		fmt.Fprintln(stdout, "no jobs")
		return 0
	}
	store, err := jobs.Open(path)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer store.Close()

	ctx := context.Background()
	if action == "" {
		return listJobs(ctx, store, stdout, stderr)
	}

	checkpoints, err := engine.OpenSQLite(filepath.Join(dir, checkpointsName))
	if err != nil {
		fmt.Fprintf(stderr, "opening the checkpoint store: %v\n", err)
		return 1
	}
	defer checkpoints.Close()
	if _, err := answerJob(ctx, store, checkpoints, id, action); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if action == jobs.Continue {
		fmt.Fprintf(stdout, "job %d is back in line, and \"agentworker up\" will continue it\n", id)
	} else {
		fmt.Fprintf(stdout, "job %d is abandoned\n", id)
	}
	return 0
}

func listJobs(ctx context.Context, store *jobs.Store, stdout, stderr io.Writer) int {
	// What needs an answer is shown whatever its age, ahead of the rest.
	asking, err := store.List(ctx, jobs.Filter{Statuses: []jobs.Status{jobs.Interrupted}})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	list, err := store.List(ctx, jobs.Filter{Limit: jobsShown})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if len(list) == 0 {
		fmt.Fprintln(stdout, "no jobs")
		return 0
	}
	for _, j := range asking {
		fmt.Fprintf(stdout, "job %d needs an answer: %s\n", j.ID, j.Reason)
		fmt.Fprintf(stdout, "  agentworker jobs continue %d\n  agentworker jobs abandon %d\n\n", j.ID, j.ID)
	}
	for _, j := range list {
		what := j.Source
		if what == "" {
			what = j.Kind
		}
		fmt.Fprintf(stdout, "%-5d %-11s %-9s %s  %s  %s\n", j.ID, j.Status, j.Priority, j.Created.Format(time.DateTime), what, j.Thread)
	}
	return 0
}
