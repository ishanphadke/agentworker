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
	"time"

	"github.com/ishanphadke/agentworker/internal/observability"
)

func runAgentSpans(args []string, stdout, stderr io.Writer) int {
	var home string

	fset := flag.NewFlagSet("agent spans", flag.ContinueOnError)
	fset.SetOutput(stderr)
	fset.Usage = func() {
		fmt.Fprintln(stderr, "usage: agentworker agent spans [flags] <thread>")
		fset.PrintDefaults()
	}
	fset.StringVar(&home, "home", "", "directory holding the span database (default ~/"+homeName+")")
	if err := fset.Parse(args); err != nil {
		return 2
	}
	// The thread is the whole of the filter. An empty one would read as
	// "every thread" to the store, so it is refused here as the usage
	// error it is rather than answering a question nobody asked.
	if fset.NArg() != 1 || fset.Arg(0) == "" {
		fset.Usage()
		return 2
	}

	return listSpans(fset.Arg(0), home, stdout, stderr)
}

// listSpans renders every span recorded for one thread, one block per
// span in the shape "agent list" prints a waiting thread in, so run, list
// and spans read as one vocabulary.
func listSpans(thread, homeFlag string, stdout, stderr io.Writer) int {
	dir, err := homeDir(homeFlag)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	// A machine nobody has run anything on has no store, which is an
	// empty trace rather than an error. Opening the store would create
	// one, so the missing file is checked first and nothing is written,
	// the way "agent list" treats the checkpoint store.
	path := filepath.Join(dir, "spans.db")
	if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
		fmt.Fprintf(stdout, "no spans recorded for thread %s\n", thread)
		return 0
	}

	store, err := observability.OpenSQLiteRecorder(path)
	if err != nil {
		fmt.Fprintf(stderr, "opening the span store: %v\n", err)
		return 1
	}
	defer store.Close()

	spans, err := store.Spans(context.Background(), observability.Filter{SessionID: thread})
	if err != nil {
		fmt.Fprintf(stderr, "reading spans: %v\n", err)
		return 1
	}
	if len(spans) == 0 {
		fmt.Fprintf(stdout, "no spans recorded for thread %s\n", thread)
		return 0
	}

	for i, s := range spans {
		if i > 0 {
			fmt.Fprintln(stdout)
		}
		writeSpan(stdout, s)
	}
	return 0
}

// writeSpan renders one span in the block writeWaiting prints: a header
// naming the thread, then indented label/value rows in one column. The
// labels are the span's own rather than writeWaiting's, since every one
// of its lines says the thread is waiting for an answer and a recorded
// span is exactly what is no longer waiting.
//
// A nil rule is printed as one rather than left out. That nil is the
// default ask having applied with nothing configured to name, which is
// the case the read path exists to make visible, and a missing line
// would hide it again. An empty tool is printed the same way: it is an
// ask a human review node raised, which had no tool to name.
func writeSpan(w io.Writer, s observability.Span) {
	fmt.Fprintf(w, "thread %s span %d\n", s.SessionID, s.Seq)
	fmt.Fprintf(w, "  time       %s\n", s.Time.UTC().Format(time.RFC3339))
	fmt.Fprintf(w, "  tool       %s\n", orNone(s.Tool))
	if s.Surface != "" {
		fmt.Fprintf(w, "  surface    %s\n", s.Surface)
	}
	fmt.Fprintf(w, "  verdict    %s\n", s.Verdict)
	rule := ""
	if s.Rule != nil {
		rule = s.Rule.String()
	}
	fmt.Fprintf(w, "  rule       %s\n", orNone(rule))
	if s.Outcome != "" {
		fmt.Fprintf(w, "  outcome    %s\n", s.Outcome)
	}
	switch {
	case s.Ask != nil && s.Ask.Approved:
		fmt.Fprintf(w, "  answer     approved after %s\n", s.Ask.Latency)
	case s.Ask != nil:
		fmt.Fprintf(w, "  answer     denied after %s\n", s.Ask.Latency)
	case s.Abandoned:
		fmt.Fprintf(w, "  answer     abandoned after %s\n", s.Waited)
	}
	if s.Ref != "" {
		fmt.Fprintf(w, "  ref        %s\n", s.Ref)
	}
}

func orNone(s string) string {
	if s == "" {
		return "(none)"
	}
	return s
}
