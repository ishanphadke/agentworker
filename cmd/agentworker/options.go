package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"path/filepath"

	"github.com/ishanphadke/agentworker/internal/sqlitestore"
)

// checkpointsName is the checkpoint database under the home directory. It
// is named once because two things live in that file now, and a store that
// opened a different one would record a thread's options where nothing
// resuming that thread would look.
const checkpointsName = "checkpoints.db"

// threadOptions is the runtime configuration one thread's run was invoked
// with: the flags that say which machine-local resources the run reaches,
// as opposed to what the graph does, which the definition says.
//
// It is stored so "agent resume" can build the runtime the run built.
// Without it a resume falls back to defaults, and the two halves of one
// run talk to different model servers, register different tools and are
// judged by different rules (agentworker-jes).
//
// Where it is stored follows from what it is. These values are
// machine-local by the same rule that keeps --memory-dir and --model-url
// out of the portable YAML: which server answers and where the store sits
// is deployment rather than workflow, so a definition that named them
// would stop being portable. So they go beside the thread, in the
// checkpoint database, which is already the machine-local record of that
// thread's existence.
//
// An empty field means the run left that flag unset, which is not the same
// as no record at all: a thread with no stored options was parked by a
// build that did not record them, and optionStore.Load reports the two
// apart so a resume can say which it found.
type threadOptions struct {
	ModelURL    string
	MemoryDir   string
	MemoryGroup string
	Rules       string
	Models      string
}

// optionsOf is the run's own options in the form they are stored, in one
// place so the recorded set and the flags "agent run" takes cannot drift.
func optionsOf(o runOptions) threadOptions {
	return threadOptions{
		ModelURL:    o.modelURL,
		MemoryDir:   o.memoryDir,
		MemoryGroup: o.memoryGroup,
		Rules:       o.rules,
		Models:      o.models,
	}
}

// runtimeFlags is the runtime configuration in the order it is reported,
// each entry naming the flag that carries it and how to reach that field.
// Inheritance and the report both walk this list, so a flag added to one
// is a flag added to the other.
type runtimeFlag struct {
	name  string
	field func(*threadOptions) *string
}

var runtimeFlags = []runtimeFlag{
	{"--model-url", func(o *threadOptions) *string { return &o.ModelURL }},
	{"--memory-dir", func(o *threadOptions) *string { return &o.MemoryDir }},
	{"--memory-group", func(o *threadOptions) *string { return &o.MemoryGroup }},
	{"--permissions", func(o *threadOptions) *string { return &o.Rules }},
	{"--models", func(o *threadOptions) *string { return &o.Models }},
}

// optionSource is where one flag's value came from, which is the whole of
// what the report has to say beyond the value itself.
type optionSource int

const (
	// fromThread is the inherited case: the thread's run recorded this
	// flag and the resume did not override it.
	fromThread optionSource = iota

	// fromCommandLine is the override: the person named the flag on this
	// invocation, so what the run used does not apply.
	fromCommandLine

	// fromNothing is a thread with no stored options at all, which is
	// every thread parked before runs recorded them. There is nothing to
	// inherit and the flag falls back to its own default.
	fromNothing
)

func (s optionSource) String() string {
	switch s {
	case fromCommandLine:
		return "from the command line"
	case fromThread:
		return "from the thread"
	default:
		return "not recorded"
	}
}

// resolvedOption is one flag's settled value and where it came from.
type resolvedOption struct {
	flag   string
	source optionSource
	value  string
}

// resolveOptions settles the runtime configuration a resume runs under,
// and says per flag where each value came from.
//
// The rule the design settles on: a flag named on the command line wins,
// and one left out inherits what the thread's run used rather than falling
// back to a default. Inheriting is right on the merits, since it is the
// same run and the configuration it was judged under is the configuration
// it should finish under, and reporting is what keeps it from being a
// surprise.
//
// given holds the flag names this invocation actually passed, which is the
// only way to tell "--model-url ”" from a flag left out: both leave the
// string empty, and only one of them means inherit.
//
// The stored options are the run's, not the last resume's. A thread's
// record is written once, when the run starts, so an override on one
// resume applies to that resume and does not quietly become the thread's
// configuration for every later one.
func resolveOptions(given map[string]bool, cli threadOptions, stored threadOptions, recorded bool) (threadOptions, []resolvedOption) {
	var out threadOptions
	report := make([]resolvedOption, 0, len(runtimeFlags))
	for _, f := range runtimeFlags {
		dst := f.field(&out)
		switch {
		case given[f.name]:
			*dst = *f.field(&cli)
			report = append(report, resolvedOption{f.name, fromCommandLine, *dst})
		case recorded:
			*dst = *f.field(&stored)
			report = append(report, resolvedOption{f.name, fromThread, *dst})
		default:
			report = append(report, resolvedOption{f.name, fromNothing, ""})
		}
	}
	return out, report
}

// reportOptions says what the resume is running under, flag by flag: where
// the value came from and what it is.
//
// It prints even when every value was inherited and nothing was passed,
// because "nothing was said" and "nothing was inherited" must not look
// alike: a person resuming a thread days later is applying rules and
// endpoints they may have forgotten choosing, and the block is what makes
// that visible before the run continues.
//
// An unset flag is reported as unset rather than as the default it will
// fall back to. What the flag holds is what was recorded. What an empty
// one means is each flag's own business, and printing a default here would
// be this function guessing at five of them.
func reportOptions(w io.Writer, thread string, report []resolvedOption) {
	flagWidth, sourceWidth := 0, 0
	for _, r := range report {
		if len(r.flag) > flagWidth {
			flagWidth = len(r.flag)
		}
		if n := len(r.source.String()); n > sourceWidth {
			sourceWidth = n
		}
	}

	fmt.Fprintf(w, "runtime options for thread %s\n", thread)
	for _, r := range report {
		value := r.value
		if value == "" {
			value = "(unset)"
		}
		fmt.Fprintf(w, "  %-*s  %-*s  %s\n", flagWidth, r.flag, sourceWidth, r.source, value)
	}
}

// optionStore records what a run was invoked with, keyed by thread.
//
// It is a table in the checkpoint database rather than a file of its own,
// for the reason threadOptions gives: this is machine-local bookkeeping
// about a thread, and the checkpoint database is where a thread's
// machine-local bookkeeping lives. A file beside it would also be a second
// thing to keep in step with a home directory's contents.
//
// It opens its own connection rather than borrowing the checkpointer's,
// which is not a struct field that exists outside internal/engine. Two
// connections to one SQLite file is what WAL and the busy timeout in
// sqlitestore are for, and this one writes a single row per run and reads
// a single row per resume, so it is never the writer anything queues
// behind.
type optionStore struct {
	db *sql.DB
}

const optionSchemaSQL = `
CREATE TABLE IF NOT EXISTS thread_options (
	thread_id    TEXT PRIMARY KEY,
	model_url    TEXT NOT NULL DEFAULT '',
	memory_dir   TEXT NOT NULL DEFAULT '',
	memory_group TEXT NOT NULL DEFAULT '',
	rules        TEXT NOT NULL DEFAULT '',
	models       TEXT NOT NULL DEFAULT ''
);
`

// openOptions opens the option store in home, creating its table the first
// time. The table is created rather than migrated because every column it
// has is in the CREATE TABLE above. The day a new runtime flag needs one,
// it needs a sqlitestore.MigrateColumns step as well, since CREATE TABLE
// IF NOT EXISTS does nothing to a table that is already there: see
// addedColumns in internal/engine/sqlite.go for the pattern.
func openOptions(home string) (*optionStore, error) {
	db, err := sqlitestore.Open(filepath.Join(home, checkpointsName))
	if err != nil {
		return nil, fmt.Errorf("opening the runtime option store: %w", err)
	}
	if _, err := db.Exec(optionSchemaSQL); err != nil {
		db.Close()
		return nil, fmt.Errorf("creating the runtime option schema: %w", err)
	}
	return &optionStore{db: db}, nil
}

// Close releases the connection. It leaves the database itself alone,
// which the checkpointer is still holding open.
func (s *optionStore) Close() error { return s.db.Close() }

// Save records what a run was invoked with. It is written once, after the
// thread starts: before, and a run refused for a thread id already in use
// would have overwritten that thread's record on its way to failing.
//
// The write replaces rather than refusing a second one. Start already
// guarantees one run per thread id, so a row is only ever there again on a
// store somebody has edited or pruned by hand, and failing a run over
// bookkeeping it can simply correct would be the wrong trade.
func (s *optionStore) Save(ctx context.Context, thread string, o threadOptions) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT OR REPLACE INTO thread_options (thread_id, model_url, memory_dir, memory_group, rules, models)
		 VALUES (?, ?, ?, ?, ?, ?)`,
		thread, o.ModelURL, o.MemoryDir, o.MemoryGroup, o.Rules, o.Models)
	if err != nil {
		return fmt.Errorf("recording thread %q's runtime options: %w", thread, err)
	}
	return nil
}

// Load returns what a thread's run was invoked with, and whether anything
// was recorded at all. A thread with no row is not an error: it was parked
// by a build that recorded nothing, and a resume of it inherits nothing
// and says so.
func (s *optionStore) Load(ctx context.Context, thread string) (threadOptions, bool, error) {
	var o threadOptions
	err := s.db.QueryRowContext(ctx,
		`SELECT model_url, memory_dir, memory_group, rules, models FROM thread_options WHERE thread_id = ?`,
		thread).Scan(&o.ModelURL, &o.MemoryDir, &o.MemoryGroup, &o.Rules, &o.Models)
	if errors.Is(err, sql.ErrNoRows) {
		return threadOptions{}, false, nil
	}
	if err != nil {
		return threadOptions{}, false, fmt.Errorf("reading thread %q's runtime options: %w", thread, err)
	}
	return o, true, nil
}
