package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"path/filepath"
	"sort"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/memory"
	"github.com/ishanphadke/agentworker/internal/models"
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
	models       TEXT NOT NULL DEFAULT '',
	resolved_models TEXT NOT NULL DEFAULT ''
);
`

// addedOptionColumns are the columns thread_options gained after its first
// release. CREATE TABLE IF NOT EXISTS does nothing to a table an older
// build wrote, so each needs its own step, and a thread that build parked
// still reads: the missing column reads as its empty default, which means
// nothing was recorded.
var addedOptionColumns = []sqlitestore.Column{
	{Name: "resolved_models", Decl: "TEXT NOT NULL DEFAULT ''"},
}

// openOptions opens the option store in home, creating its table the first
// time and adding any column an older build's table lacks.
func openOptions(home string) (*optionStore, error) {
	db, err := sqlitestore.Open(filepath.Join(home, checkpointsName))
	if err != nil {
		return nil, fmt.Errorf("opening the runtime option store: %w", err)
	}
	if _, err := db.Exec(optionSchemaSQL); err != nil {
		db.Close()
		return nil, fmt.Errorf("creating the runtime option schema: %w", err)
	}
	if err := sqlitestore.MigrateColumns(db, "thread_options", addedOptionColumns); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrating the runtime option schema: %w", err)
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
// bookkeeping it can simply correct would be the wrong trade. A replaced
// row loses the resolutions it held, since those were another run's.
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

// resolvedModel is one model name an invocation sends and what it was sent
// as: the concrete model the alias table turned it into, and the endpoint
// the request went to.
//
// Name is what the definition, or the memory store's embedding index,
// says. Aliased says whether the table mapped it. A name the table does
// not hold is recorded too, with Model equal to Name, because it is still
// a model that ran and the record is of what ran.
//
// Endpoint is the server's base URL with userinfo, query and fragment
// removed (see endpointOf). It is never a credential: the API key travels
// in a header read from the environment, which nothing here sees.
type resolvedModel struct {
	Name     string `json:"name"`
	Model    string `json:"model"`
	Endpoint string `json:"endpoint"`
	Aliased  bool   `json:"aliased"`
}

// modelResolution is what one invocation of a thread resolved: the run
// that started it, or one resume of it. By is resolvedByRun or
// resolvedByResume.
//
// A resume records its own resolution rather than leaning on the run's,
// because it resolves again. It reads models.yaml afresh, and a table
// edited while the thread waited sends the rest of the run to a different
// model. The history is of what each half actually sent, so a thread whose
// halves disagree says so.
//
// This is kept apart from threadOptions on purpose. threadOptions is what
// a resume inherits and is written once per run, while this is appended to
// by every invocation and is never inherited: a resume always resolves for
// itself. It is also the start of record provenance for agentworker-k7e,
// which needs to know which model wrote something.
type modelResolution struct {
	By     string          `json:"by"`
	At     time.Time       `json:"at"`
	Models []resolvedModel `json:"models"`
}

const (
	resolvedByRun    = "run"
	resolvedByResume = "resume"
)

// resolveModels is every model name g and the store's embedding index will
// send, resolved through aliases and paired with the endpoint modelURL
// names, sorted by name with each name once.
//
// The names are read off the graph rather than caught as requests go out,
// so the record is written before the first node runs and does not depend
// on which branches the run happens to take. A subgraph's nodes are inlined
// at load, so they are in g.Nodes like any other.
func resolveModels(g *engine.Graph, aliases models.Aliases, modelURL string, embed memory.Embedder) []resolvedModel {
	endpoint := endpointOf(modelURL)
	seen := map[string]bool{}
	var out []resolvedModel
	add := func(name string) {
		if name == "" || seen[name] {
			return
		}
		seen[name] = true
		model, aliased := aliases.Resolve(name)
		out = append(out, resolvedModel{Name: name, Model: model, Endpoint: endpoint, Aliased: aliased})
	}
	for i := range g.Nodes {
		n := &g.Nodes[i]
		switch {
		case n.Model != nil:
			add(n.Model.Model)
		case n.Agent != nil:
			add(n.Agent.Model)
		}
	}
	if e, ok := embed.(modelEmbedder); ok {
		add(e.index.Model)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// endpointOf is the base URL a model request goes to, in the form it is
// recorded: the default when the flag is unset, and with userinfo, query
// and fragment dropped. A key put in the URL rather than in the
// environment would otherwise be written into the database and printed by
// every resume. Dropping those parts loses nothing the record is for,
// since none of them say where the request went.
func endpointOf(modelURL string) string {
	if modelURL == "" {
		modelURL = models.DefaultBaseURL
	}
	u, err := url.Parse(modelURL)
	if err != nil {
		return "(an endpoint that does not parse as a URL)"
	}
	u.User = nil
	u.RawQuery = ""
	u.ForceQuery = false
	u.Fragment = ""
	u.RawFragment = ""
	return u.String()
}

// RecordResolution appends what one invocation resolved to its thread's
// row. recorded is false when the thread has no row, which is a thread
// parked by a build that stored no options. There is nothing to attach the
// resolution to, and inventing a row would make a later resume report
// options inherited "from the thread" that the thread never recorded.
func (s *optionStore) RecordResolution(ctx context.Context, thread string, r modelResolution) (recorded bool, err error) {
	wrap := func(err error) error {
		return fmt.Errorf("recording thread %q's resolved models: %w", thread, err)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, wrap(err)
	}
	defer tx.Rollback()

	var raw string
	err = tx.QueryRowContext(ctx, `SELECT resolved_models FROM thread_options WHERE thread_id = ?`, thread).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, wrap(err)
	}
	history, err := decodeResolutions(raw)
	if err != nil {
		return false, wrap(err)
	}
	data, err := json.Marshal(append(history, r))
	if err != nil {
		return false, wrap(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE thread_options SET resolved_models = ? WHERE thread_id = ?`, string(data), thread); err != nil {
		return false, wrap(err)
	}
	if err := tx.Commit(); err != nil {
		return false, wrap(err)
	}
	return true, nil
}

// Resolutions returns what each invocation of a thread resolved, oldest
// first. A thread with no row, or one recorded before resolutions were,
// has none.
func (s *optionStore) Resolutions(ctx context.Context, thread string) ([]modelResolution, error) {
	var raw string
	err := s.db.QueryRowContext(ctx, `SELECT resolved_models FROM thread_options WHERE thread_id = ?`, thread).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading thread %q's resolved models: %w", thread, err)
	}
	history, err := decodeResolutions(raw)
	if err != nil {
		return nil, fmt.Errorf("reading thread %q's resolved models: %w", thread, err)
	}
	return history, nil
}

func decodeResolutions(raw string) ([]modelResolution, error) {
	if raw == "" {
		return nil, nil
	}
	var history []modelResolution
	if err := json.Unmarshal([]byte(raw), &history); err != nil {
		return nil, err
	}
	return history, nil
}

// reportResolved says which model each name the resume sends resolves to,
// beneath the runtime options it inherited. The models file is one of
// those options, and what it resolves to is the part a person cannot read
// off the flag.
func reportResolved(w io.Writer, resolved []resolvedModel) {
	fmt.Fprintln(w, "models resolved for this resume")
	if len(resolved) == 0 {
		fmt.Fprintln(w, "  (the definition names no model)")
		return
	}
	width := 0
	for _, r := range resolved {
		if len(r.Name) > width {
			width = len(r.Name)
		}
	}
	for _, r := range resolved {
		model := r.Model
		if !r.Aliased {
			model += " (not an alias)"
		}
		fmt.Fprintf(w, "  %-*s  %s at %s\n", width, r.Name, model, r.Endpoint)
	}
}

// reportResolutionChanges says, one line per name, where this resume
// resolves a name differently from the invocation before it: another
// model, or the same model at another endpoint. A name only one of the two
// sends is a change to the definition rather than to the resolution, so it
// is left out.
//
// It says nothing for a thread with no earlier resolution, which is one
// recorded before resolutions were. There is nothing to compare against,
// and reportResolved has already said what runs now.
func reportResolutionChanges(w io.Writer, thread string, prev []modelResolution, now []resolvedModel) {
	if len(prev) == 0 {
		return
	}
	last := prev[len(prev)-1]
	who := "the run"
	if last.By == resolvedByResume {
		who = "the last resume"
	}
	before := make(map[string]resolvedModel, len(last.Models))
	for _, m := range last.Models {
		before[m.Name] = m
	}
	for _, m := range now {
		b, ok := before[m.Name]
		if !ok || (b.Model == m.Model && b.Endpoint == m.Endpoint) {
			continue
		}
		fmt.Fprintf(w, "thread %s: model %q now resolves to %q at %s, where %s resolved it to %q at %s\n",
			thread, m.Name, m.Model, m.Endpoint, who, b.Model, b.Endpoint)
	}
}
