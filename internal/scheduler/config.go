package scheduler

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/goccy/go-yaml"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// HousekeepingJob is the name of the built-in job, reserved so a schedule
// cannot shadow it in the log or in the state file.
const HousekeepingJob = "housekeeping"

// Config is what schedule.yaml holds once read: the jobs this machine runs
// and the lifetimes its housekeeping enforces.
//
// It is machine-local configuration, kept beside models.yaml under the
// home directory for the same reason the runtime flags it carries are
// flags rather than fields of a definition: which server answers, where
// the memory store sits and what runs at seven on this machine are
// deployment, and a portable YAML that named them would stop being
// portable.
type Config struct {
	Schedules []Schedule

	// Dreaming is the built-in memory consolidation job, or nil when the
	// file has no dreaming block, which is a machine that consolidates
	// nothing.
	Dreaming *Dreaming

	// CheckpointTTL is how long a failed run's checkpoints are kept
	// before housekeeping deletes them (see engine.ExpireFailures), and
	// zero keeps them forever. It defaults to engine.DefaultFailureExpiry.
	// It reaches every failed thread in the store, whichever graph ran it
	// and whatever that graph's retention policy says: on_failure:
	// keep_all keeps a failure until this lifetime, not for good.
	CheckpointTTL time.Duration

	// SpanTTL is how long spans are kept before housekeeping deletes
	// them, and zero keeps them forever, which is the default.
	// internal/engine/DESIGN.md gives spans a seven-day lifetime paired
	// with a per-day rollup that preserves what the permission advisor
	// needs, and the rollup does not exist yet: deleting spans without it
	// deletes the advisor's only input, which internal/observability's
	// README says nothing can recover. So the knob exists and the default
	// declines to turn it.
	SpanTTL time.Duration
}

// Schedule is one job the machine runs: a definition, when to run it, and
// the runtime flags the run is invoked with.
type Schedule struct {
	Name       string
	Trigger    Trigger
	Definition string
	Options    RunOptions
}

// RunOptions are the runtime flags a scheduled run inherits, in the shape
// "agent run" records beside a thread and "agent resume" reads back: the
// five flags that say which machine-local resources a run reaches, as
// opposed to what the graph does, which the definition says. Each field
// is the flag it stands for, and a schedule leaving one empty leaves the
// flag unset, exactly as a command line that did not pass it would.
type RunOptions struct {
	ModelURL    string
	MemoryDir   string
	MemoryGroup string
	Rules       string
	Models      string
}

// scheduleFile is schedule.yaml on the wire. Keys are the flags they
// stand for, in the file's own spelling.
type scheduleFile struct {
	Housekeeping housekeepingYAML `yaml:"housekeeping"`
	Dreaming     *dreamingYAML    `yaml:"dreaming"`
	Schedules    []scheduleYAML   `yaml:"schedules"`
}

type housekeepingYAML struct {
	CheckpointTTL string `yaml:"checkpoint_ttl"`
	SpanTTL       string `yaml:"span_ttl"`
}

type scheduleYAML struct {
	Name        string `yaml:"name"`
	Cron        string `yaml:"cron"`
	Every       string `yaml:"every"`
	Definition  string `yaml:"definition"`
	ModelURL    string `yaml:"model_url"`
	MemoryDir   string `yaml:"memory_dir"`
	MemoryGroup string `yaml:"memory_group"`
	Permissions string `yaml:"permissions"`
	Models      string `yaml:"models"`
}

// dreamingYAML is the dreaming block on the wire: a schedule's keys less
// the name, which is the built-in job's, and the definition, which is
// the pass the build ships.
type dreamingYAML struct {
	Cron        string `yaml:"cron"`
	Every       string `yaml:"every"`
	ModelURL    string `yaml:"model_url"`
	MemoryDir   string `yaml:"memory_dir"`
	MemoryGroup string `yaml:"memory_group"`
	Permissions string `yaml:"permissions"`
	Models      string `yaml:"models"`
}

// Read loads schedule.yaml from path. A relative definition in it is
// resolved against the file's own directory, the way a definition
// resolves its subgraph sources, so the file means the same thing
// whatever directory the daemon was started from.
func Read(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("schedule %s: %w", path, err)
	}
	cfg, err := Parse(data, filepath.Dir(path))
	if err != nil {
		return nil, fmt.Errorf("schedule %s: %w", path, err)
	}
	return cfg, nil
}

// Parse reads the file's contents, resolving relative definitions against
// base. Everything it can refuse it refuses here: an unknown key, a job
// with no name or two with one, a trigger that is missing, doubled or
// unreadable, a memory flag without its pair, a lifetime that does not
// parse. Every one of those would otherwise surface at the moment a job
// was due, hours after anyone was watching.
func Parse(data []byte, base string) (*Config, error) {
	var f scheduleFile
	if err := yaml.UnmarshalWithOptions(data, &f, yaml.Strict()); err != nil {
		return nil, err
	}

	cfg := &Config{}
	var err error
	if cfg.CheckpointTTL, err = parseLifetime(f.Housekeeping.CheckpointTTL, engine.DefaultFailureExpiry); err != nil {
		return nil, fmt.Errorf("housekeeping checkpoint_ttl: %w", err)
	}
	if cfg.SpanTTL, err = parseLifetime(f.Housekeeping.SpanTTL, 0); err != nil {
		return nil, fmt.Errorf("housekeeping span_ttl: %w", err)
	}
	if f.Dreaming != nil {
		if cfg.Dreaming, err = parseDreaming(*f.Dreaming); err != nil {
			return nil, fmt.Errorf("dreaming: %w", err)
		}
	}

	names := make(map[string]bool, len(f.Schedules))
	for i, w := range f.Schedules {
		s, err := parseSchedule(w, base)
		if err != nil {
			if w.Name != "" {
				return nil, fmt.Errorf("schedule %q: %w", w.Name, err)
			}
			return nil, fmt.Errorf("schedule %d: %w", i+1, err)
		}
		if names[s.Name] {
			return nil, fmt.Errorf("schedule %q: two schedules have this name", s.Name)
		}
		names[s.Name] = true
		cfg.Schedules = append(cfg.Schedules, s)
	}
	return cfg, nil
}

func parseSchedule(w scheduleYAML, base string) (Schedule, error) {
	switch {
	case w.Name == "":
		return Schedule{}, errors.New("has no name, and the name is how its firings are remembered and reported")
	case w.Name == HousekeepingJob:
		return Schedule{}, fmt.Errorf("%q is the built-in housekeeping job's name", w.Name)
	case w.Name == DreamingJob:
		return Schedule{}, fmt.Errorf("%q is the built-in dreaming job's name", w.Name)
	case w.Definition == "":
		return Schedule{}, errors.New("has no definition to run")
	case (w.MemoryDir == "") != (w.MemoryGroup == ""):
		return Schedule{}, errors.New("memory_dir and memory_group configure memory together: give both or neither")
	}

	trigger, err := parseTrigger(w.Cron, w.Every)
	if err != nil {
		return Schedule{}, err
	}

	def := w.Definition
	if !filepath.IsAbs(def) {
		def = filepath.Join(base, def)
	}

	return Schedule{
		Name:       w.Name,
		Trigger:    trigger,
		Definition: def,
		Options: RunOptions{
			ModelURL:    w.ModelURL,
			MemoryDir:   w.MemoryDir,
			MemoryGroup: w.MemoryGroup,
			Rules:       w.Permissions,
			Models:      w.Models,
		},
	}, nil
}

// parseTrigger reads a job's trigger from the two keys that can name one,
// of which exactly one may.
func parseTrigger(cron, every string) (Trigger, error) {
	switch {
	case cron != "" && every != "":
		return nil, errors.New("has both cron and every, and a job fires on one or the other")
	case cron == "" && every == "":
		return nil, errors.New("has neither cron nor every, so nothing says when it runs")
	case every != "":
		d, err := parseDuration(every)
		if err != nil {
			return nil, fmt.Errorf("every: %w", err)
		}
		return Interval{Every: d}, nil
	}
	c, err := ParseCron(cron)
	if err != nil {
		return nil, err
	}
	if c.Next(time.Now()).IsZero() {
		return nil, fmt.Errorf("cron %q names a date that never comes", cron)
	}
	return c, nil
}

// parseDreaming reads the dreaming block. The memory pair is required
// rather than paired, as a schedule's is, because a dream with no group
// has nothing to consolidate: a block that names no store is refused
// here rather than left to fire and fail every night.
func parseDreaming(w dreamingYAML) (*Dreaming, error) {
	if w.MemoryDir == "" || w.MemoryGroup == "" {
		return nil, errors.New("needs memory_dir and memory_group, which name the group the pass consolidates")
	}
	trigger, err := parseTrigger(w.Cron, w.Every)
	if err != nil {
		return nil, err
	}
	return &Dreaming{
		Trigger: trigger,
		Options: RunOptions{
			ModelURL:    w.ModelURL,
			MemoryDir:   w.MemoryDir,
			MemoryGroup: w.MemoryGroup,
			Rules:       w.Permissions,
			Models:      w.Models,
		},
	}, nil
}

// parseLifetime reads a housekeeping lifetime: empty takes the default,
// never is zero, and anything else is a duration.
func parseLifetime(s string, def time.Duration) (time.Duration, error) {
	switch s {
	case "":
		return def, nil
	case "never":
		return 0, nil
	}
	return parseDuration(s)
}

// parseDuration reads a positive number followed by s, m, h or d, the
// grammar a human node's expires field takes in a definition, so a person
// who has written one file has learned the other's.
func parseDuration(s string) (time.Duration, error) {
	if s == "" {
		return 0, errors.New("want a positive number followed by s, m, h, or d")
	}
	unit := s[len(s)-1]
	n, err := strconv.Atoi(strings.TrimSuffix(s, string(unit)))
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%q must be a positive number followed by s, m, h, or d", s)
	}
	var one time.Duration
	switch unit {
	case 's':
		one = time.Second
	case 'm':
		one = time.Minute
	case 'h':
		one = time.Hour
	case 'd':
		one = 24 * time.Hour
	default:
		return 0, fmt.Errorf("%q has unknown unit %q, want s, m, h, or d", s, string(unit))
	}
	// A count that does not fit a Duration wraps, and a wrapped interval
	// is negative and due on every tick, so the product has to divide
	// back to the count.
	d := time.Duration(n) * one
	if d <= 0 || d/one != time.Duration(n) {
		return 0, fmt.Errorf("%q is too long to be a duration", s)
	}
	return d, nil
}
