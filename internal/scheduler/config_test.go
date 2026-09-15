package scheduler

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
)

const fullSchedule = `
housekeeping:
  checkpoint_ttl: 3d
  span_ttl: 30d
schedules:
  - name: digest
    cron: "0 7 * * *"
    definition: agents/digest.yaml
    model_url: http://127.0.0.1:11434/v1
    memory_dir: /var/lib/agentworker/memory
    memory_group: notes
    permissions: /etc/agentworker/permissions.yaml
    models: /etc/agentworker/models.yaml
  - name: tidy
    every: 90m
    definition: /srv/agents/tidy.yaml
`

func TestParseReadsEverySchedule(t *testing.T) {
	cfg, err := Parse([]byte(fullSchedule), "/home/me/.agentworker")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.CheckpointTTL != 3*24*time.Hour || cfg.SpanTTL != 30*24*time.Hour {
		t.Errorf("lifetimes = %v/%v, want 3d/30d", cfg.CheckpointTTL, cfg.SpanTTL)
	}
	if len(cfg.Schedules) != 2 {
		t.Fatalf("Parse read %d schedules, want 2", len(cfg.Schedules))
	}

	digest := cfg.Schedules[0]
	if digest.Name != "digest" || digest.Trigger.String() != "cron 0 7 * * *" {
		t.Errorf("digest = %+v", digest)
	}
	// A relative definition is the file's neighbour, not the shell's.
	if want := filepath.Join("/home/me/.agentworker", "agents/digest.yaml"); digest.Definition != want {
		t.Errorf("digest definition = %q, want %q", digest.Definition, want)
	}
	wantOptions := RunOptions{
		ModelURL:    "http://127.0.0.1:11434/v1",
		MemoryDir:   "/var/lib/agentworker/memory",
		MemoryGroup: "notes",
		Rules:       "/etc/agentworker/permissions.yaml",
		Models:      "/etc/agentworker/models.yaml",
	}
	if digest.Options != wantOptions {
		t.Errorf("digest options = %+v, want %+v", digest.Options, wantOptions)
	}

	tidy := cfg.Schedules[1]
	if tidy.Trigger != (Interval{Every: 90 * time.Minute}) || tidy.Definition != "/srv/agents/tidy.yaml" {
		t.Errorf("tidy = %+v", tidy)
	}
	if tidy.Options != (RunOptions{}) {
		t.Errorf("tidy options = %+v, want every flag unset", tidy.Options)
	}
}

// The lifetimes default apart: a failed run's checkpoints to the engine's
// seven days, spans to never, since nothing rolls them up yet.
func TestParseDefaultsTheLifetimes(t *testing.T) {
	cfg, err := Parse([]byte("schedules: []\n"), ".")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.CheckpointTTL != engine.DefaultFailureExpiry {
		t.Errorf("checkpoint lifetime = %v, want engine.DefaultFailureExpiry", cfg.CheckpointTTL)
	}
	if cfg.SpanTTL != 0 {
		t.Errorf("span lifetime = %v, want never", cfg.SpanTTL)
	}
	if len(cfg.Schedules) != 0 {
		t.Errorf("schedules = %v, want none", cfg.Schedules)
	}

	never, err := Parse([]byte("housekeeping:\n  checkpoint_ttl: never\n"), ".")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if never.CheckpointTTL != 0 {
		t.Errorf("checkpoint lifetime = %v after never, want 0", never.CheckpointTTL)
	}
}

func TestParseRefusesWhatItCannotRun(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{"unknown key", "schedules:\n  - name: a\n    every: 1h\n    definition: a.yaml\n    thread: t1\n", "thread"},
		{"no name", "schedules:\n  - every: 1h\n    definition: a.yaml\n", "schedule 1: has no name"},
		{"two names", "schedules:\n  - {name: a, every: 1h, definition: a.yaml}\n  - {name: a, every: 2h, definition: b.yaml}\n", "two schedules have this name"},
		{"reserved name", "schedules:\n  - {name: housekeeping, every: 1h, definition: a.yaml}\n", "built-in housekeeping job's name"},
		{"no definition", "schedules:\n  - {name: a, every: 1h}\n", "no definition"},
		{"both triggers", "schedules:\n  - {name: a, every: 1h, cron: '0 7 * * *', definition: a.yaml}\n", "both cron and every"},
		{"no trigger", "schedules:\n  - {name: a, definition: a.yaml}\n", "neither cron nor every"},
		{"half of memory", "schedules:\n  - {name: a, every: 1h, definition: a.yaml, memory_dir: /m}\n", "memory_dir and memory_group"},
		{"every never", "schedules:\n  - {name: a, every: never, definition: a.yaml}\n", "every:"},
		{"every zero", "schedules:\n  - {name: a, every: 0m, definition: a.yaml}\n", "positive number"},
		{"every go syntax", "schedules:\n  - {name: a, every: 1h30m, definition: a.yaml}\n", "positive number"},
		{"bad cron", "schedules:\n  - {name: a, cron: 'x y z', definition: a.yaml}\n", "cron"},
		{"cron that never comes", "schedules:\n  - {name: a, cron: '0 0 31 2 *', definition: a.yaml}\n", "never comes"},
		{"bad lifetime", "housekeeping:\n  checkpoint_ttl: soon\n", "checkpoint_ttl"},
		{"bad span lifetime", "housekeeping:\n  span_ttl: 7\n", "span_ttl"},
		// A count that overflows a Duration wrapped to a negative interval,
		// which is due on every tick.
		{"every overflows", "schedules:\n  - {name: a, every: 1000000000d, definition: a.yaml}\n", "too long"},
		{"lifetime overflows", "housekeeping:\n  checkpoint_ttl: 1000000000d\n", "too long"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.body), ".")
			if err == nil {
				t.Fatalf("Parse accepted:\n%s", tt.body)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %q, want it to mention %q", err, tt.want)
			}
		})
	}
}

// Read names the file in what it refuses, and resolves against its
// directory.
func TestReadNamesTheFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "schedule.yaml")
	if err := os.WriteFile(path, []byte("schedules:\n  - {name: a, every: 1h, definition: a.yaml}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Read(path)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if want := filepath.Join(dir, "a.yaml"); cfg.Schedules[0].Definition != want {
		t.Errorf("definition = %q, want %q", cfg.Schedules[0].Definition, want)
	}

	_, err = Read(filepath.Join(dir, "missing.yaml"))
	if err == nil || !strings.Contains(err.Error(), "missing.yaml") {
		t.Errorf("Read of a missing file = %v, want an error naming it", err)
	}
	if !os.IsNotExist(errorsUnwrapAll(err)) {
		t.Errorf("Read of a missing file does not wrap the not-exist error: %v", err)
	}
}

// errorsUnwrapAll follows the chain to its root, which is what a caller
// deciding whether the file is merely absent looks at.
func errorsUnwrapAll(err error) error {
	for {
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return err
		}
		err = u.Unwrap()
	}
}

// RunOptions carries exactly the five runtime flags, so the shape stays
// the one a thread's stored options have. A field added to one and not
// the other is a flag a scheduled run silently could not set.
func TestRunOptionsAreTheFiveRuntimeFlags(t *testing.T) {
	want := []string{"ModelURL", "MemoryDir", "MemoryGroup", "Rules", "Models"}
	typ := reflect.TypeOf(RunOptions{})
	var got []string
	for i := 0; i < typ.NumField(); i++ {
		got = append(got, typ.Field(i).Name)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("RunOptions fields = %v, want %v", got, want)
	}
}

// A duration is refused at the first count that does not fit: 106751 days
// is the most a Duration holds, and one more wraps negative.
func TestParseDurationRefusesWhatDoesNotFit(t *testing.T) {
	if d, err := parseDuration("106751d"); err != nil || d != 106751*24*time.Hour {
		t.Errorf("parseDuration(106751d) = %v, %v; want the largest duration that fits", d, err)
	}
	for _, s := range []string{"106752d", "1000000000d", "9223372036854775807s"} {
		d, err := parseDuration(s)
		if err == nil {
			t.Errorf("parseDuration(%q) = %v, want a refusal", s, d)
		}
	}
}
