package scheduler

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// The dreaming block reads as a schedule less its name and definition:
// the same five runtime keys, in the same RunOptions a scheduled run and
// a thread's stored options carry, so the pass is invoked with exactly
// the shape any schedule is.
func TestParseReadsTheDreamingBlock(t *testing.T) {
	cfg, err := Parse([]byte(`
dreaming:
  cron: "0 3 * * *"
  model_url: http://127.0.0.1:11434/v1
  memory_dir: /var/lib/agentworker/memory
  memory_group: notes
  permissions: /etc/agentworker/permissions.yaml
  models: /etc/agentworker/models.yaml
schedules: []
`), ".")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.Dreaming == nil {
		t.Fatal("Parse read no dreaming block")
	}
	if cfg.Dreaming.Trigger.String() != "cron 0 3 * * *" {
		t.Errorf("trigger = %s, want cron 0 3 * * *", cfg.Dreaming.Trigger)
	}
	want := RunOptions{
		ModelURL:    "http://127.0.0.1:11434/v1",
		MemoryDir:   "/var/lib/agentworker/memory",
		MemoryGroup: "notes",
		Rules:       "/etc/agentworker/permissions.yaml",
		Models:      "/etc/agentworker/models.yaml",
	}
	if cfg.Dreaming.Options != want {
		t.Errorf("options = %+v, want %+v", cfg.Dreaming.Options, want)
	}

	// The minimum: an interval and the group. Every other flag is unset,
	// as a command line that did not pass it would leave it.
	cfg, err = Parse([]byte("dreaming: {every: 1d, memory_dir: /m, memory_group: notes}\n"), ".")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.Dreaming == nil || cfg.Dreaming.Trigger != (Interval{Every: 24 * time.Hour}) {
		t.Fatalf("dreaming = %+v, want every 24h", cfg.Dreaming)
	}
	if got, want := cfg.Dreaming.Options, (RunOptions{MemoryDir: "/m", MemoryGroup: "notes"}); got != want {
		t.Errorf("options = %+v, want %+v", got, want)
	}
}

// No block is no job, which is what a machine that consolidates nothing
// wants and what every schedule.yaml written before the block existed
// says.
func TestParseWithoutADreamingBlockSchedulesNoDream(t *testing.T) {
	cfg, err := Parse([]byte(fullSchedule), ".")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.Dreaming != nil {
		t.Errorf("dreaming = %+v, want none", cfg.Dreaming)
	}
}

// Everything a dreaming block can get wrong is refused when the file is
// read, and so is a schedule taking the built-in job's name.
func TestParseRefusesADreamingBlockItCannotRun(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{"no memory", "dreaming: {every: 1d}\n", "dreaming: needs memory_dir and memory_group"},
		{"half of memory", "dreaming: {every: 1d, memory_dir: /m}\n", "dreaming: needs memory_dir and memory_group"},
		{"no trigger", "dreaming: {memory_dir: /m, memory_group: notes}\n", "dreaming: has neither cron nor every"},
		{"both triggers", "dreaming: {every: 1d, cron: '0 3 * * *', memory_dir: /m, memory_group: notes}\n", "dreaming: has both cron and every"},
		{"bad every", "dreaming: {every: nightly, memory_dir: /m, memory_group: notes}\n", "dreaming: every:"},
		{"cron that never comes", "dreaming: {cron: '0 0 31 2 *', memory_dir: /m, memory_group: notes}\n", "dreaming: cron"},
		{"unknown key", "dreaming: {every: 1d, memory_dir: /m, memory_group: notes, definition: a.yaml}\n", "definition"},
		{"empty block", "dreaming: {}\n", "dreaming:"},
		{"schedule named dreaming", "schedules:\n  - {name: dreaming, every: 1h, definition: a.yaml}\n", "built-in dreaming job's name"},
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

// The job the block produces fires under the block's trigger and hands
// the composition root's function the block's options, and what that
// function returns is the job's outcome. A block wired with no function
// yields a job the scheduler refuses to start rather than one that fires
// into nothing.
func TestDreamingJobRunsThePassUnderTheBlocksOptions(t *testing.T) {
	d := &Dreaming{
		Trigger: Interval{Every: 24 * time.Hour},
		Options: RunOptions{MemoryDir: "/m", MemoryGroup: "notes", ModelURL: "http://127.0.0.1:9/v1"},
	}
	var got RunOptions
	runs := 0
	failure := errors.New("the model server is down")
	job := d.Job(func(ctx context.Context, o RunOptions) error {
		runs++
		got = o
		return failure
	})
	if job.Name != DreamingJob || job.Trigger != d.Trigger {
		t.Errorf("job = %s %s, want %s %s", job.Name, job.Trigger, DreamingJob, d.Trigger)
	}
	if err := job.Run(context.Background()); !errors.Is(err, failure) {
		t.Errorf("Run = %v, want the pass's own error", err)
	}
	if runs != 1 || got != d.Options {
		t.Errorf("the pass ran %d times with %+v, want once with %+v", runs, got, d.Options)
	}

	s := &Scheduler{Jobs: []Job{d.Job(nil)}}
	if err := s.start(); err == nil || !strings.Contains(err.Error(), "nothing to run") {
		t.Errorf("start with a dreaming job wired to nothing = %v, want a refusal", err)
	}
}
