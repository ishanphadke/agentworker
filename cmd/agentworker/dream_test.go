package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/memory"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/permissions"
	"github.com/ishanphadke/agentworker/internal/scheduler"
)

// The three overlapping records a dream consolidates, and what the
// scripted model consolidates them into.
var dreamOverlap = []string{
	"The vendor may terminate the agreement on thirty days written notice.",
	"Termination of the vendor contract: 30 days notice, in writing.",
	"Either side can end the vendor contract with thirty days written notice; the vendor confirmed this by email on 3 March.",
}

const dreamConsolidated = "The vendor agreement can be ended by either side on thirty (30) days written notice, which the vendor confirmed by email on 3 March."

// seedDream leaves the three records in group the way three earlier runs
// would have: written on a run branch and merged. The store is closed
// again before returning, since whoever runs the dream takes the
// directory's lock.
func seedDream(t *testing.T, dir, group string) []string {
	t.Helper()
	ctx := context.Background()
	store, err := memory.Open(ctx, dir, memory.Options{})
	if err != nil {
		t.Fatalf("opening the memory store: %v", err)
	}
	defer store.Close()
	if err := store.CreateGroup(ctx, group); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	run, err := store.Fork(ctx, group, "earlier-run")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	ids := make([]string, len(dreamOverlap))
	for i, content := range dreamOverlap {
		if ids[i], _, err = store.PutRecord(ctx, run, memory.Origin{Thread: "earlier-run", Seq: i}, content); err != nil {
			t.Fatalf("seeding record %d: %v", i, err)
		}
	}
	if err := store.Merge(ctx, run); err != nil {
		t.Fatalf("merging the seed run: %v", err)
	}
	return ids
}

// dreamState is what the group holds once nothing else has it open: its
// live records' contents, what each seeded original is superseded by,
// and the run branches left in the store.
type dreamState struct {
	live       []string
	superseded []string
	branches   []memory.Run
}

func readDream(t *testing.T, dir, group string, ids []string) dreamState {
	t.Helper()
	ctx := context.Background()
	store, err := memory.Open(ctx, dir, memory.Options{})
	if err != nil {
		t.Fatalf("reopening the memory store: %v", err)
	}
	defer store.Close()
	var st dreamState
	recs, err := store.Records(ctx, group)
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	for _, r := range recs {
		st.live = append(st.live, r.Content)
	}
	for _, id := range ids {
		r, err := store.GetRecord(ctx, group, id)
		if err != nil {
			t.Fatalf("original %s is no longer readable: %v", id, err)
		}
		st.superseded = append(st.superseded, r.SupersededBy)
	}
	if st.branches, err = store.Runs(ctx); err != nil {
		t.Fatalf("Runs: %v", err)
	}
	return st
}

// dreamReplies scripts a whole dream: load the group, search it, write
// the consolidated record over the three, and stop.
func dreamReplies(ids []string) []string {
	write, _ := json.Marshal(map[string]any{"group": "notes", "tier": "record", "content": dreamConsolidated, "supersedes": ids})
	return []string{
		toolCallReply("c1", "load_memory", `{"group":"notes"}`, 90, 10),
		toolCallReply("c2", "read_memory", `{"group":"notes","query":"vendor"}`, 90, 10),
		toolCallReply("c3", "update_memory", string(write), 90, 10),
		textReply("Nothing left to consolidate.", 90, 10),
	}
}

func dreamSpans(t *testing.T, home, thread string) []observability.Span {
	t.Helper()
	store, err := observability.OpenSQLiteRecorder(filepath.Join(home, spansName))
	if err != nil {
		t.Fatalf("opening the span store: %v", err)
	}
	defer store.Close()
	spans, err := store.Spans(context.Background(), observability.Filter{SessionID: thread})
	if err != nil {
		t.Fatalf("Spans: %v", err)
	}
	return spans
}

// dreamThread reads the thread id a dream reported, past whatever other
// runs the same output holds.
func dreamThread(t *testing.T, stdout string) string {
	t.Helper()
	_, rest, found := strings.Cut(stdout, "as thread dreaming-")
	if !found {
		t.Fatalf("stdout does not name the dream's thread:\n%s", stdout)
	}
	suffix, _, _ := strings.Cut(rest, "\n")
	return "dreaming-" + suffix
}

// The acceptance at the composition level: one pass over a group holding
// three overlapping records, through the registry "agent run" builds,
// leaves the group with one consolidated record that supersedes the
// three, merged by the same completion loop, with every call spanned
// under the bundled own-group rules and the invocation recorded beside
// the thread the way a run's is.
func TestRunDreamingConsolidatesAGroupThroughTheSharedRegistry(t *testing.T) {
	home, dir := t.TempDir(), t.TempDir()
	ids := seedDream(t, dir, "notes")
	model := &scriptedModel{replies: dreamReplies(ids)}
	url := model.start(t)

	var stdout, stderr bytes.Buffer
	code := runDreaming(context.Background(), runOptions{home: home, modelURL: url, memoryDir: dir, memoryGroup: "notes"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
	}
	for _, want := range []string{`running "dreaming" over memory group "notes" as thread dreaming-`, "succeeded at checkpoint"} {
		if !strings.Contains(stdout.String(), want) {
			t.Errorf("stdout does not say %q:\n%s", want, stdout.String())
		}
	}
	thread := dreamThread(t, stdout.String())

	st := readDream(t, dir, "notes", ids)
	if len(st.live) != 1 || st.live[0] != dreamConsolidated {
		t.Errorf("the group holds %v, want only the consolidated record", st.live)
	}
	for i, by := range st.superseded {
		if by == "" {
			t.Errorf("original %d is still live, want it superseded by the consolidated record", i)
		}
	}
	if len(st.branches) != 0 {
		t.Errorf("run branches %v survive, want the dream's merged and gone", st.branches)
	}

	store, err := openOptions(home)
	if err != nil {
		t.Fatalf("opening the options store: %v", err)
	}
	defer store.Close()
	got, found, err := store.Load(context.Background(), thread)
	if err != nil || !found {
		t.Fatalf("Load(%s) = %+v, %v, %v; want the dream's options recorded", thread, got, found, err)
	}
	if want := (threadOptions{ModelURL: url, MemoryDir: dir, MemoryGroup: "notes"}); got != want {
		t.Errorf("stored options = %+v, want %+v", got, want)
	}
	history, err := store.Resolutions(context.Background(), thread)
	if err != nil || len(history) != 1 || history[0].By != resolvedByRun || len(history[0].Models) == 0 {
		t.Fatalf("Resolutions(%s) = %+v, %v; want the dream's models recorded as its run", thread, history, err)
	}
	for _, m := range history[0].Models {
		if m.Endpoint != url {
			t.Errorf("the dream recorded %q as sent to %q, want %q", m.Name, m.Endpoint, url)
		}
	}

	spans := dreamSpans(t, home, thread)
	if len(spans) != 3 {
		t.Fatalf("recorded %d spans for the dream, want one per tool call: %+v", len(spans), spans)
	}
	for i, want := range []struct{ tool, surface, rule string }{
		{"load_memory", "notes", "load_memory(notes)"},
		{"read_memory", "vendor", "read_memory"},
		{"update_memory", "notes/record", "update_memory(notes/*)"},
	} {
		sp := spans[i]
		rule := ""
		if sp.Rule != nil {
			rule = sp.Rule.String()
		}
		if sp.Tool != want.tool || sp.Surface != want.surface || sp.Verdict != permissions.VerdictAllow || rule != want.rule {
			t.Errorf("span %d = %s(%s) %v by %q, want %s(%s) allow by %q", i, sp.Tool, sp.Surface, sp.Verdict, rule, want.tool, want.surface, want.rule)
		}
	}
	if got := threadCheckpoints(t, home, thread); got != 1 {
		t.Errorf("thread holds %d checkpoints, want only its last under the pass's report_only retention", got)
	}
}

// A dream whose draft fails is discarded by the same completion loop
// that discards any failed run: the model writes its record and then the
// server stops answering, the run fails, and the group is exactly as it
// was with no branch left behind.
func TestRunDreamingDiscardsAFailedDraft(t *testing.T) {
	home, dir := t.TempDir(), t.TempDir()
	ids := seedDream(t, dir, "notes")
	model := &scriptedModel{replies: dreamReplies(ids)[2:3]}

	var stdout, stderr bytes.Buffer
	code := runDreaming(context.Background(), runOptions{home: home, modelURL: model.start(t), memoryDir: dir, memoryGroup: "notes"}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "failed at node \"dream\"") || !strings.Contains(stderr.String(), "ran out of scripted replies") {
		t.Errorf("stderr does not report the failed draft:\n%s", stderr.String())
	}

	st := readDream(t, dir, "notes", ids)
	if len(st.live) != 3 {
		t.Errorf("the group holds %v, want the three originals untouched", st.live)
	}
	for i, by := range st.superseded {
		if by != "" {
			t.Errorf("original %d is superseded by %s after a failed dream", i, by)
		}
	}
	if len(st.branches) != 0 {
		t.Errorf("run branches %v survive, want the failed dream's discarded", st.branches)
	}
}

// A deny rule on update_memory stops the write with a span. Scoped, the
// tool stays visible and the write is refused at the chokepoint: the
// span records the deny under the rule, the model is told, and the group
// is untouched. Bare, the tool would be hidden from the model, and a
// dream that cannot write is refused before the model is paid for,
// naming the rule to scope.
func TestRunDreamingIsStoppedByADenyRuleWithASpan(t *testing.T) {
	t.Run("scoped", func(t *testing.T) {
		home, dir := t.TempDir(), t.TempDir()
		ids := seedDream(t, dir, "notes")
		rules := write(t, "rules.yaml", "deny:\n  - update_memory(notes/*)\n")
		model := &scriptedModel{replies: dreamReplies(ids)[1:]}

		var stdout, stderr bytes.Buffer
		code := runDreaming(context.Background(), runOptions{home: home, modelURL: model.start(t), rules: rules, memoryDir: dir, memoryGroup: "notes"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0: the loop carries on past a scoped deny and finishes having written nothing\nstderr:\n%s", code, stderr.String())
		}

		st := readDream(t, dir, "notes", ids)
		if len(st.live) != 3 || len(st.branches) != 0 {
			t.Errorf("the group holds %v with branches %v, want the three originals and no branch", st.live, st.branches)
		}

		spans := dreamSpans(t, home, dreamThread(t, stdout.String()))
		var denied *observability.Span
		for i := range spans {
			if spans[i].Tool == "update_memory" {
				denied = &spans[i]
			}
		}
		if denied == nil {
			t.Fatalf("no update_memory span was recorded: %+v", spans)
		}
		if denied.Verdict != permissions.VerdictDeny || denied.Surface != "notes/record" || denied.Rule == nil || denied.Rule.String() != "update_memory(notes/*)" {
			t.Errorf("update_memory span = %v %q by %v, want deny of notes/record by update_memory(notes/*)", denied.Verdict, denied.Surface, denied.Rule)
		}

		reqs := model.requests()
		if len(reqs) != 3 {
			t.Fatalf("the model was called %d times, want 3", len(reqs))
		}
		msgs, _ := reqs[2]["messages"].([]any)
		last, _ := msgs[len(msgs)-1].(map[string]any)
		if content, _ := last["content"].(string); !strings.Contains(content, "denied") {
			t.Errorf("the model was not told its write was denied: %v", last)
		}
	})

	t.Run("bare", func(t *testing.T) {
		home, dir := t.TempDir(), t.TempDir()
		ids := seedDream(t, dir, "notes")
		rules := write(t, "rules.yaml", "deny:\n  - update_memory\n")
		model := &scriptedModel{replies: dreamReplies(ids)}

		var stdout, stderr bytes.Buffer
		code := runDreaming(context.Background(), runOptions{home: home, modelURL: model.start(t), rules: rules, memoryDir: dir, memoryGroup: "notes"}, &stdout, &stderr)
		if code != 1 {
			t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
		}
		for _, want := range []string{"a bare deny rule hides update_memory", "update_memory(notes/*)"} {
			if !strings.Contains(stderr.String(), want) {
				t.Errorf("stderr does not say %q:\n%s", want, stderr.String())
			}
		}
		if got := len(model.requests()); got != 0 {
			t.Errorf("the model was called %d times, want none: the pass was refused first", got)
		}
		if threads := storeThreads(t, home); len(threads) != 0 {
			t.Errorf("threads %v were started, want none", threads)
		}
		if st := readDream(t, dir, "notes", ids); len(st.live) != 3 {
			t.Errorf("the group holds %v, want the three originals", st.live)
		}
	})
}

// A dream runs under the group it consolidates and no other. The
// bundled rules allow that group's own access, so a write the model
// aims at another group falls to the default ask, and a dream has
// nobody to ask: it runs at three in the morning over a graph that
// exists only in Go, so the "agent resume" line that would answer it
// has no definition to name. Parking it would leave the job reported
// done, the thread waiting for a resume nobody can type, and the run
// branch it forked held until something swept it. So the pass fails,
// says which surface stopped it, and its branch is discarded there and
// then.
func TestRunDreamingFailsRatherThanParkingOnAWriteToAnotherGroup(t *testing.T) {
	home, dir := t.TempDir(), t.TempDir()
	ids := seedDream(t, dir, "notes")
	stray, _ := json.Marshal(map[string]any{"group": "other", "tier": "record", "content": dreamConsolidated})
	model := &scriptedModel{replies: []string{toolCallReply("c1", "update_memory", string(stray), 90, 10)}}
	url := model.start(t)

	var stdout, stderr bytes.Buffer
	err := dreamingRun(home, &stdout, &stderr)(context.Background(), scheduler.RunOptions{ModelURL: url, MemoryDir: dir, MemoryGroup: "notes"})
	if err == nil || !strings.Contains(err.Error(), "dreaming exited 1") {
		t.Fatalf("the job reported an unanswerable dream as %v, want dreaming exited 1\nstdout:\n%s\nstderr:\n%s", err, stdout.String(), stderr.String())
	}
	for _, want := range []string{
		"to ask a person, and nothing started it can answer",
		"surface    other/record",
		"the run's memory branch is discarded",
	} {
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("stderr does not say %q:\n%s", want, stderr.String())
		}
	}
	if strings.Contains(stdout.String(), "agent resume") {
		t.Errorf("stdout offers an agent resume line for a graph no definition names:\n%s", stdout.String())
	}

	// The group is untouched and nothing is left behind. A branch held
	// for a resume that cannot happen is the leak this closes: one per
	// dream, forever, since nothing else deletes a run branch.
	st := readDream(t, dir, "notes", ids)
	if len(st.live) != 3 {
		t.Errorf("the group holds %v, want the three originals", st.live)
	}
	if len(st.branches) != 0 {
		t.Errorf("run branches %v survive an unanswerable dream, want none", st.branches)
	}

	// The same body reports a dream that failed outright as the job
	// failing too, with the exit code, the way a scheduled run's does.
	failing := &scriptedModel{}
	stdout.Reset()
	stderr.Reset()
	err = dreamingRun(home, &stdout, &stderr)(context.Background(), scheduler.RunOptions{ModelURL: failing.start(t), MemoryDir: dir, MemoryGroup: "notes"})
	if err == nil || !strings.Contains(err.Error(), "dreaming exited 1") {
		t.Errorf("the job reported a failed dream as %v, want dreaming exited 1", err)
	}
}

// Everything the rules would stop the pass to ask about is refused
// before the model is paid for, the way a bare deny already was: the
// pass names its own three calls, and an ask on any of them is a dream
// that would park where nothing can answer it. A deny is not refused,
// since a denied call is stopped at the chokepoint and the loop carries
// on, which is a dream configured to read and not write.
func TestRunDreamingIsRefusedWhenTheRulesWouldStopItToAsk(t *testing.T) {
	for _, tt := range []struct {
		name, rules, want string
	}{
		{"ask on the write", "ask:\n  - update_memory(notes/*)\n", "update_memory(notes/record)"},
		{"ask on the bootstrap", "ask:\n  - load_memory\n", "load_memory(notes)"},
		{"ask on the search", "ask:\n  - read_memory\n", "read_memory"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			home, dir := t.TempDir(), t.TempDir()
			ids := seedDream(t, dir, "notes")
			model := &scriptedModel{replies: dreamReplies(ids)}

			var stdout, stderr bytes.Buffer
			code := runDreaming(context.Background(), runOptions{home: home, modelURL: model.start(t), rules: write(t, "rules.yaml", tt.rules), memoryDir: dir, memoryGroup: "notes"}, &stdout, &stderr)
			if code != 1 {
				t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
			}
			for _, want := range []string{"would stop the pass to ask", tt.want} {
				if !strings.Contains(stderr.String(), want) {
					t.Errorf("stderr does not say %q:\n%s", want, stderr.String())
				}
			}
			if got := len(model.requests()); got != 0 {
				t.Errorf("the model was called %d times, want none: the pass was refused first", got)
			}
			if threads := storeThreads(t, home); len(threads) != 0 {
				t.Errorf("threads %v were started, want none", threads)
			}
		})
	}
}

// The scheduler job: a dreaming block is one more job in line, after
// housekeeping and after every schedule due at the same moment, run
// through the same function with the block's five runtime keys carried
// across as a schedule's are, and the invocation is recorded beside the
// thread in the same stored-options shape.
func TestScheduleRunDreamsUnderTheBlocksOptions(t *testing.T) {
	home, dir := t.TempDir(), t.TempDir()
	ids := seedDream(t, dir, "notes")
	model := &scriptedModel{replies: dreamReplies(ids)}
	url := model.start(t)
	rules := write(t, "rules.yaml", "allow: []\n")
	models := write(t, "models.yaml", "aliases: {}\n")
	nightly := write(t, "nightly.yaml", nightlyDef)
	writeSchedule(t, home, `
dreaming:
  every: 1d
  model_url: `+url+`
  memory_dir: `+dir+`
  memory_group: notes
  permissions: `+rules+`
  models: `+models+`
schedules:
  - {name: nightly, every: 1h, definition: `+nightly+`}
`)

	d := serve(t, home)
	d.waitForOutcome("dreaming")
	code, stdout, stderr := d.stop()
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	for _, want := range []string{
		"scheduling 3 jobs from",
		"job dreaming: every 24h0m0s, first due",
		"job housekeeping: running",
		"job dreaming: running",
		`running "dreaming" over memory group "notes" as thread dreaming-`,
		"succeeded at checkpoint",
		"job dreaming: done, next due",
	} {
		if !strings.Contains(stdout, want) {
			t.Errorf("stdout does not say %q:\n%s", want, stdout)
		}
	}
	swept, ran, dreamed := strings.Index(stdout, "job housekeeping: running"), strings.Index(stdout, "job nightly: running"), strings.Index(stdout, "job dreaming: running")
	if swept < 0 || ran < 0 || dreamed < 0 || swept > ran || ran > dreamed {
		t.Errorf("the dream did not run last, after housekeeping and the schedule due with it:\n%s", stdout)
	}

	st := readDream(t, dir, "notes", ids)
	if len(st.live) != 1 || st.live[0] != dreamConsolidated {
		t.Errorf("the group holds %v, want only the consolidated record", st.live)
	}

	thread := dreamThread(t, stdout)
	if !strings.HasPrefix(thread, "dreaming-") {
		t.Fatalf("thread = %q, want a dreaming- thread", thread)
	}
	store, err := openOptions(home)
	if err != nil {
		t.Fatalf("opening the options store: %v", err)
	}
	defer store.Close()
	got, found, err := store.Load(context.Background(), thread)
	if err != nil || !found {
		t.Fatalf("Load(%s) = %+v, %v, %v; want the block's options recorded", thread, got, found, err)
	}
	if want := (threadOptions{ModelURL: url, MemoryDir: dir, MemoryGroup: "notes", Rules: rules, Models: models}); got != want {
		t.Errorf("stored options = %+v, want %+v", got, want)
	}

	data, err := os.ReadFile(filepath.Join(home, scheduleStateName))
	if err != nil {
		t.Fatalf("reading the state file: %v", err)
	}
	var fired map[string]time.Time
	if err := json.Unmarshal(data, &fired); err != nil {
		t.Fatalf("the state file does not parse: %v\n%s", err, data)
	}
	if fired["dreaming"].IsZero() {
		t.Errorf("the state file does not remember the dream firing:\n%s", data)
	}
}

// A dreaming block naming a store that is not there is refused when the
// scheduler starts, as a schedule's is, rather than at three tomorrow.
func TestScheduleRunRefusesADreamingBlockNamingAStoreThatIsNotThere(t *testing.T) {
	home := t.TempDir()
	missing := filepath.Join(t.TempDir(), "missing")
	writeSchedule(t, home, "dreaming: {every: 1d, memory_dir: "+missing+", memory_group: notes}\n")

	// Served in the background with a deadline, since a daemon that
	// starts instead of refusing would tick forever.
	d := serve(t, home)
	var code int
	select {
	case code = <-d.done:
	case <-time.After(5 * time.Second):
		d.stop()
		t.Fatalf("schedule run started and ran for 5s instead of refusing the store\nstdout:\n%s\nstderr:\n%s", d.out.String(), d.errs.String())
	}
	stdout, stderr := d.out.String(), d.errs.String()
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	for _, want := range []string{"dreaming: memory_dir " + missing, "no such file or directory"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr does not say %q:\n%s", want, stderr)
		}
	}
	if stdout != "" {
		t.Errorf("a refused block wrote to stdout:\n%s", stdout)
	}
}

// The block's definition is the pass over the group it names, so a group
// the store would refuse is refused when the scheduler starts, the way a
// schedule naming a definition that does not load is, rather than at
// three tomorrow and every morning after.
func TestScheduleRunRefusesADreamingBlockNamingAGroupTheStoreWouldRefuse(t *testing.T) {
	home, dir := t.TempDir(), t.TempDir()
	writeSchedule(t, home, "dreaming: {every: 1d, memory_dir: "+dir+", memory_group: runs}\n")

	d := serve(t, home)
	var code int
	select {
	case code = <-d.done:
	case <-time.After(5 * time.Second):
		d.stop()
		t.Fatalf("schedule run started and ran for 5s instead of refusing the group\nstdout:\n%s\nstderr:\n%s", d.out.String(), d.errs.String())
	}
	stdout, stderr := d.out.String(), d.errs.String()
	if code != 1 {
		t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if want := `dreaming: group name "runs" is reserved`; !strings.Contains(stderr, want) {
		t.Errorf("stderr does not say %q:\n%s", want, stderr)
	}
	if stdout != "" {
		t.Errorf("a refused block wrote to stdout:\n%s", stdout)
	}
}

// A store and a group are what the pass consolidates, so a call missing
// either is refused before anything is opened, saying which. Without
// this the group alone still fails, at the contract pass over a registry
// built with no memory in it, naming the tools rather than the reason.
func TestRunDreamingWithoutAStoreAndGroupRefusesSayingSo(t *testing.T) {
	for _, tt := range []struct{ name, dir, group string }{
		{"neither", "", ""},
		{"no group", "somewhere", ""},
		{"no store", "", "notes"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			model := &scriptedModel{}
			var stdout, stderr bytes.Buffer
			code := runDreaming(context.Background(), runOptions{home: t.TempDir(), modelURL: model.start(t), memoryDir: tt.dir, memoryGroup: tt.group}, &stdout, &stderr)
			if code != 1 {
				t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
			}
			if want := "dreaming: a memory store and group are what the pass consolidates"; !strings.Contains(stderr.String(), want) {
				t.Errorf("stderr does not say %q:\n%s", want, stderr.String())
			}
			if stdout.String() != "" {
				t.Errorf("a refused pass wrote to stdout:\n%s", stdout.String())
			}
			if got := len(model.requests()); got != 0 {
				t.Errorf("the model was called %d times, want none", got)
			}
		})
	}
}

// The reproduction from agentworker-vlk's review, at the composition
// level. The loop consolidates, searches again, is handed back the
// records it has just superseded because the read tools serve the group
// branch, and tries to supersede one of them a second time. Before, that
// failed the node with no error route and the discard threw away the
// good consolidation the pass had already made. Now the store's refusal
// is that call's result, the model is told which id is already spent,
// and the run finishes and merges the work it did get right.
func TestRunDreamingSurvivesASecondSupersedeOfTheSameRecord(t *testing.T) {
	home, dir := t.TempDir(), t.TempDir()
	ids := seedDream(t, dir, "notes")
	good, _ := json.Marshal(map[string]any{"group": "notes", "tier": "record", "content": dreamConsolidated, "supersedes": ids[:2]})
	again, _ := json.Marshal(map[string]any{"group": "notes", "tier": "record", "content": "another go at the same pair", "supersedes": ids[:1]})
	model := &scriptedModel{replies: []string{
		toolCallReply("c1", "load_memory", `{"group":"notes"}`, 90, 10),
		toolCallReply("c2", "read_memory", `{"group":"notes","query":"vendor"}`, 90, 10),
		toolCallReply("c3", "update_memory", string(good), 90, 10),
		toolCallReply("c4", "read_memory", `{"group":"notes","query":"vendor"}`, 90, 10),
		toolCallReply("c5", "update_memory", string(again), 90, 10),
		textReply("Understood, that one is already spent.", 90, 10),
	}}
	url := model.start(t)

	var stdout, stderr bytes.Buffer
	code := runDreaming(context.Background(), runOptions{home: home, modelURL: url, memoryDir: dir, memoryGroup: "notes"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0: one bad call must not cost the pass its good work\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
	}

	st := readDream(t, dir, "notes", ids)
	if len(st.live) != 2 {
		t.Errorf("the group holds %v, want the consolidated record and the third original", st.live)
	}
	if st.superseded[0] == "" || st.superseded[1] == "" {
		t.Errorf("originals superseded by %v, want the first two replaced by the consolidated record", st.superseded)
	}
	if st.superseded[2] != "" {
		t.Errorf("the third original is superseded by %s, and nothing superseded it", st.superseded[2])
	}
	if len(st.branches) != 0 {
		t.Errorf("run branches %v survive, want the dream's merged and gone", st.branches)
	}

	// The model was told why, in the terms it can act on: the id it
	// named and what already replaced it.
	reqs := model.requests()
	if len(reqs) != 6 {
		t.Fatalf("the model was called %d times, want 6: the refused call must not end the loop", len(reqs))
	}
	msgs, _ := reqs[5]["messages"].([]any)
	last, _ := msgs[len(msgs)-1].(map[string]any)
	told, _ := last["content"].(string)
	if !strings.Contains(told, "already superseded") || !strings.Contains(told, ids[0]) {
		t.Errorf("the model was told %q, want the id it may not name again", told)
	}
}

// seedOrphanBranch leaves a run branch the way a process killed
// mid-write would: forked, written to, never merged and never
// discarded, with no checkpoint anywhere naming its thread. Nothing in
// the store deletes one, so before the sweep this was one leaked branch
// per killed, parked or conflicted run, forever.
func seedOrphanBranch(t *testing.T, dir, group, thread string) string {
	t.Helper()
	ctx := context.Background()
	store, err := memory.Open(ctx, dir, memory.Options{})
	if err != nil {
		t.Fatalf("opening the memory store: %v", err)
	}
	defer store.Close()
	if err := store.CreateGroup(ctx, group); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	run, err := store.Fork(ctx, group, thread)
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if _, _, err := store.PutRecord(ctx, run, memory.Origin{Thread: thread}, "what the dead run believed"); err != nil {
		t.Fatalf("PutRecord: %v", err)
	}
	return run.Branch
}

// Housekeeping sweeps the memory run branches no thread claims, which
// is the only thing in the build that ever retires one: Store.Runs had
// no caller outside its own tests, so a run whose completion never ran
// left its branch in the store for good. The daemon opens the store for
// the sweep and closes it again, the way every job that touches memory
// does, since one process holds the lock and this one deliberately does
// not hold it open.
func TestScheduleRunSweepsOrphanMemoryRunBranches(t *testing.T) {
	home, dir := t.TempDir(), t.TempDir()
	ids := seedDream(t, dir, "notes")
	orphan := seedOrphanBranch(t, dir, "notes", "a thread nothing remembers")
	model := &scriptedModel{replies: dreamReplies(ids)}
	writeSchedule(t, home, `
dreaming:
  every: 1d
  model_url: `+model.start(t)+`
  memory_dir: `+dir+`
  memory_group: notes
`)

	d := serve(t, home)
	d.waitForOutcome("housekeeping")
	d.waitForOutcome("dreaming")
	code, stdout, stderr := d.stop()
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	for _, want := range []string{"memory run branches no thread claims", orphan} {
		if !strings.Contains(stdout, want) {
			t.Errorf("stdout does not say %q:\n%s", want, stdout)
		}
	}

	// The orphan is gone and the dream's own branch went with its
	// merge, so nothing is left behind either way.
	st := readDream(t, dir, "notes", ids)
	if len(st.branches) != 0 {
		t.Errorf("run branches %v survive, want the orphan swept and the dream's merged", st.branches)
	}
	if len(st.live) != 1 {
		t.Errorf("the group holds %v, want only the consolidated record: the sweep must not touch what merged", st.live)
	}
}

// The remedy a bare deny is refused with has to be a rule that would
// actually match, and only the tool knows what its surface is. Composed
// from the group for every tool alike, the advice for read_memory read
// "read_memory(notes/*)", and read_memory matches on the query text:
// memory.DefaultRules says in as many words that a scoped rule there
// cannot name a group, so the suggested rule would match nothing and
// the tool would stay hidden. Each tool is advised against its own
// surface.
func TestRunDreamingAdvisesEachHiddenToolAgainstItsOwnSurface(t *testing.T) {
	for _, tt := range []struct {
		tool, want, unwanted string
	}{
		{"update_memory", "update_memory(notes/*)", ""},
		{"load_memory", "load_memory(notes)", "load_memory(notes/*)"},
		{"read_memory", "read_memory matches on the query text, not the group", "read_memory(notes"},
	} {
		t.Run(tt.tool, func(t *testing.T) {
			home, dir := t.TempDir(), t.TempDir()
			seedDream(t, dir, "notes")
			model := &scriptedModel{}
			rules := write(t, "rules.yaml", "deny:\n  - "+tt.tool+"\n")

			var stdout, stderr bytes.Buffer
			code := runDreaming(context.Background(), runOptions{home: home, modelURL: model.start(t), rules: rules, memoryDir: dir, memoryGroup: "notes"}, &stdout, &stderr)
			if code != 1 {
				t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
			}
			if want := "a bare deny rule hides " + tt.tool; !strings.Contains(stderr.String(), want) {
				t.Errorf("stderr does not say %q:\n%s", want, stderr.String())
			}
			if !strings.Contains(stderr.String(), tt.want) {
				t.Errorf("stderr does not advise %q:\n%s", tt.want, stderr.String())
			}
			if tt.unwanted != "" && strings.Contains(stderr.String(), tt.unwanted) {
				t.Errorf("stderr advises %q, which is not a surface %s builds:\n%s", tt.unwanted, tt.tool, stderr.String())
			}
			if got := len(model.requests()); got != 0 {
				t.Errorf("the model was called %d times, want none", got)
			}
		})
	}
}

// A misspelled memory_group used to be created on the spot, because
// every run's store open ensures its group exists, and then dreamed
// over successfully every night while the group the operator meant was
// never touched. The pass consolidates what a group already knows and
// creates nothing, so a group the store does not hold is refused,
// naming the ones it does. A group that exists and holds nothing is a
// legitimate dream that does nothing, and the report says how much
// there was so that it does not read as work done.
func TestRunDreamingRefusesAGroupTheStoreDoesNotHold(t *testing.T) {
	t.Run("a group nothing created", func(t *testing.T) {
		home, dir := t.TempDir(), t.TempDir()
		seedDream(t, dir, "notes")
		model := &scriptedModel{}

		var stdout, stderr bytes.Buffer
		code := runDreaming(context.Background(), runOptions{home: home, modelURL: model.start(t), memoryDir: dir, memoryGroup: "notez"}, &stdout, &stderr)
		if code != 1 {
			t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
		}
		for _, want := range []string{`memory group "notez" does not exist`, "this store holds notes"} {
			if !strings.Contains(stderr.String(), want) {
				t.Errorf("stderr does not say %q:\n%s", want, stderr.String())
			}
		}
		if got := len(model.requests()); got != 0 {
			t.Errorf("the model was called %d times, want none", got)
		}

		// And the refusal created nothing, so the next night refuses
		// again rather than consolidating an empty group forever.
		store, err := memory.Open(context.Background(), dir, memory.Options{})
		if err != nil {
			t.Fatalf("reopening the memory store: %v", err)
		}
		defer store.Close()
		groups, err := store.Groups(context.Background())
		if err != nil {
			t.Fatalf("Groups: %v", err)
		}
		if len(groups) != 1 || groups[0] != "notes" {
			t.Errorf("the store holds %v, want only the group that was there", groups)
		}
	})

	t.Run("a group that exists and is empty", func(t *testing.T) {
		home, dir := t.TempDir(), t.TempDir()
		ctx := context.Background()
		store, err := memory.Open(ctx, dir, memory.Options{})
		if err != nil {
			t.Fatalf("opening the memory store: %v", err)
		}
		if err := store.CreateGroup(ctx, "notes"); err != nil {
			t.Fatalf("CreateGroup: %v", err)
		}
		store.Close()
		model := &scriptedModel{replies: []string{textReply("Nothing to consolidate.", 90, 10)}}

		var stdout, stderr bytes.Buffer
		code := runDreaming(ctx, runOptions{home: home, modelURL: model.start(t), memoryDir: dir, memoryGroup: "notes"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
		}
		if want := "the group holds 0 records to consolidate"; !strings.Contains(stdout.String(), want) {
			t.Errorf("stdout does not say %q:\n%s", want, stdout.String())
		}
	})

	t.Run("a group with records says how many", func(t *testing.T) {
		home, dir := t.TempDir(), t.TempDir()
		ids := seedDream(t, dir, "notes")
		model := &scriptedModel{replies: dreamReplies(ids)}

		var stdout, stderr bytes.Buffer
		code := runDreaming(context.Background(), runOptions{home: home, modelURL: model.start(t), memoryDir: dir, memoryGroup: "notes"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0\nstderr:\n%s", code, stderr.String())
		}
		if want := "the group holds 3 records to consolidate"; !strings.Contains(stdout.String(), want) {
			t.Errorf("stdout does not say %q:\n%s", want, stdout.String())
		}
	})
}

// parkDream writes the checkpoint a dream that stopped to ask would
// have left behind: a thread of the pass's own graph, waiting, stamped
// at parkedAt. The fingerprint is the pass's, so what abandons it has to
// be a sweep run under the pass's graph and not under any other.
func parkDream(t *testing.T, home, thread string, parkedAt time.Time) {
	t.Helper()
	g, err := memory.Dreaming("notes")
	if err != nil {
		t.Fatalf("Dreaming: %v", err)
	}
	cp, err := engine.OpenSQLite(filepath.Join(home, checkpointsName))
	if err != nil {
		t.Fatalf("opening the checkpoint store: %v", err)
	}
	defer cp.Close()
	if _, err := cp.Save(context.Background(), &engine.Checkpoint{
		ThreadID:    thread,
		Status:      engine.StatusAwaitingApproval,
		Node:        "dream",
		GraphName:   g.Name,
		Fingerprint: g.Fingerprint(),
		CreatedAt:   parkedAt,
	}); err != nil {
		t.Fatalf("parking %s: %v", thread, err)
	}
}

// Nothing else in the build sweeps a dreaming thread. Housekeeping's
// approval sweep is graph-aware by fingerprint and holds only the
// definitions the schedule names, and the pass is a graph no file
// holds, so a dream that stopped where nothing could answer it is
// retired by the sweep at the head of the next dream and by nothing
// else. Dropping that one line left every other test passing.
func TestRunDreamingSweepsItsOwnExpiredApprovals(t *testing.T) {
	home, dir := t.TempDir(), t.TempDir()
	ids := seedDream(t, dir, "notes")
	parkDream(t, home, "dreaming-longgone", time.Now().Add(-engine.DefaultApprovalExpiry-time.Hour))
	parkDream(t, home, "dreaming-recent", time.Now().Add(-time.Minute))
	model := &scriptedModel{replies: dreamReplies(ids)}

	var stdout, stderr bytes.Buffer
	code := runDreaming(context.Background(), runOptions{home: home, modelURL: model.start(t), memoryDir: dir, memoryGroup: "notes"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
	}
	if want := "abandoned parked threads past their approval expiry: dreaming-longgone"; !strings.Contains(stderr.String(), want) {
		t.Errorf("stderr does not say %q:\n%s", want, stderr.String())
	}
	if got := threadStatus(t, home, "dreaming-longgone"); got != engine.StatusApprovalAbandoned {
		t.Errorf("the expired thread is %v, want it abandoned: nothing else would ever retire it", got)
	}
	// And only the expired one. A dream parked a minute ago is one this
	// run has no business judging.
	if got := threadStatus(t, home, "dreaming-recent"); got != engine.StatusAwaitingApproval {
		t.Errorf("the freshly parked thread is %v, want it left waiting", got)
	}
}

// The pass declares engine.DefaultRetention, whose failure half keeps
// everything, because a failure is when someone wants to rewind and
// look, and a dream fails unwatched at three in the morning with
// nobody there to read the terminal. Declaring the zero Retention
// instead prunes a failed dream to its last checkpoint and takes the
// whole of what passed through its channels with it.
func TestRunDreamingKeepsEveryCheckpointOfAFailedPass(t *testing.T) {
	home, dir := t.TempDir(), t.TempDir()
	ids := seedDream(t, dir, "notes")
	model := &scriptedModel{replies: dreamReplies(ids)[2:3]}

	var stdout, stderr bytes.Buffer
	if code := runDreaming(context.Background(), runOptions{home: home, modelURL: model.start(t), memoryDir: dir, memoryGroup: "notes"}, &stdout, &stderr); code != 1 {
		t.Fatalf("exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
	}
	failed := dreamThread(t, stdout.String())
	if got := threadCheckpoints(t, home, failed); got < 2 {
		t.Errorf("the failed dream holds %d checkpoints, want every step it wrote kept for a rewind", got)
	}

	// A success is retained the other way, so the assertion above is
	// about the failure policy and not about retention being off.
	model2 := &scriptedModel{replies: dreamReplies(ids)}
	stdout.Reset()
	stderr.Reset()
	if code := runDreaming(context.Background(), runOptions{home: home, modelURL: model2.start(t), memoryDir: dir, memoryGroup: "notes"}, &stdout, &stderr); code != 0 {
		t.Fatalf("exit code = %d, want 0\nstderr:\n%s", code, stderr.String())
	}
	if got := threadCheckpoints(t, home, dreamThread(t, stdout.String())); got != 1 {
		t.Errorf("the successful dream holds %d checkpoints, want only its last", got)
	}
}
