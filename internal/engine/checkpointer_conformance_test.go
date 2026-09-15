package engine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

// Both stores have to behave identically, since the executor is tested
// against the in-memory one and runs in production against SQLite. Any
// difference between them is a bug that only shows up in production, so
// every case here runs against both.
func eachCheckpointer(t *testing.T, run func(t *testing.T, cp Checkpointer)) {
	t.Helper()

	t.Run("memory", func(t *testing.T) {
		run(t, NewMemoryCheckpointer())
	})

	t.Run("sqlite", func(t *testing.T) {
		cp, err := OpenSQLite(filepath.Join(t.TempDir(), "checkpoints.db"))
		if err != nil {
			t.Fatalf("OpenSQLite: %v", err)
		}
		t.Cleanup(func() { cp.Close() })
		run(t, cp)
	})
}

func TestCheckpointerSaveAndLoad(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		ctx := context.Background()
		state := NewState([]Channel{
			{Name: "query", Type: TypeString},
			{Name: "count", Type: TypeInteger},
			{Name: "log", Type: TypeArray, Reducer: ReducerAppend},
		})
		if err := state.Merge([]Channel{
			{Name: "query", Type: TypeString},
			{Name: "count", Type: TypeInteger},
			{Name: "log", Type: TypeArray, Reducer: ReducerAppend},
		}, map[string]Writes{"n": {"query": "hello", "count": 3, "log": "first"}}); err != nil {
			t.Fatalf("seeding state: %v", err)
		}

		saved, err := cp.Save(ctx, &Checkpoint{
			ThreadID: "t1",
			Node:     "work",
			Depth:    1,
			Status:   StatusRunning,
			State:    state,
			Next:     []string{"a", "b"},
			Attempts: map[string]int{"work": 2},
		})
		if err != nil {
			t.Fatalf("Save: %v", err)
		}
		if saved.Seq != 0 {
			t.Errorf("first seq = %d, want 0", saved.Seq)
		}

		got, err := cp.Latest(ctx, "t1")
		if err != nil {
			t.Fatalf("Latest: %v", err)
		}
		if got.Node != "work" || got.Depth != 1 || got.Status != StatusRunning {
			t.Errorf("metadata lost: %+v", got)
		}
		if len(got.Next) != 2 || got.Next[0] != "a" {
			t.Errorf("Next = %v, want [a b]", got.Next)
		}
		if got.Attempts["work"] != 2 {
			t.Errorf("Attempts = %v, want work:2", got.Attempts)
		}

		if v, _ := got.State.Get("query"); v != "hello" {
			t.Errorf("query = %v, want hello", v)
		}
		// JSON has one number type, so a round-trip through SQLite widens
		// an int. Both stores must agree on what comes back.
		if v, _ := got.State.Get("count"); !numericallyEqual(v, 3) {
			t.Errorf("count = %v (%T), want 3", v, v)
		}
		if v, _ := got.State.Get("log"); len(v.([]any)) != 1 {
			t.Errorf("log = %v, want one entry", v)
		}
	})
}

func numericallyEqual(v any, want float64) bool {
	f, ok := toFloat(v)
	return ok && f == want
}

func TestCheckpointerAssignsSequenceNumbers(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		ctx := context.Background()
		for i := 0; i < 5; i++ {
			saved, err := cp.Save(ctx, &Checkpoint{ThreadID: "t1", Status: StatusRunning})
			if err != nil {
				t.Fatalf("Save: %v", err)
			}
			if saved.Seq != i {
				t.Fatalf("seq = %d, want %d: the store assigns these, not the caller", saved.Seq, i)
			}
		}

		all, err := cp.List(ctx, "t1")
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if len(all) != 5 {
			t.Fatalf("listed %d, want 5", len(all))
		}
		for i, c := range all {
			if c.Seq != i {
				t.Errorf("List is not in order: position %d holds seq %d", i, c.Seq)
			}
		}
	})
}

// Sequence numbers must keep climbing after a prune, or the next save
// collides with a step that still exists and Latest starts lying.
func TestCheckpointerSequenceSurvivesPruning(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		ctx := context.Background()
		for i := 0; i < 5; i++ {
			if _, err := cp.Save(ctx, &Checkpoint{ThreadID: "t1", Status: StatusRunning}); err != nil {
				t.Fatalf("Save: %v", err)
			}
		}
		if _, err := cp.Prune(ctx, "t1", []int{4}); err != nil {
			t.Fatalf("Prune: %v", err)
		}

		next, err := cp.Save(ctx, &Checkpoint{ThreadID: "t1", Status: StatusRunning})
		if err != nil {
			t.Fatalf("Save after prune: %v", err)
		}
		if next.Seq <= 4 {
			t.Fatalf("seq = %d after pruning to seq 4, want something higher", next.Seq)
		}

		latest, err := cp.Latest(ctx, "t1")
		if err != nil {
			t.Fatalf("Latest: %v", err)
		}
		if latest.Seq != next.Seq {
			t.Errorf("Latest = seq %d, want the newest %d", latest.Seq, next.Seq)
		}
	})
}

func TestCheckpointerGetBySequence(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		ctx := context.Background()
		for _, node := range []string{"a", "b", "c"} {
			if _, err := cp.Save(ctx, &Checkpoint{ThreadID: "t1", Node: node, Status: StatusRunning}); err != nil {
				t.Fatalf("Save: %v", err)
			}
		}

		got, err := cp.Get(ctx, "t1", 1)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.Node != "b" {
			t.Errorf("Get(1).Node = %q, want b", got.Node)
		}

		if _, err := cp.Get(ctx, "t1", 99); !errors.Is(err, ErrNoCheckpoint) {
			t.Errorf("Get on a missing step should be ErrNoCheckpoint, got %v", err)
		}
	})
}

func TestCheckpointerUnknownThread(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		ctx := context.Background()
		if _, err := cp.Latest(ctx, "ghost"); !errors.Is(err, ErrNoCheckpoint) {
			t.Errorf("Latest on an unknown thread = %v, want ErrNoCheckpoint", err)
		}
		all, err := cp.List(ctx, "ghost")
		if err != nil {
			t.Errorf("List on an unknown thread should be empty, not an error: %v", err)
		}
		if len(all) != 0 {
			t.Errorf("listed %d for an unknown thread", len(all))
		}
	})
}

// A cancelled context has to surface as cancellation from every method. The
// executor reads ErrNoCheckpoint as "this thread is new", so a store that
// reports cancellation as an unknown thread makes a cancelled resume start
// the run over and write a fresh checkpoint on top of the real history.
func TestCheckpointerHonoursContextCancellation(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		if _, err := cp.Save(context.Background(), newCheckpoint("t1", "a", 0)); err != nil {
			t.Fatalf("Save: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		if _, err := cp.Save(ctx, newCheckpoint("t1", "b", 0)); !errors.Is(err, context.Canceled) {
			t.Errorf("Save err = %v, want context.Canceled", err)
		}
		if _, err := cp.Latest(ctx, "t1"); !errors.Is(err, context.Canceled) {
			t.Errorf("Latest err = %v, want context.Canceled", err)
		}
		if _, err := cp.List(ctx, "t1"); !errors.Is(err, context.Canceled) {
			t.Errorf("List err = %v, want context.Canceled", err)
		}
		if _, err := cp.Get(ctx, "t1", 0); !errors.Is(err, context.Canceled) {
			t.Errorf("Get err = %v, want context.Canceled", err)
		}
		if _, err := cp.Prune(ctx, "t1", nil); !errors.Is(err, context.Canceled) {
			t.Errorf("Prune err = %v, want context.Canceled", err)
		}
		if _, err := cp.Threads(ctx); !errors.Is(err, context.Canceled) {
			t.Errorf("Threads err = %v, want context.Canceled", err)
		}
	})
}

// The store must not report a cancelled read as an unknown thread, because
// the executor takes that as licence to start over. This is the run-level
// consequence, checked end to end.
func TestCancelledResumeKeepsTheTerminalCheckpoint(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		r := newRunner().
			on("a", scripted{res: Result{Route: "next"}}).
			on("b", scripted{res: Result{Route: "next"}}).
			on("c", scripted{res: Result{}})

		e := &Executor{Graph: mustGraph(t, linearGraph), Runner: r, Checkpointer: cp}
		done, err := e.Run(context.Background(), "t1")
		if err != nil {
			t.Fatalf("Run: %v", err)
		}

		dead, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := e.Run(dead, "t1"); !errors.Is(err, context.Canceled) {
			t.Errorf("resuming on a dead context = %v, want context.Canceled", err)
		}

		latest, err := cp.Latest(context.Background(), "t1")
		if err != nil {
			t.Fatalf("Latest: %v", err)
		}
		if latest.Seq != done.Seq || latest.Status != done.Status {
			t.Errorf("latest is seq %d %v, want the finished run at seq %d %v",
				latest.Seq, latest.Status, done.Seq, done.Status)
		}
	})
}

// A graph need not declare any channels, and such a run checkpoints an
// empty state. The executor dereferences State on every step, so a store
// that hands back nothing takes the run down on resume.
func TestCheckpointerRoundTripsAnEmptyState(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		ctx := context.Background()
		if _, err := cp.Save(ctx, &Checkpoint{
			ThreadID: "t1", Status: StatusRunning, State: NewState(nil), Next: []string{"a"},
		}); err != nil {
			t.Fatalf("Save: %v", err)
		}

		got, err := cp.Latest(ctx, "t1")
		if err != nil {
			t.Fatalf("Latest: %v", err)
		}
		if got.State == nil {
			t.Fatal("a checkpoint came back with no state, which the executor will dereference")
		}
		if _, ok := got.State.Get("anything"); ok {
			t.Error("the state should be empty, not populated")
		}
		// Clone is what the executor calls first on a resumed checkpoint.
		if got.State.Clone() == nil {
			t.Error("cloning the reloaded state produced nothing")
		}
	})
}

// The run-level consequence: a graph with no state block has to survive
// being picked up by a second process.
func TestStatelessGraphResumes(t *testing.T) {
	const def = `
version: v1
name: stateless
entry: a
nodes:
  a: { kind: function, fn: f, routes: [next] }
  b: { kind: function, fn: g }
edges:
  a:
    next: b
`
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		g := mustGraph(t, def)
		ctx := context.Background()

		// One step, then stop as if the process died.
		first := &Executor{Graph: g, Checkpointer: cp, MaxSteps: 1,
			Runner: newRunner().on("a", scripted{res: Result{Route: "next"}})}
		if _, err := first.Run(ctx, "t1"); err == nil {
			t.Fatal("want the step ceiling to stop the run partway")
		}

		latest, err := cp.Latest(ctx, "t1")
		if err != nil {
			t.Fatalf("Latest: %v", err)
		}
		if latest.State == nil {
			t.Fatal("the interrupted checkpoint came back with no state")
		}
	})
}

func TestCheckpointerPruneKeepsWhatItIsTold(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		ctx := context.Background()
		for i := 0; i < 6; i++ {
			if _, err := cp.Save(ctx, &Checkpoint{ThreadID: "t1", Status: StatusRunning}); err != nil {
				t.Fatalf("Save: %v", err)
			}
		}

		deleted, err := cp.Prune(ctx, "t1", []int{0, 5})
		if err != nil {
			t.Fatalf("Prune: %v", err)
		}
		if deleted != 4 {
			t.Errorf("deleted %d, want 4", deleted)
		}

		all, _ := cp.List(ctx, "t1")
		if len(all) != 2 {
			t.Fatalf("kept %d, want 2", len(all))
		}
		// Sequence numbers are preserved rather than renumbered, so a
		// reference held elsewhere still points at the same step.
		if all[0].Seq != 0 || all[1].Seq != 5 {
			t.Errorf("kept seqs %d and %d, want 0 and 5", all[0].Seq, all[1].Seq)
		}
	})
}

func TestCheckpointerThreads(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		ctx := context.Background()
		for _, id := range []string{"beta", "alpha", "gamma"} {
			if _, err := cp.Save(ctx, &Checkpoint{ThreadID: id, Status: StatusRunning}); err != nil {
				t.Fatalf("Save: %v", err)
			}
		}
		ids, err := cp.Threads(ctx)
		if err != nil {
			t.Fatalf("Threads: %v", err)
		}
		if len(ids) != 3 {
			t.Fatalf("got %v, want 3 threads", ids)
		}
		if ids[0] != "alpha" || ids[2] != "gamma" {
			t.Errorf("threads = %v, want them sorted", ids)
		}
	})
}

func TestCheckpointerRejectsAnEmptyThreadID(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		if _, err := cp.Save(context.Background(), &Checkpoint{Status: StatusRunning}); err == nil {
			t.Error("a checkpoint with no thread id should be refused")
		}
	})
}

// A stored checkpoint must not alias the caller's, or a live run mutating
// its state would corrupt what a resume reads back.
func TestCheckpointerStoresACopy(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		ctx := context.Background()
		channels := []Channel{{Name: "draft", Type: TypeString}}
		state := NewState(channels)
		if err := state.Merge(channels, map[string]Writes{"n": {"draft": "original"}}); err != nil {
			t.Fatalf("seeding: %v", err)
		}

		if _, err := cp.Save(ctx, &Checkpoint{ThreadID: "t1", Status: StatusRunning, State: state}); err != nil {
			t.Fatalf("Save: %v", err)
		}

		// The run carries on and overwrites the channel.
		if err := state.Merge(channels, map[string]Writes{"n": {"draft": "changed"}}); err != nil {
			t.Fatalf("mutating: %v", err)
		}

		got, err := cp.Latest(ctx, "t1")
		if err != nil {
			t.Fatalf("Latest: %v", err)
		}
		if v, _ := got.State.Get("draft"); v != "original" {
			t.Errorf("stored state = %v, want the value as it stood when saved", v)
		}
	})
}

// The executor is written against the interface, so it must produce the
// same run whichever store is behind it.
func TestExecutorAgainstEitherCheckpointer(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		r := newRunner().
			on("a", scripted{res: Result{Route: "next", Writes: Writes{"log": "a"}}}).
			on("b", scripted{res: Result{Route: "next", Writes: Writes{"log": "b"}}}).
			on("c", scripted{res: Result{Writes: Writes{"log": "c"}}})

		e := &Executor{Graph: mustGraph(t, linearGraph), Runner: r, Checkpointer: cp}
		final, err := e.Run(context.Background(), "t1")
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if final.Status != StatusSucceeded {
			t.Errorf("status = %v, want succeeded", final.Status)
		}
		log, _ := final.State.Get("log")
		if items, _ := log.([]any); len(items) != 3 {
			t.Errorf("log = %v, want three entries", items)
		}
	})
}

// Retention is written against the interface too.
func TestRetentionAgainstEitherCheckpointer(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		ctx := context.Background()
		base := time.Now()
		for i := 0; i < 4; i++ {
			save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusRunning}, base.Add(time.Duration(i)*time.Second))
		}
		save(t, cp, &Checkpoint{ThreadID: "t1", Status: StatusSucceeded}, base.Add(4*time.Second))

		deleted, err := Retain(ctx, cp, &Graph{Retention: DefaultRetention()}, "t1", StatusSucceeded)
		if err != nil {
			t.Fatalf("Retain: %v", err)
		}
		if deleted != 4 {
			t.Errorf("deleted %d, want the 4 intermediate steps", deleted)
		}

		r, err := BuildReport(ctx, cp, "t1", "x")
		if err != nil {
			t.Fatalf("BuildReport: %v", err)
		}
		if r.Status != StatusSucceeded {
			t.Errorf("report status = %v", r.Status)
		}
	})
}

// Content addressing means a channel nobody touched is stored once and
// referenced by every checkpoint that kept it, rather than copied into
// each. This is what makes checkpointing every agent step affordable.
func TestSQLiteStoresUnchangedChannelsOnce(t *testing.T) {
	ctx := context.Background()
	cp, err := OpenSQLite(filepath.Join(t.TempDir(), "checkpoints.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer cp.Close()

	channels := []Channel{
		{Name: "big", Type: TypeString},
		{Name: "counter", Type: TypeInteger, Reducer: ReducerAdd},
	}
	state := NewState(channels)
	if err := state.Merge(channels, map[string]Writes{"n": {"big": "a value that never changes"}}); err != nil {
		t.Fatalf("seeding: %v", err)
	}

	// Twenty steps, each touching only the counter.
	for i := 0; i < 20; i++ {
		if err := state.Merge(channels, map[string]Writes{"n": {"counter": 1}}); err != nil {
			t.Fatalf("merge: %v", err)
		}
		if _, err := cp.Save(ctx, &Checkpoint{ThreadID: "t1", Status: StatusRunning, State: state}); err != nil {
			t.Fatalf("Save: %v", err)
		}
	}

	// Every checkpoint references the channel, and they all point at one
	// stored value.
	var bigRefs, bigStored int
	if err := cp.db.QueryRowContext(ctx,
		`SELECT COUNT(*), COUNT(DISTINCT hash) FROM checkpoint_channels WHERE channel = 'big'`).
		Scan(&bigRefs, &bigStored); err != nil {
		t.Fatalf("counting: %v", err)
	}
	if bigRefs != 20 {
		t.Errorf("the channel is referenced %d times, want once per checkpoint", bigRefs)
	}
	if bigStored != 1 {
		t.Errorf("the unchanged channel is stored %d times, want 1", bigStored)
	}

	// The counter genuinely changes every step, so it is stored every
	// time. Content addressing does not and cannot help there.
	var counterCopies int
	if err := cp.db.QueryRowContext(ctx,
		`SELECT COUNT(DISTINCT hash) FROM checkpoint_channels WHERE channel = 'counter'`).Scan(&counterCopies); err != nil {
		t.Fatalf("counting: %v", err)
	}
	if counterCopies != 20 {
		t.Errorf("the changing channel has %d distinct values, want 20", counterCopies)
	}
}

// Pruning has to release the values nothing points at any more, or the
// file keeps growing after retention has run.
func TestSQLitePruneReleasesOrphanedValues(t *testing.T) {
	ctx := context.Background()
	cp, err := OpenSQLite(filepath.Join(t.TempDir(), "checkpoints.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer cp.Close()

	channels := []Channel{{Name: "draft", Type: TypeString}}
	state := NewState(channels)
	for i := range 5 {
		if err := state.Merge(channels, map[string]Writes{"n": {"draft": string(rune('a' + i))}}); err != nil {
			t.Fatalf("merge: %v", err)
		}
		if _, err := cp.Save(ctx, &Checkpoint{ThreadID: "t1", Status: StatusRunning, State: state}); err != nil {
			t.Fatalf("Save: %v", err)
		}
	}

	var before int
	if err := cp.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM channel_values`).Scan(&before); err != nil {
		t.Fatalf("counting: %v", err)
	}
	if before != 5 {
		t.Fatalf("stored %d values, want 5 distinct ones", before)
	}

	if _, err := cp.Prune(ctx, "t1", []int{4}); err != nil {
		t.Fatalf("Prune: %v", err)
	}

	var after int
	if err := cp.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM channel_values`).Scan(&after); err != nil {
		t.Fatalf("counting: %v", err)
	}
	if after != 1 {
		t.Errorf("%d values survived pruning, want 1", after)
	}
}

// The point of SQLite over the in-memory store is that a checkpoint
// outlives the process.
func TestSQLiteSurvivesReopening(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "checkpoints.db")

	channels := []Channel{{Name: "draft", Type: TypeString}}
	state := NewState(channels)
	if err := state.Merge(channels, map[string]Writes{"n": {"draft": "persisted"}}); err != nil {
		t.Fatalf("seeding: %v", err)
	}

	first, err := OpenSQLite(path)
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	if _, err := first.Save(ctx, &Checkpoint{
		ThreadID: "t1", Status: StatusRunning, Node: "work", State: state, Next: []string{"b"},
	}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	first.Close()

	second, err := OpenSQLite(path)
	if err != nil {
		t.Fatalf("reopening: %v", err)
	}
	defer second.Close()

	got, err := second.Latest(ctx, "t1")
	if err != nil {
		t.Fatalf("Latest after reopening: %v", err)
	}
	if v, _ := got.State.Get("draft"); v != "persisted" {
		t.Errorf("draft = %v, want the value written before the process ended", v)
	}
	if got.Node != "work" || len(got.Next) != 1 {
		t.Errorf("metadata lost across reopen: %+v", got)
	}
}

// Answer has to survive a checkpoint round trip the same way Settled,
// Fired, and Abandoned do: Approve sets it for a non-human park, and the
// step that resumes the node depends on reading back exactly what was
// stored, including after a crash between the two calls.
func TestCheckpointerRoundTripsAnswer(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		ctx := context.Background()
		if _, err := cp.Save(ctx, &Checkpoint{
			ThreadID: "t1",
			Status:   StatusRunning,
			State:    NewState(nil),
			Next:     []string{"guarded"},
			Answer:   &Answer{Node: "guarded", Route: "approve", Writes: Writes{"note": "ok"}},
		}); err != nil {
			t.Fatalf("Save: %v", err)
		}

		got, err := cp.Latest(ctx, "t1")
		if err != nil {
			t.Fatalf("Latest: %v", err)
		}
		if got.Answer == nil {
			t.Fatal("Answer was not stored")
		}
		if got.Answer.Node != "guarded" || got.Answer.Route != "approve" {
			t.Errorf("Answer = %+v, want node guarded route approve", got.Answer)
		}
		if got.Answer.Writes["note"] != "ok" {
			t.Errorf("Answer.Writes = %v, want note: ok", got.Answer.Writes)
		}
	})
}

// A checkpoint saved with no Answer must come back with none, not an
// empty-but-non-nil struct: step's cur.Answer != nil check is what tells it
// whether a resume is in progress at all.
func TestCheckpointerAnswerDefaultsToNil(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		ctx := context.Background()
		if _, err := cp.Save(ctx, &Checkpoint{ThreadID: "t1", Status: StatusRunning, State: NewState(nil)}); err != nil {
			t.Fatalf("Save: %v", err)
		}
		got, err := cp.Latest(ctx, "t1")
		if err != nil {
			t.Fatalf("Latest: %v", err)
		}
		if got.Answer != nil {
			t.Errorf("Answer = %+v, want nil", got.Answer)
		}
	})
}

// ParkPayload has to survive the round trip for a sharper reason than
// Answer does. It is the Runner's only record of a call a person may not
// answer until a later process, so a store that loses it does not degrade
// the resumed call, it fails it outright.
func TestCheckpointerRoundTripsParkPayload(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		ctx := context.Background()
		payload := json.RawMessage(`{"rule":"shell(rm *)"}`)
		if _, err := cp.Save(ctx, &Checkpoint{
			ThreadID:    "t1",
			Status:      StatusAwaitingApproval,
			Node:        "guarded",
			State:       NewState(nil),
			Next:        []string{"guarded"},
			ParkPayload: payload,
		}); err != nil {
			t.Fatalf("Save: %v", err)
		}

		got, err := cp.Latest(ctx, "t1")
		if err != nil {
			t.Fatalf("Latest: %v", err)
		}
		if string(got.ParkPayload) != string(payload) {
			t.Errorf("ParkPayload = %s, want %s", got.ParkPayload, payload)
		}
	})
}

// ParkSurface has to survive the round trip beside ParkPayload. It is what
// a person is shown about a parked call, and the process showing it is
// usually not the one that parked, so a store that lost it would hand an
// inbox a park with nothing to say about what it is asking. Both Latest
// and List carry it, since an inbox reads the one and a rewind the other.
func TestCheckpointerRoundTripsParkSurface(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		ctx := context.Background()
		if _, err := cp.Save(ctx, &Checkpoint{
			ThreadID:    "t1",
			Status:      StatusAwaitingApproval,
			Node:        "guarded",
			State:       NewState(nil),
			Next:        []string{"guarded"},
			ParkPayload: json.RawMessage(`{"rule":"shell(rm *)"}`),
			ParkSurface: "rm -rf build/",
		}); err != nil {
			t.Fatalf("Save: %v", err)
		}

		got, err := cp.Latest(ctx, "t1")
		if err != nil {
			t.Fatalf("Latest: %v", err)
		}
		if got.ParkSurface != "rm -rf build/" {
			t.Errorf("Latest ParkSurface = %q, want rm -rf build/", got.ParkSurface)
		}
		listed, err := cp.List(ctx, "t1")
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if len(listed) != 1 || listed[0].ParkSurface != "rm -rf build/" {
			t.Errorf("List ParkSurface = %+v, want one checkpoint carrying rm -rf build/", listed)
		}
	})
}

// The graph's name and fingerprint have to survive the round trip as well.
// The process that answers a park is usually not the one that wrote it,
// and a store that lost the fingerprint would leave Approve unable to tell
// a definition that changed from one that was never recorded.
func TestCheckpointerRoundTripsGraphIdentity(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		ctx := context.Background()
		if _, err := cp.Save(ctx, &Checkpoint{
			ThreadID:    "t1",
			Status:      StatusAwaitingApproval,
			Node:        "guarded",
			State:       NewState(nil),
			Next:        []string{"guarded"},
			GraphName:   "review",
			Fingerprint: "abc123",
		}); err != nil {
			t.Fatalf("Save: %v", err)
		}

		got, err := cp.Latest(ctx, "t1")
		if err != nil {
			t.Fatalf("Latest: %v", err)
		}
		if got.GraphName != "review" || got.Fingerprint != "abc123" {
			t.Errorf("Latest carries graph %q fingerprint %q, want review and abc123", got.GraphName, got.Fingerprint)
		}
		listed, err := cp.List(ctx, "t1")
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if len(listed) != 1 || listed[0].GraphName != "review" || listed[0].Fingerprint != "abc123" {
			t.Errorf("List = %+v, want one checkpoint carrying graph review and fingerprint abc123", listed)
		}
	})
}

// A checkpoint that never parked has to come back with no payload at all,
// not with the four bytes "null". A Runner reads a missing payload as a
// bug in the engine and fails loudly, so a store that invents one turns
// that into a silent wrong answer instead.
func TestCheckpointerParkPayloadDefaultsToNil(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		ctx := context.Background()
		if _, err := cp.Save(ctx, &Checkpoint{ThreadID: "t1", Status: StatusRunning, State: NewState(nil)}); err != nil {
			t.Fatalf("Save: %v", err)
		}
		got, err := cp.Latest(ctx, "t1")
		if err != nil {
			t.Fatalf("Latest: %v", err)
		}
		if got.ParkPayload != nil {
			t.Errorf("ParkPayload = %s, want nil", got.ParkPayload)
		}
	})
}

// The payload and the wait travel back to the Runner inside the Answer,
// not beside it, so they need their own round trip. Waited especially:
// pricing an ask from durable timestamps is the whole reason a restart
// during the wait still reports a real latency.
func TestCheckpointerRoundTripsAnswerPayloadAndWait(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		ctx := context.Background()
		if _, err := cp.Save(ctx, &Checkpoint{
			ThreadID: "t1",
			Status:   StatusRunning,
			State:    NewState(nil),
			Next:     []string{"guarded"},
			Answer: &Answer{
				Node:    "guarded",
				Route:   "approve",
				Payload: json.RawMessage(`{"rule":"shell(rm *)"}`),
				Waited:  90 * time.Minute,
			},
		}); err != nil {
			t.Fatalf("Save: %v", err)
		}

		got, err := cp.Latest(ctx, "t1")
		if err != nil {
			t.Fatalf("Latest: %v", err)
		}
		if got.Answer == nil {
			t.Fatal("Answer was not stored")
		}
		if string(got.Answer.Payload) != `{"rule":"shell(rm *)"}` {
			t.Errorf("Answer.Payload = %s, want the rule the ask parked with", got.Answer.Payload)
		}
		if got.Answer.Waited != 90*time.Minute {
			t.Errorf("Answer.Waited = %v, want 90m", got.Answer.Waited)
		}
	})
}

// An Answer for a park whose Runner kept nothing has to come back with a
// nil Payload, the same way a checkpoint's own ParkPayload does. The two
// stores encode it differently, so this is exactly the sort of divergence
// the shared suite exists to catch.
func TestCheckpointerAnswerPayloadDefaultsToNil(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		ctx := context.Background()
		if _, err := cp.Save(ctx, &Checkpoint{
			ThreadID: "t1",
			Status:   StatusRunning,
			State:    NewState(nil),
			Answer:   &Answer{Node: "guarded", Route: "approve"},
		}); err != nil {
			t.Fatalf("Save: %v", err)
		}
		got, err := cp.Latest(ctx, "t1")
		if err != nil {
			t.Fatalf("Latest: %v", err)
		}
		if got.Answer == nil {
			t.Fatal("Answer was not stored")
		}
		if got.Answer.Payload != nil {
			t.Errorf("Answer.Payload = %s, want nil", got.Answer.Payload)
		}
	})
}

// A join partway through an unbalanced fork has to survive a checkpoint
// round trip the same way any other field does, since the whole point of
// tracking it on the checkpoint is that a crash between two branches
// arriving does not lose which of them already had.
func TestCheckpointerRoundTripsJoinState(t *testing.T) {
	eachCheckpointer(t, func(t *testing.T, cp Checkpointer) {
		ctx := context.Background()
		saved, err := cp.Save(ctx, &Checkpoint{
			ThreadID:  "t1",
			Status:    StatusRunning,
			State:     NewState(nil),
			Next:      []string{"slow"},
			Settled:   map[string][]string{"gate": {"fast"}},
			Fired:     map[string]bool{"block": true},
			Abandoned: map[string]bool{"other_gate": true},
		})
		if err != nil {
			t.Fatalf("Save: %v", err)
		}
		_ = saved

		got, err := cp.Latest(ctx, "t1")
		if err != nil {
			t.Fatalf("Latest: %v", err)
		}
		if len(got.Settled["gate"]) != 1 || got.Settled["gate"][0] != "fast" {
			t.Errorf("Settled = %v, want gate: [fast]", got.Settled)
		}
		if !got.Fired["block"] {
			t.Errorf("Fired = %v, want block: true", got.Fired)
		}
		if !got.Abandoned["other_gate"] {
			t.Errorf("Abandoned = %v, want other_gate: true", got.Abandoned)
		}
	})
}

// A store written before join support has none of these columns. Opening
// it has to add them rather than fail, or every existing checkpoint file
// stops working the moment a graph author writes a join.
func TestSQLiteMigratesAPreJoinDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.db")

	// The schema as it stood before settled, fired, and abandoned existed.
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("opening raw db: %v", err)
	}
	if _, err := raw.Exec(`
		CREATE TABLE checkpoints (
			thread_id  TEXT    NOT NULL,
			seq        INTEGER NOT NULL,
			node       TEXT    NOT NULL DEFAULT '',
			depth      INTEGER NOT NULL DEFAULT 0,
			status     INTEGER NOT NULL,
			next       TEXT    NOT NULL DEFAULT '[]',
			attempts   TEXT    NOT NULL DEFAULT '{}',
			created_at INTEGER NOT NULL,
			PRIMARY KEY (thread_id, seq)
		);
		CREATE TABLE channel_values (hash TEXT PRIMARY KEY, value BLOB NOT NULL);
		CREATE TABLE checkpoint_channels (
			thread_id TEXT NOT NULL, seq INTEGER NOT NULL, channel TEXT NOT NULL,
			hash TEXT NOT NULL REFERENCES channel_values(hash),
			PRIMARY KEY (thread_id, seq, channel)
		);
	`); err != nil {
		t.Fatalf("creating the old schema: %v", err)
	}
	if _, err := raw.Exec(
		`INSERT INTO checkpoints (thread_id, seq, status, created_at) VALUES ('t1', 0, ?, 1)`,
		int(StatusSucceeded)); err != nil {
		t.Fatalf("seeding a pre-migration row: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("closing raw db: %v", err)
	}

	cp, err := OpenSQLite(path)
	if err != nil {
		t.Fatalf("OpenSQLite on a pre-join database: %v", err)
	}
	defer cp.Close()

	// The row written before the migration reads back with the new
	// columns at their default, not an error.
	old, err := cp.Get(context.Background(), "t1", 0)
	if err != nil {
		t.Fatalf("reading a pre-migration checkpoint: %v", err)
	}
	if old.Status != StatusSucceeded {
		t.Errorf("status = %v, want the value written before migration", old.Status)
	}

	// The store is usable for join data going forward.
	if _, err := cp.Save(context.Background(), &Checkpoint{
		ThreadID: "t2", Status: StatusRunning, State: NewState(nil),
		Settled: map[string][]string{"gate": {"a"}},
	}); err != nil {
		t.Fatalf("Save after migration: %v", err)
	}
	got, err := cp.Latest(context.Background(), "t2")
	if err != nil {
		t.Fatalf("Latest after migration: %v", err)
	}
	if len(got.Settled["gate"]) != 1 {
		t.Errorf("Settled = %v, want gate: [a]", got.Settled)
	}
}
