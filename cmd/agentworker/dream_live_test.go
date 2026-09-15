package main

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/memory"
)

// The live acceptance for the dreaming pass: the same fixture the
// scripted tests use, consolidated by a real model rather than by a
// script that already knows the answer.
//
// It is skipped unless AGENTWORKER_LIVE_MODEL_URL and
// AGENTWORKER_LIVE_MODEL name a reachable OpenAI-compatible server and
// the model to draft with, so the committed suite passes with no model
// anywhere. A scripted test proves the wiring. Only this proves the
// prompt, since what a pass asks a model to do is not something a
// scripted reply can be wrong about.
//
// Two fixtures, because the difference between them is a property of
// the pass worth seeing. Archival records enter the context window only
// by search (internal/memory/README.md), so the loop reaches a group's
// records through read_memory and nothing else, and read_memory matches
// words inside the records. A group whose intro tier names its subject
// gives the loop somewhere to start. A group with no blocks at all does
// not, and the loop is left guessing words it has never seen.
func TestRunDreamingAgainstALiveModel(t *testing.T) {
	url, model := os.Getenv("AGENTWORKER_LIVE_MODEL_URL"), os.Getenv("AGENTWORKER_LIVE_MODEL")
	if url == "" || model == "" {
		t.Skip("set AGENTWORKER_LIVE_MODEL_URL and AGENTWORKER_LIVE_MODEL to run the dreaming pass against a real model")
	}
	for _, tt := range []struct {
		name  string
		index string
	}{
		{name: "an index block names the subject", index: "This group holds notes on the vendor contract and its terms."},
		{name: "no blocks at all"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			home, dir := t.TempDir(), t.TempDir()
			ids := seedDream(t, dir, "notes")
			if tt.index != "" {
				seedDreamIndex(t, dir, "notes", tt.index)
			}
			aliases := write(t, "models.yaml", "aliases:\n  smart: "+model+"\n")

			var stdout, stderr bytes.Buffer
			code := runDreaming(context.Background(), runOptions{home: home, modelURL: url, models: aliases, memoryDir: dir, memoryGroup: "notes"}, &stdout, &stderr)

			st := readDream(t, dir, "notes", ids)
			superseded := 0
			for _, by := range st.superseded {
				if by != "" {
					superseded++
				}
			}
			t.Logf("model %s: exit %d, %d live records, %d of 3 originals superseded, %d branches left",
				model, code, len(st.live), superseded, len(st.branches))
			for i, c := range st.live {
				t.Logf("  live %d: %s", i, c)
			}
			if s := strings.TrimSpace(stderr.String()); s != "" {
				t.Logf("stderr:\n%s", s)
			}

			if code != 0 {
				t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
			}
			if len(st.live) != 1 {
				t.Errorf("the group holds %d live records, want the three consolidated into one: %v", len(st.live), st.live)
			}
			if superseded != 3 {
				t.Errorf("%d of the 3 originals are superseded, want all of them", superseded)
			}
			if len(st.branches) != 0 {
				t.Errorf("run branches %v survive, want the dream's merged and gone", st.branches)
			}
		})
	}
}

// seedDreamIndex leaves an intro block on group the way an agent that
// maintains its own index would have, so the pass has the starting point
// the tier split gives it. The store is closed again for the reason
// seedDream closes its own.
func seedDreamIndex(t *testing.T, dir, group, content string) {
	t.Helper()
	ctx := context.Background()
	store, err := memory.Open(ctx, dir, memory.Options{})
	if err != nil {
		t.Fatalf("opening the memory store: %v", err)
	}
	defer store.Close()
	run, err := store.Fork(ctx, group, "index-run")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if _, err := store.PutBlock(ctx, run, memory.Origin{Thread: "index-run"}, "index", content); err != nil {
		t.Fatalf("seeding the index block: %v", err)
	}
	if err := store.Merge(ctx, run); err != nil {
		t.Fatalf("merging the index run: %v", err)
	}
}
