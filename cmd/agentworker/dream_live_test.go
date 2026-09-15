package main

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"
)

// The live acceptance for the dreaming pass: the same fixture the
// scripted tests use, consolidated by a real model instead of a script.
//
// It is skipped unless AGENTWORKER_LIVE_MODEL_URL and
// AGENTWORKER_LIVE_MODEL name a reachable OpenAI-compatible server and
// the model to draft with, so the committed suite passes with no model
// anywhere. A scripted test proves the wiring; only this proves the
// prompt, since what a pass asks a model to do is not something a
// scripted reply can be wrong about.
func TestRunDreamingAgainstALiveModel(t *testing.T) {
	url, model := os.Getenv("AGENTWORKER_LIVE_MODEL_URL"), os.Getenv("AGENTWORKER_LIVE_MODEL")
	if url == "" || model == "" {
		t.Skip("set AGENTWORKER_LIVE_MODEL_URL and AGENTWORKER_LIVE_MODEL to run the dreaming pass against a real model")
	}
	home, dir := t.TempDir(), t.TempDir()
	ids := seedDream(t, dir, "notes")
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
}
