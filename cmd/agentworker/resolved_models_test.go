package main

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/memory"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/sqlitestore"
)

// writeSmartAlias writes a models file mapping smart to model, at path.
func writeSmartAlias(t *testing.T, path, model string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("aliases:\n  smart: "+model+"\n"), 0o600); err != nil {
		t.Fatalf("writing the models file: %v", err)
	}
}

// parkingAgent is a scripted server whose first reply is a tool call the
// empty rule set turns into an ask, and whose second finishes the loop, so
// a run parks after one model request and a resume makes the second.
func parkingAgent(t *testing.T) (*scriptedModel, string) {
	t.Helper()
	model := &scriptedModel{replies: []string{
		toolCallReply("call_1", "uppercase", `{"text":"hello"}`, 40, 10),
		textReply("Done: HELLO.", 60, 8),
	}}
	return model, model.start(t)
}

func resolutionsOf(t *testing.T, home, thread string) []modelResolution {
	t.Helper()
	store, err := openOptions(home)
	if err != nil {
		t.Fatalf("openOptions: %v", err)
	}
	defer store.Close()
	history, err := store.Resolutions(context.Background(), thread)
	if err != nil {
		t.Fatalf("Resolutions: %v", err)
	}
	return history
}

func rawResolutions(t *testing.T, home, thread string) string {
	t.Helper()
	db, err := sqlitestore.Open(filepath.Join(home, checkpointsName))
	if err != nil {
		t.Fatalf("opening the checkpoint store: %v", err)
	}
	defer db.Close()
	var raw string
	if err := db.QueryRow(`SELECT resolved_models FROM thread_options WHERE thread_id = ?`, thread).Scan(&raw); err != nil {
		t.Fatalf("reading the resolved_models column: %v", err)
	}
	return raw
}

func latestFingerprint(t *testing.T, home, thread string) string {
	t.Helper()
	cp, err := engine.OpenSQLite(filepath.Join(home, checkpointsName))
	if err != nil {
		t.Fatalf("opening the checkpoint store: %v", err)
	}
	defer cp.Close()
	latest, err := cp.Latest(context.Background(), thread)
	if err != nil {
		t.Fatalf("reading thread %s: %v", thread, err)
	}
	return latest.Fingerprint
}

// A run records every name it sends with the model it resolved to and the
// endpoint it went to, and nothing that authenticates: neither a password
// in the URL nor the API key in the environment reaches the record.
func TestAgentRunRecordsItsResolvedModels(t *testing.T) {
	home := t.TempDir()
	path := write(t, "agent.yaml", agentWiringGraph)
	_, url := parkingAgent(t)
	modelsPath := filepath.Join(t.TempDir(), "models.yaml")
	writeSmartAlias(t, modelsPath, "scripted-model")
	t.Setenv(models.APIKeyEnv, "sk-env-secret")

	withPassword := strings.Replace(url, "http://", "http://operator:url-secret@", 1)
	code, stdout, stderr := runCLI(t, home,
		"--model-url", withPassword+"/v1", "--models", modelsPath, "--thread", "res-1", path)
	if code != exitParked {
		t.Fatalf("exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}

	got := resolutionsOf(t, home, "res-1")
	if len(got) != 1 {
		t.Fatalf("recorded %d resolutions, want 1: %+v", len(got), got)
	}
	if got[0].By != resolvedByRun {
		t.Errorf("resolution recorded by %q, want %q", got[0].By, resolvedByRun)
	}
	if got[0].At.IsZero() {
		t.Error("resolution carries no time")
	}
	want := []resolvedModel{{Name: "smart", Model: "scripted-model", Endpoint: url + "/v1", Aliased: true}}
	if !reflect.DeepEqual(got[0].Models, want) {
		t.Errorf("resolved models = %+v, want %+v", got[0].Models, want)
	}

	raw := rawResolutions(t, home, "res-1")
	for _, secret := range []string{"url-secret", "operator", "sk-env-secret"} {
		if strings.Contains(raw, secret) {
			t.Errorf("the stored resolution carries %q: %s", secret, raw)
		}
	}
}

// A name no alias maps is recorded as what it is, sent as written, and the
// endpoint of a run that named none is the default the runner used.
func TestResolveModelsRecordsUnaliasedNamesAndTheDefaultEndpoint(t *testing.T) {
	g, err := engine.Load([]byte(agentWiringGraph), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	got := resolveModels(g, nil, "", nil)
	want := []resolvedModel{{Name: "smart", Model: "smart", Endpoint: models.DefaultBaseURL, Aliased: false}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("resolveModels = %+v, want %+v", got, want)
	}
}

// The embedding index's model is sent too, so it is recorded with the rest,
// resolved through the same table.
func TestResolveModelsRecordsTheEmbeddingModel(t *testing.T) {
	g, err := engine.Load([]byte(agentWiringGraph), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	aliases := models.Aliases{"smart": "big", "embed": "nomic"}
	embed := modelEmbedder{index: memory.EmbeddingIndex{Model: "embed", Dimension: 768}, model: "nomic"}
	got := resolveModels(g, aliases, "http://studio:11434/v1", embed)
	want := []resolvedModel{
		{Name: "embed", Model: "nomic", Endpoint: "http://studio:11434/v1", Aliased: true},
		{Name: "smart", Model: "big", Endpoint: "http://studio:11434/v1", Aliased: true},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("resolveModels = %+v, want %+v", got, want)
	}
}

func TestEndpointOfDropsEverythingButWhereTheRequestWent(t *testing.T) {
	for in, want := range map[string]string{
		"":                                 models.DefaultBaseURL,
		"http://studio:11434/v1":           "http://studio:11434/v1",
		"http://user:pass@studio:11434/v1": "http://studio:11434/v1",
		"https://api.example/v1?api_key=k&x=1#top": "https://api.example/v1",
	} {
		if got := endpointOf(in); got != want {
			t.Errorf("endpointOf(%q) = %q, want %q", in, got, want)
		}
	}
}

// A resume resolves for itself. models.yaml edited while the thread waited
// sends the rest of the run to the new model, the history records both
// halves truthfully, the switch is said on stderr, and the fingerprint the
// thread is guarded by does not move.
func TestAgentResumeRecordsWhatItResolvedAndSaysWhatChanged(t *testing.T) {
	home := t.TempDir()
	path := write(t, "agent.yaml", agentWiringGraph)
	model, url := parkingAgent(t)
	modelsPath := filepath.Join(t.TempDir(), "models.yaml")
	writeSmartAlias(t, modelsPath, "model-a")

	code, stdout, stderr := runCLI(t, home, "--model-url", url, "--models", modelsPath, "--thread", "res-2", path)
	if code != exitParked {
		t.Fatalf("setup run exit code = %d, want %d (parked)\nstdout:\n%s\nstderr:\n%s", code, exitParked, stdout, stderr)
	}
	parkedPrint := latestFingerprint(t, home, "res-2")

	writeSmartAlias(t, modelsPath, "model-b")

	code, stdout, stderr = resumeCLI(t, home, path, "res-2", "approve")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	reqs := model.requests()
	if len(reqs) != 2 || reqs[0]["model"] != "model-a" || reqs[1]["model"] != "model-b" {
		t.Fatalf("requests asked for %v, want model-a then model-b", reqs)
	}

	wantLine := `thread res-2: model "smart" now resolves to "model-b" at ` + url + `, where the run resolved it to "model-a" at ` + url
	if !strings.Contains(stderr, wantLine+"\n") {
		t.Errorf("stderr does not say the resolution changed\nwant line: %s\nstderr:\n%s", wantLine, stderr)
	}
	if !strings.Contains(stdout, "models resolved for this resume\n  smart  model-b at "+url+"\n") {
		t.Errorf("stdout does not show what the resume resolved:\n%s", stdout)
	}

	got := resolutionsOf(t, home, "res-2")
	if len(got) != 2 {
		t.Fatalf("recorded %d resolutions, want 2: %+v", len(got), got)
	}
	if got[0].By != resolvedByRun || got[0].Models[0].Model != "model-a" {
		t.Errorf("first resolution = %+v, want the run's, resolving to model-a", got[0])
	}
	if got[1].By != resolvedByResume || got[1].Models[0].Model != "model-b" {
		t.Errorf("second resolution = %+v, want the resume's, resolving to model-b", got[1])
	}

	if after := latestFingerprint(t, home, "res-2"); after != parkedPrint {
		t.Errorf("the resume changed the thread's fingerprint from %s to %s", parkedPrint, after)
	}
}

// A resume that resolves exactly as the run did says nothing on stderr
// about it, so the line is a signal rather than noise.
func TestAgentResumeResolvingAsTheRunDidSaysNoChange(t *testing.T) {
	home := t.TempDir()
	path := write(t, "agent.yaml", agentWiringGraph)
	_, url := parkingAgent(t)
	modelsPath := filepath.Join(t.TempDir(), "models.yaml")
	writeSmartAlias(t, modelsPath, "model-a")

	if code, stdout, stderr := runCLI(t, home, "--model-url", url, "--models", modelsPath, "--thread", "res-3", path); code != exitParked {
		t.Fatalf("setup run exit code = %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	code, stdout, stderr := resumeCLI(t, home, path, "res-3", "approve")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if strings.Contains(stderr, "now resolves") {
		t.Errorf("stderr reports a change where there was none:\n%s", stderr)
	}
	if got := resolutionsOf(t, home, "res-3"); len(got) != 2 {
		t.Errorf("recorded %d resolutions, want 2: an unchanged resume is still a resume that ran", len(got))
	}
}

// Finding 9 is two runs on different models sharing one fingerprint. The
// decision keeps it that way: the models are recorded beside the thread,
// and the hash is left alone.
func TestResolvedModelsLeaveTheFingerprintAlone(t *testing.T) {
	home := t.TempDir()
	path := write(t, "agent.yaml", agentWiringGraph)
	g, err := engine.Load([]byte(agentWiringGraph), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	for thread, target := range map[string]string{"fp-a": "model-a", "fp-b": "model-b"} {
		_, url := parkingAgent(t)
		modelsPath := filepath.Join(t.TempDir(), "models.yaml")
		writeSmartAlias(t, modelsPath, target)
		if code, stdout, stderr := runCLI(t, home, "--model-url", url, "--models", modelsPath, "--thread", thread, path); code != exitParked {
			t.Fatalf("%s: exit code = %d\nstdout:\n%s\nstderr:\n%s", thread, code, stdout, stderr)
		}
		if got := resolutionsOf(t, home, thread)[0].Models[0].Model; got != target {
			t.Errorf("%s recorded model %q, want %q", thread, got, target)
		}
		if got := latestFingerprint(t, home, thread); got != g.Fingerprint() {
			t.Errorf("%s fingerprint = %s, want the definition's own %s", thread, got, g.Fingerprint())
		}
	}
}

// A thread_options table an older build wrote, with no resolved_models
// column, opens, reads its options, has no resolutions, and takes one from
// then on.
func TestAnOldThreadOptionsRowStillReads(t *testing.T) {
	home := t.TempDir()
	db, err := sqlitestore.Open(filepath.Join(home, checkpointsName))
	if err != nil {
		t.Fatalf("opening the checkpoint store: %v", err)
	}
	if _, err := db.Exec(`
CREATE TABLE thread_options (
	thread_id    TEXT PRIMARY KEY,
	model_url    TEXT NOT NULL DEFAULT '',
	memory_dir   TEXT NOT NULL DEFAULT '',
	memory_group TEXT NOT NULL DEFAULT '',
	rules        TEXT NOT NULL DEFAULT '',
	models       TEXT NOT NULL DEFAULT ''
);
INSERT INTO thread_options (thread_id, model_url, models) VALUES ('old', 'http://studio:11434/v1', '/etc/models.yaml');
`); err != nil {
		t.Fatalf("writing the old schema: %v", err)
	}
	db.Close()

	store, err := openOptions(home)
	if err != nil {
		t.Fatalf("openOptions over the old table: %v", err)
	}
	defer store.Close()
	ctx := context.Background()

	got, recorded, err := store.Load(ctx, "old")
	if err != nil || !recorded {
		t.Fatalf("Load = %+v, %v, %v, want the old row", got, recorded, err)
	}
	if want := (threadOptions{ModelURL: "http://studio:11434/v1", Models: "/etc/models.yaml"}); got != want {
		t.Errorf("Load = %+v, want %+v", got, want)
	}
	history, err := store.Resolutions(ctx, "old")
	if err != nil || history != nil {
		t.Errorf("Resolutions = %+v, %v, want none", history, err)
	}

	ok, err := store.RecordResolution(ctx, "old", modelResolution{By: resolvedByResume, Models: []resolvedModel{{Name: "smart", Model: "m"}}})
	if err != nil || !ok {
		t.Fatalf("RecordResolution = %v, %v, want recorded", ok, err)
	}
	if history, _ := store.Resolutions(ctx, "old"); len(history) != 1 {
		t.Errorf("after recording, %d resolutions, want 1", len(history))
	}
}

// A thread with no options row at all gets no invented one: recording a
// resolution there reports that nothing was recorded, and Load still says
// the thread recorded nothing.
func TestRecordResolutionInventsNoRow(t *testing.T) {
	store, err := openOptions(t.TempDir())
	if err != nil {
		t.Fatalf("openOptions: %v", err)
	}
	defer store.Close()
	ctx := context.Background()

	ok, err := store.RecordResolution(ctx, "never", modelResolution{By: resolvedByResume})
	if err != nil || ok {
		t.Fatalf("RecordResolution = %v, %v, want not recorded", ok, err)
	}
	if _, recorded, _ := store.Load(ctx, "never"); recorded {
		t.Error("recording a resolution created an options row for a thread that had none")
	}
}

// The same model at another endpoint is a different server answering, so
// it is reported, and a change against an earlier resume names that resume
// rather than the run. A name only one side sends is not reported.
func TestReportResolutionChangesComparesWithTheLastInvocation(t *testing.T) {
	prev := []modelResolution{
		{By: resolvedByRun, Models: []resolvedModel{{Name: "smart", Model: "old", Endpoint: "http://a/v1"}}},
		{By: resolvedByResume, Models: []resolvedModel{
			{Name: "smart", Model: "m", Endpoint: "http://a/v1"},
			{Name: "gone", Model: "g", Endpoint: "http://a/v1"},
		}},
	}
	now := []resolvedModel{
		{Name: "new", Model: "n", Endpoint: "http://b/v1"},
		{Name: "smart", Model: "m", Endpoint: "http://b/v1"},
	}
	var out strings.Builder
	reportResolutionChanges(&out, "t1", prev, now)
	want := `thread t1: model "smart" now resolves to "m" at http://b/v1, where the last resume resolved it to "m" at http://a/v1` + "\n"
	if out.String() != want {
		t.Errorf("reported:\n%s\nwant:\n%s", out.String(), want)
	}
}
