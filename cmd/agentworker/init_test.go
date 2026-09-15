package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/ishanphadke/agentworker/internal/permissions"
)

// initCLI drives "agentworker init" against a home directory of its own,
// so no test touches the user's real one, and against a model server that
// is not there unless the test names one, so no test reaches whatever is
// listening on this machine's localhost:11434.
func initCLI(t *testing.T, home string, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	full := []string{"init", "--home", home}
	named := false
	for _, a := range args {
		if strings.HasPrefix(a, "--model-url") {
			named = true
		}
	}
	if !named {
		full = append(full, "--model-url", deadServerURL(t))
	}
	full = append(full, args...)
	var out, errs bytes.Buffer
	code = run(full, &out, &errs)
	return code, out.String(), errs.String()
}

// deadServerURL is a URL nothing listens on: a server that was started so
// the port is one this process owned, then closed.
func deadServerURL(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	return srv.URL + "/v1"
}

// A fresh home gets the three starters, and each one is usable by the
// command that reads it: the rules file parses through the same path
// "agent run" takes, the model file through readModels, and the starter
// agent loads as a definition.
func TestInitCreatesTheHomeDirectoryAndStarters(t *testing.T) {
	home := filepath.Join(t.TempDir(), "home")

	code, stdout, stderr := initCLI(t, home)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	rulesPath := filepath.Join(home, rulesName)
	modelsPath := filepath.Join(home, modelsName)
	mcpPath := filepath.Join(home, mcpName)
	agentPath := filepath.Join(home, agentsDirName, starterAgentName)
	for _, p := range []string{rulesPath, modelsPath, mcpPath, agentPath} {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("init did not create %s: %v", p, err)
		}
		if !strings.Contains(stdout, "wrote "+p) {
			t.Errorf("stdout does not say it wrote %s:\n%s", p, stdout)
		}
	}

	// The starter mcp.yaml is a valid, empty configuration: a wholly
	// commented file reads back through the same path a run takes as no
	// servers, so a machine that mounts nothing needs no edit.
	cfg, err := readMCP(home)
	if err != nil {
		t.Errorf("the starter mcp.yaml does not read back: %v", err)
	}
	if len(cfg.Servers) != 0 {
		t.Errorf("the starter mcp.yaml names servers %v, want none", cfg.Servers)
	}

	f, err := readRules(home, "")
	if err != nil {
		t.Fatalf("the starter rules file does not read back: %v", err)
	}
	if _, err := permissions.ParseRuleSet(f.Deny, f.Ask, f.Allow); err != nil {
		t.Errorf("the starter rules file does not parse: %v", err)
	}

	if _, _, err := readModels(home, ""); err != nil {
		t.Errorf("the starter model configuration does not read back: %v", err)
	}

	var vout, verr bytes.Buffer
	if code := validateFile(agentPath, &vout, &verr); code != 0 {
		t.Errorf("the starter agent does not validate (exit %d):\n%s", code, verr.String())
	}
}

// The copy init writes is the shipped sample, byte for byte. Two files
// that can drift would mean the starter a user gets is not the one the
// repository documents and tests.
func TestStarterAgentIsTheShippedSample(t *testing.T) {
	shipped, err := os.ReadFile(filepath.Join("..", "..", "agents", starterAgentName))
	if err != nil {
		t.Fatalf("reading the shipped sample: %v", err)
	}
	if !bytes.Equal(shipped, starterAgent) {
		t.Errorf("cmd/agentworker/%s has drifted from agents/%s: copy the shipped sample over it", starterAgentName, starterAgentName)
	}
}

// A second init is a no-op that says so. The rules file a user has edited
// is the one that matters most: clobbering it would silently widen or
// narrow what every run on the machine may do.
func TestInitLeavesExistingFilesAlone(t *testing.T) {
	home := t.TempDir()
	rulesPath := filepath.Join(home, rulesName)
	edited := "deny:\n  - shell\nask:\nallow:\n  - uppercase(hello*)\n"
	if err := os.WriteFile(rulesPath, []byte(edited), 0o600); err != nil {
		t.Fatalf("writing the edited rules: %v", err)
	}

	code, stdout, stderr := initCLI(t, home)
	if code != 0 {
		t.Fatalf("first init: exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if !strings.Contains(stdout, "kept "+rulesPath) {
		t.Errorf("first init does not say it kept %s:\n%s", rulesPath, stdout)
	}

	modelsPath := filepath.Join(home, modelsName)
	before, err := os.ReadFile(modelsPath)
	if err != nil {
		t.Fatalf("the first init did not write %s: %v", modelsPath, err)
	}

	code, stdout, stderr = initCLI(t, home)
	if code != 0 {
		t.Fatalf("second init: exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	for _, p := range []string{rulesPath, modelsPath, filepath.Join(home, mcpName), filepath.Join(home, agentsDirName, starterAgentName)} {
		if !strings.Contains(stdout, "kept "+p) {
			t.Errorf("second init does not say it kept %s:\n%s", p, stdout)
		}
		if strings.Contains(stdout, "wrote "+p) {
			t.Errorf("second init claims to have written %s:\n%s", p, stdout)
		}
	}

	got, err := os.ReadFile(rulesPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != edited {
		t.Errorf("init overwrote the edited rules file:\n%s", got)
	}
	after, err := os.ReadFile(modelsPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Errorf("the second init rewrote %s", modelsPath)
	}
}

// No model server is the ordinary state of a machine nobody has set up,
// and init still has a directory to make: it says plainly that nothing
// was probed, leaves models.yaml as a template, and exits 0.
func TestInitSaysSoWhenThereIsNoOllama(t *testing.T) {
	home := t.TempDir()
	code, stdout, stderr := initCLI(t, home)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if !strings.Contains(stdout, "no Ollama at") {
		t.Errorf("stdout does not say there is no Ollama:\n%s", stdout)
	}
	body, err := os.ReadFile(filepath.Join(home, modelsName))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), "Nothing was probed") {
		t.Errorf("models.yaml does not say nothing was probed:\n%s", body)
	}
	if _, err := os.Stat(filepath.Join(home, capabilitiesName)); !os.IsNotExist(err) {
		t.Errorf("a capability cache was written with nothing to put in it (stat err = %v)", err)
	}
}

// fakeModel scripts one model behind fakeOllama. behaviour is one of:
// good (valid enum, the right tool, prose when none fits), trigger-happy
// (the right tool when one fits and get_weather when none does, which is
// what the spike measured on llama3.2:3b), tool-shy (valid enum, and
// prose to everything, so it never calls the tool a question needs),
// no-tools (valid enum, and the server refuses any request that offers
// tools, which is how Ollama answers for a model built without tool
// support), bad-structured (the right tool, prose when none fits, and a
// route outside the enum, so it fails only the structured-output probe),
// or embedding (refuses chat, answers embeddings).
type fakeModel struct {
	name, digest, behaviour string
	size                    int64
}

// fakeOllama stands in for a local Ollama: /api/tags lists the models it
// was given, and the OpenAI-compatible endpoints answer per each model's
// script. It counts chat requests per model, which is how a test tells a
// probe from a cache hit.
type fakeOllama struct {
	mu     sync.Mutex
	models []fakeModel
	chats  map[string]int
	srv    *httptest.Server
}

func newFakeOllama(t *testing.T, models ...fakeModel) *fakeOllama {
	t.Helper()
	f := &fakeOllama{models: models, chats: map[string]int{}}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

// url is the OpenAI-compatible base, the thing --model-url takes.
func (f *fakeOllama) url() string { return f.srv.URL + "/v1" }

func (f *fakeOllama) chatCalls(model string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.chats[model]
}

// repull changes a model's digest, which is what pulling a new build of
// the same name does.
func (f *fakeOllama) repull(name, digest string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.models {
		if f.models[i].name == name {
			f.models[i].digest = digest
		}
	}
}

func (f *fakeOllama) find(name string) (fakeModel, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, m := range f.models {
		if m.name == name {
			return m, true
		}
	}
	return fakeModel{}, false
}

func (f *fakeOllama) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch r.URL.Path {
	case "/api/tags":
		f.mu.Lock()
		type entry struct {
			Name   string `json:"name"`
			Digest string `json:"digest"`
			Size   int64  `json:"size"`
		}
		var list struct {
			Models []entry `json:"models"`
		}
		for _, m := range f.models {
			list.Models = append(list.Models, entry{m.name, m.digest, m.size})
		}
		f.mu.Unlock()
		json.NewEncoder(w).Encode(list)

	case "/v1/chat/completions":
		var req struct {
			Model    string `json:"model"`
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
			Tools          []json.RawMessage `json:"tools"`
			ResponseFormat json.RawMessage   `json:"response_format"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		f.chats[req.Model]++
		f.mu.Unlock()
		m, ok := f.find(req.Model)
		if !ok || m.behaviour == "embedding" {
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte(`{"error":{"message":"\"` + req.Model + `\" does not support chat","type":"api_error"}}`))
			return
		}
		if m.behaviour == "no-tools" && len(req.Tools) > 0 {
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte(`{"error":{"message":"\"` + req.Model + `\" does not support tools","type":"api_error"}}`))
			return
		}
		if req.ResponseFormat != nil {
			if m.behaviour == "bad-structured" {
				w.Write([]byte(`{"choices":[{"message":{"content":"{\"route\":\"nonsense\"}"}}]}`))
				return
			}
			w.Write([]byte(`{"choices":[{"message":{"content":"{\"route\":\"billing\"}"}}]}`))
			return
		}
		user := req.Messages[len(req.Messages)-1].Content
		call := func(name, args string) {
			enc, _ := json.Marshal(args)
			w.Write([]byte(`{"choices":[{"message":{"content":"","tool_calls":[{"id":"call_1","type":"function","function":{"name":"` + name + `","arguments":` + string(enc) + `}}]}}]}`))
		}
		switch {
		case m.behaviour == "tool-shy":
			w.Write([]byte(`{"choices":[{"message":{"content":"An answer in prose."}}]}`))
		case strings.Contains(user, "Paris"):
			call("get_weather", `{"city":"Paris"}`)
		case strings.Contains(user, "17 plus 25"):
			call("add", `{"a":17,"b":25}`)
		case m.behaviour == "trigger-happy":
			call("get_weather", `{"city":"London"}`)
		default:
			w.Write([]byte(`{"choices":[{"message":{"content":"An answer in prose."}}]}`))
		}

	case "/v1/embeddings":
		var req struct {
			Model string `json:"model"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		if m, ok := f.find(req.Model); !ok || m.behaviour != "embedding" {
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte(`{"error":{"message":"\"` + req.Model + `\" does not support embeddings","type":"api_error"}}`))
			return
		}
		w.Write([]byte(`{"data":[{"index":0,"embedding":[0.1,0.2,0.3]}],"model":"` + req.Model + `"}`))

	default:
		http.NotFound(w, r)
	}
}

// The spike's finding, as init reports it: a model that calls get_weather
// on a trivia question cannot hold back, and the report says so and warns
// that agent nodes are unsafe on it, in words rather than a score.
func TestInitWarnsWhenAModelCannotHoldBack(t *testing.T) {
	fake := newFakeOllama(t, fakeModel{name: "llama3.2:3b", digest: "sha256:aaa", behaviour: "trigger-happy", size: 2e9})
	home := t.TempDir()

	code, stdout, stderr := initCLI(t, home, "--model-url", fake.url())
	if code != 0 {
		t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	for _, want := range []string{
		"llama3.2:3b",
		`called get_weather on "Who wrote Pride and Prejudice?"`,
		"agent nodes are unsafe on it",
	} {
		if !strings.Contains(stdout, want) {
			t.Errorf("stdout does not contain %q:\n%s", want, stdout)
		}
	}
}

// The verdict is cached by name and digest, so a second init does not
// pay for the probe again, and a re-pulled model, which is a different
// model under the same name, is probed again rather than reported from
// a stale verdict.
func TestInitCachesProbeResultsByDigest(t *testing.T) {
	fake := newFakeOllama(t, fakeModel{name: "gemma3:27b", digest: "sha256:aaa", behaviour: "good", size: 17e9})
	home := t.TempDir()

	code, stdout, stderr := initCLI(t, home, "--model-url", fake.url())
	if code != 0 {
		t.Fatalf("first init: exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	probed := fake.chatCalls("gemma3:27b")
	if probed == 0 {
		t.Fatalf("first init made no chat request, so nothing was probed\nstdout:\n%s", stdout)
	}
	if strings.Contains(stdout, "cached from") {
		t.Errorf("first init claims a cached result:\n%s", stdout)
	}
	cachePath := filepath.Join(home, capabilitiesName)
	raw, err := os.ReadFile(cachePath)
	if err != nil {
		t.Fatalf("the first init wrote no cache: %v", err)
	}
	if !strings.Contains(string(raw), "sha256:aaa") {
		t.Errorf("the cache does not record the digest:\n%s", raw)
	}

	code, stdout, stderr = initCLI(t, home, "--model-url", fake.url())
	if code != 0 {
		t.Fatalf("second init: exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if got := fake.chatCalls("gemma3:27b"); got != probed {
		t.Errorf("second init made %d more chat requests, want 0: the verdict is cached", got-probed)
	}
	if !strings.Contains(stdout, "cached from") {
		t.Errorf("second init does not say the verdict is cached:\n%s", stdout)
	}
	if !strings.Contains(stdout, "structured output") {
		t.Errorf("second init does not report the cached verdict:\n%s", stdout)
	}

	fake.repull("gemma3:27b", "sha256:bbb")
	code, stdout, stderr = initCLI(t, home, "--model-url", fake.url())
	if code != 0 {
		t.Fatalf("third init: exit code = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if got := fake.chatCalls("gemma3:27b"); got != 2*probed {
		t.Errorf("third init made %d chat requests in total, want %d: a new digest is a new model and is probed again", got, 2*probed)
	}
	if strings.Contains(stdout, "cached from") {
		t.Errorf("third init reports a cached verdict for a re-pulled model:\n%s", stdout)
	}
	raw, err = os.ReadFile(cachePath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), "sha256:bbb") || strings.Contains(string(raw), "sha256:aaa") {
		t.Errorf("the cache does not hold the new digest alone:\n%s", raw)
	}
}

// The aliases a fresh models.yaml names come from the probe: of the
// models that returned structured output, called tools and held back, the
// smallest is fast and the largest is smart, and a model that embeds and
// does not chat is embed. The file reads back through the same readModels
// a run uses.
func TestInitFillsAliasesFromTheProbe(t *testing.T) {
	t.Run("a full set", func(t *testing.T) {
		fake := newFakeOllama(t,
			fakeModel{name: "gemma3:27b", digest: "sha256:a", behaviour: "good", size: 17e9},
			fakeModel{name: "llama3.2:3b", digest: "sha256:b", behaviour: "trigger-happy", size: 2e9},
			fakeModel{name: "nomic-embed-text:latest", digest: "sha256:c", behaviour: "embedding", size: 3e8},
		)
		home := t.TempDir()
		code, stdout, stderr := initCLI(t, home, "--model-url", fake.url())
		if code != 0 {
			t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		aliases, _, err := readModels(home, "")
		if err != nil {
			t.Fatalf("the written models.yaml does not read back: %v", err)
		}
		want := map[string]string{"fast": "gemma3:27b", "smart": "gemma3:27b", "embed": "nomic-embed-text:latest"}
		for alias, model := range want {
			if got := aliases[alias]; got != model {
				t.Errorf("alias %s = %q, want %q", alias, got, model)
			}
		}
		if !strings.Contains(stdout, "embeddings") {
			t.Errorf("stdout does not report the embedding model's measurement:\n%s", stdout)
		}
	})

	t.Run("nothing safe for agent nodes", func(t *testing.T) {
		fake := newFakeOllama(t, fakeModel{name: "gemma3:4b", digest: "sha256:b", behaviour: "no-tools", size: 3e9})
		home := t.TempDir()
		code, _, stderr := initCLI(t, home, "--model-url", fake.url())
		if code != 0 {
			t.Fatalf("exit code = %d, want 0\nstderr:\n%s", code, stderr)
		}
		aliases, _, err := readModels(home, "")
		if err != nil {
			t.Fatalf("the written models.yaml does not read back: %v", err)
		}
		if got := aliases["smart"]; got != "gemma3:4b" {
			t.Errorf("alias smart = %q, want the only model that returned structured output", got)
		}
		if _, named := aliases["embed"]; named {
			t.Errorf("alias embed = %q, want it left unnamed: no model embeds", aliases["embed"])
		}
		body, err := os.ReadFile(filepath.Join(home, modelsName))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(body), "safe for agent nodes") {
			t.Errorf("models.yaml does not say why smart is a fallback:\n%s", body)
		}
	})
}

// The chooser agrees with the probe's warning (agentworker-0mg). fast was
// once the smallest model that returned structured output, which on a
// machine like the one the bead was filed from put it on the very model
// the report above had just called unsafe for agent nodes, and an agent
// node reads the same alias table a model node does. A model that reached
// for a tool unasked is now out of every alias, fast is chosen from the
// models that passed all three probes, and when none did, fast is left
// unnamed and stderr says so rather than naming the least bad.
func TestInitKeepsATriggerHappyModelOutOfEveryAlias(t *testing.T) {
	t.Run("a smaller trigger-happy model is passed over for fast", func(t *testing.T) {
		fake := newFakeOllama(t,
			fakeModel{name: "llama3.2:3b", digest: "sha256:a", behaviour: "trigger-happy", size: 2e9},
			fakeModel{name: "qwen2.5:7b", digest: "sha256:b", behaviour: "good", size: 5e9},
			fakeModel{name: "gemma3:27b", digest: "sha256:c", behaviour: "good", size: 17e9},
		)
		home := t.TempDir()
		code, stdout, stderr := initCLI(t, home, "--model-url", fake.url())
		if code != 0 {
			t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		aliases, _, err := readModels(home, "")
		if err != nil {
			t.Fatalf("the written models.yaml does not read back: %v", err)
		}
		want := map[string]string{"fast": "qwen2.5:7b", "smart": "gemma3:27b"}
		for alias, model := range want {
			if got := aliases[alias]; got != model {
				t.Errorf("alias %s = %q, want %q", alias, got, model)
			}
		}
		if strings.Contains(stderr, "names no model for fast") {
			t.Errorf("stderr says fast is unnamed when a model qualified:\n%s", stderr)
		}
	})

	t.Run("only a trigger-happy model", func(t *testing.T) {
		fake := newFakeOllama(t, fakeModel{name: "llama3.2:3b", digest: "sha256:a", behaviour: "trigger-happy", size: 2e9})
		home := t.TempDir()
		code, stdout, stderr := initCLI(t, home, "--model-url", fake.url())
		if code != 0 {
			t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		aliases, _, err := readModels(home, "")
		if err != nil {
			t.Fatalf("the written models.yaml does not read back: %v", err)
		}
		for _, alias := range []string{"fast", "smart"} {
			if got, named := aliases[alias]; named {
				t.Errorf("alias %s = %q, want it left unnamed: the only model reached for a tool unasked", alias, got)
			}
		}
		modelsPath := filepath.Join(home, modelsName)
		body, err := os.ReadFile(modelsPath)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(body), "# fast:") {
			t.Errorf("models.yaml does not carry fast commented out with why:\n%s", body)
		}
		if !strings.Contains(stderr, modelsPath+" names no model for fast") {
			t.Errorf("stderr does not say that no fast alias was written:\n%s", stderr)
		}

		// A second init keeps the file it finds, and a line saying no
		// fast alias was written would then be about a file init did not
		// touch, which may well name one by hand.
		code, stdout, stderr = initCLI(t, home, "--model-url", fake.url())
		if code != 0 {
			t.Fatalf("second init: exit code = %d, want 0\nstderr:\n%s", code, stderr)
		}
		if !strings.Contains(stdout, "kept "+modelsPath) {
			t.Fatalf("second init does not say it kept %s:\n%s", modelsPath, stdout)
		}
		if strings.Contains(stderr, "names no model for fast") {
			t.Errorf("second init claims it wrote no fast alias into a file it kept:\n%s", stderr)
		}
	})

	// The third probe. A model that called tools and held back but
	// answered the structured-output probe with a route outside the enum
	// did not pass all three, so it is not fast, and since smart's
	// fallback wants structured output too, it is not smart either.
	t.Run("a model that fails the structured-output probe is not fast either", func(t *testing.T) {
		fake := newFakeOllama(t, fakeModel{name: "odd:7b", digest: "sha256:a", behaviour: "bad-structured", size: 5e9})
		home := t.TempDir()
		code, stdout, stderr := initCLI(t, home, "--model-url", fake.url())
		if code != 0 {
			t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		if !strings.Contains(stdout, "structured output  no") {
			t.Fatalf("stdout does not report the failed probe, so this test proves nothing:\n%s", stdout)
		}
		aliases, _, err := readModels(home, "")
		if err != nil {
			t.Fatalf("the written models.yaml does not read back: %v", err)
		}
		for _, alias := range []string{"fast", "smart"} {
			if got, named := aliases[alias]; named {
				t.Errorf("alias %s = %q, want it left unnamed: the model failed the structured-output probe", alias, got)
			}
		}
		if !strings.Contains(stderr, "names no model for fast") {
			t.Errorf("stderr does not say that no fast alias was written:\n%s", stderr)
		}
	})

	// Two ways of not passing all three that are not a restraint failure:
	// smart may still fall back to such a model, fast may not.
	for _, tc := range []struct{ name, behaviour string }{
		{"a model the server refuses tools for", "no-tools"},
		{"a model that never calls the tool a question needs", "tool-shy"},
	} {
		t.Run(tc.name+" is not fast either", func(t *testing.T) {
			fake := newFakeOllama(t, fakeModel{name: "gemma3:4b", digest: "sha256:a", behaviour: tc.behaviour, size: 3e9})
			home := t.TempDir()
			code, stdout, stderr := initCLI(t, home, "--model-url", fake.url())
			if code != 0 {
				t.Fatalf("exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
			}
			aliases, _, err := readModels(home, "")
			if err != nil {
				t.Fatalf("the written models.yaml does not read back: %v", err)
			}
			if got, named := aliases["fast"]; named {
				t.Errorf("alias fast = %q, want it left unnamed: the model did not pass all three probes", got)
			}
			if got := aliases["smart"]; got != "gemma3:4b" {
				t.Errorf("alias smart = %q, want the fallback: the model returned structured output and was not seen reaching for a tool", got)
			}
			if !strings.Contains(stderr, "names no model for fast") {
				t.Errorf("stderr does not say that no fast alias was written:\n%s", stderr)
			}
		})
	}
}

// Every definition shipped under agents/ loads, validates, and passes the
// contract pass against the stock registry, the way the engine's corpus
// test walks its testdata. hello-world.yaml is what init copies and
// example.yaml is what the README points a new user at, and a sample
// that does not validate is worse than none (agentworker-98s).
func TestShippedAgentsValidateAgainstTheStockRegistry(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join("..", "..", agentsDirName, "*.yaml"))
	if err != nil {
		t.Fatalf("globbing the shipped agents: %v", err)
	}
	if len(paths) == 0 {
		t.Fatal("found no shipped agents, so this proves nothing")
	}
	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := validateFile(path, &stdout, &stderr); code != 0 {
				t.Errorf("exit %d, want 0:\n%s", code, stderr.String())
			}
			// A warning, not an error, and the one a shipped sample must
			// not earn: a builtin or tool the stock registry lacks is a
			// sample that validates and then fails its first run.
			if strings.Contains(stderr.String(), "no registered runner implements") {
				t.Errorf("names something a stock build does not implement:\n%s", stderr.String())
			}
		})
	}
}
