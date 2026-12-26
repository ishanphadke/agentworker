package models

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/ishanphadke/agentworker/internal/permissions"
)

// LocalMaxTokens caps one answer under a Local profile, thinking included.
// A small model that falls into repeating itself otherwise generates until
// its context is full, and the agent loop's budget is only checked between
// turns.
const LocalMaxTokens = 8192

const (
	// localCheckTimeout bounds each request that asks the server about
	// itself, as opposed to loading a model.
	localCheckTimeout = 5 * time.Second

	// localCheckTTL is how long a successful check of a model stands. It is
	// under the five minutes Ollama keeps an idle model loaded, so a model
	// that was unloaded, or a server that restarted with another context
	// length, is looked at again.
	localCheckTTL = 4 * time.Minute

	// localBusyRetries bounds how often a request the server turned away
	// before generating anything is sent again.
	localBusyRetries = 2

	// localCharsPerToken turns characters into an estimate of tokens. It is
	// lower than the usual four for English because tool results are mostly
	// JSON, and the cost of guessing high is an early, explained failure
	// where guessing low is a silently shortened conversation.
	localCharsPerToken = 3
)

// Local is how a Runner treats a model running on this machine, set by
// "profile: local" in models.yaml. Nil is every other endpoint, and leaves
// each request and each failure as it is without one.
//
// A local model makes mistakes a hosted one rarely does: it writes a tool
// call as prose, names a tool that does not exist, or stops halfway. Left
// fatal, those end runs for reasons that say nothing about the code being
// tested. With a profile set:
//
//   - The server and model are checked before the first request, so a
//     server that is not running or a model that is not installed is
//     reported as that.
//   - Sampling is pinned and one answer's length is capped.
//   - A conversation that does not fit the model's context is an error.
//     Ollama otherwise drops the oldest messages without saying so.
//   - A number or boolean sent as text is read as the type the tool declares.
//   - The agent loop shows the model its mistake and asks again, bounded by
//     the node's max_consecutive_errors and its budget.
//
// It never widens what a model may do. A mistaken call is explained to the
// model and not run, and every other call goes through the permission rules
// as before.
type Local struct {
	mu      sync.Mutex
	checked map[string]localModel
}

type localModel struct {
	window int // context length in tokens, zero when the server does not say
	at     time.Time
}

// LocalSetupError reports a machine that is not ready to answer: the server
// is not running, or the model is not installed. Neither is something the
// model or a retry can fix, and neither is a defect in the run.
type LocalSetupError struct{ Problem string }

func (e *LocalSetupError) Error() string { return "local model setup: " + e.Problem }

// ContextOverflowError reports a conversation too long for the context the
// local server gave the model.
type ContextOverflowError struct {
	Model     string
	Window    int
	Tokens    int
	Estimated bool
}

func (e *ContextOverflowError) Error() string {
	about := ""
	if e.Estimated {
		about = "about "
	}
	return fmt.Sprintf("the conversation is %s%d tokens and %s was loaded with a context of %d, so the server would drop the start of it without saying so: raise OLLAMA_CONTEXT_LENGTH where Ollama is started, or shorten the task", about, e.Tokens, e.Model, e.Window)
}

// ToolCallError reports a tool call the model asked for that could not be
// read. Nothing was run. Usage is what the turn cost, when the server said.
type ToolCallError struct {
	Err   error
	Usage *Usage
}

func (e *ToolCallError) Error() string {
	return fmt.Sprintf("the response's tool call could not be parsed: %v", e.Err)
}

func (e *ToolCallError) Unwrap() error { return e.Err }

// StatusError reports a completion the server refused.
type StatusError struct {
	Status int
	Body   string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("server returned status %d: %s", e.Status, e.Body)
}

// busy reports a refusal made before anything was generated, by a server
// that is over capacity or whose model process died, which the server
// restarts for the next request.
func (e *StatusError) busy() bool {
	return e.Status == http.StatusServiceUnavailable ||
		e.Status >= 500 && strings.Contains(e.Body, "runner process has terminated")
}

// unreadableToolCall recognises Ollama saying it could not parse the call a
// model wrote. It answers with a server error, though the fault is in the
// model's output and asking again often fixes it.
func unreadableToolCall(message string) bool {
	return strings.Contains(strings.ToLower(message), "error parsing tool call")
}

// pin sets the fields a local request carries that others leave out.
func (l *Local) pin(req *chatRequest, window int) {
	zero, seed := 0.0, 1
	req.Temperature, req.Seed = &zero, &seed
	req.MaxTokens = LocalMaxTokens
	if window > 0 && window/2 < req.MaxTokens {
		req.MaxTokens = window / 2
	}
}

// fits refuses a request whose prompt is longer than window.
func fits(req chatRequest, window int) error {
	if window <= 0 {
		return nil
	}
	chars := 0
	for _, m := range req.Messages {
		chars += utf8.RuneCountInString(m.Content)
		if len(m.ToolCalls) > 0 {
			encoded, _ := json.Marshal(m.ToolCalls)
			chars += len(encoded)
		}
	}
	if len(req.Tools) > 0 {
		encoded, _ := json.Marshal(req.Tools)
		chars += len(encoded)
	}
	if tokens := chars / localCharsPerToken; tokens >= window {
		return &ContextOverflowError{Model: req.Model, Window: window, Tokens: tokens, Estimated: true}
	}
	return nil
}

// prepare checks that the server is up and holds model, loads it, and
// returns its context length. A server that is not Ollama has none of the
// endpoints this asks and is left unchecked, with a length of zero.
func (l *Local) prepare(ctx context.Context, client *http.Client, baseURL, model string) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	key := baseURL + "\x00" + model
	if m, ok := l.checked[key]; ok && time.Since(m.at) < localCheckTTL {
		return m.window, nil
	}

	listCtx, cancel := context.WithTimeout(ctx, localCheckTimeout)
	installed, err := ListOllama(listCtx, client, baseURL)
	cancel()
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	var unreachable *url.Error
	switch {
	case errors.As(err, &unreachable):
		return 0, &LocalSetupError{Problem: fmt.Sprintf("nothing is answering at %s, so start Ollama (ollama serve) and try again: %v", redactURL(OllamaRoot(baseURL)), unreachable.Err)}
	case err != nil:
		l.remember(key, 0)
		return 0, nil
	case !holds(installed, model):
		return 0, &LocalSetupError{Problem: fmt.Sprintf("Ollama at %s has no model %q (it has: %s): name an installed one in models.yaml", redactURL(OllamaRoot(baseURL)), model, modelNames(installed))}
	}

	// Loading is its own request so that its time is not taken for the
	// model's, and because the context length is only known once loaded.
	root := OllamaRoot(baseURL)
	if err := askOllama(ctx, client, http.MethodPost, root+"/api/generate", map[string]any{"model": model, "stream": false}, nil); err != nil {
		return 0, &LocalSetupError{Problem: fmt.Sprintf("Ollama could not load %s: %v", model, err)}
	}
	var running struct {
		Models []struct {
			Name          string `json:"name"`
			ContextLength int    `json:"context_length"`
		} `json:"models"`
	}
	psCtx, cancel := context.WithTimeout(ctx, localCheckTimeout)
	defer cancel()
	window := 0
	// An older Ollama reports no length. The run is still sound, so a
	// failure here costs only the overflow check.
	if err := askOllama(psCtx, client, http.MethodGet, root+"/api/ps", nil, &running); err == nil {
		for _, m := range running.Models {
			if sameModel(m.Name, model) {
				window = m.ContextLength
			}
		}
	}
	l.remember(key, window)
	return window, nil
}

func (l *Local) remember(key string, window int) {
	if l.checked == nil {
		l.checked = map[string]localModel{}
	}
	l.checked[key] = localModel{window: window, at: time.Now()}
}

// forget drops what is known about every model, after a request failed in a
// way that says the server changed underneath.
func (l *Local) forget() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.checked = nil
}

// sameModel compares names the way Ollama does: no tag means "latest".
func sameModel(a, b string) bool {
	tagged := func(s string) string {
		if !strings.Contains(s[strings.LastIndex(s, "/")+1:], ":") {
			s += ":latest"
		}
		return strings.ToLower(s)
	}
	return tagged(a) == tagged(b)
}

func holds(installed []OllamaModel, model string) bool {
	return slices.ContainsFunc(installed, func(m OllamaModel) bool { return sameModel(m.Name, model) })
}

func modelNames(installed []OllamaModel) string {
	if len(installed) == 0 {
		return "none"
	}
	names := make([]string, len(installed))
	for i, m := range installed {
		names[i] = m.Name
	}
	slices.Sort(names)
	return strings.Join(names, ", ")
}

// askOllama makes one request of Ollama's own API, decoding into out when it
// is not nil.
func askOllama(ctx context.Context, client *http.Client, method, url string, in, out any) error {
	var body io.Reader
	if in != nil {
		encoded, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return scrubURL(err)
	}
	defer resp.Body.Close()
	raw, err := readCapped(resp.Body, probeResponseLimit, req.URL.Path)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return errors.New(serverError(resp.StatusCode, raw))
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(raw, out)
}

// typeArguments turns a number or a boolean sent as text into the value the
// tool's schema declares, which small models get wrong often: "30" for 30.
// Only text that is exactly such a value is changed, and it is changed
// before the permission rules see the call, so what they judge is what runs.
func typeArguments(calls []ToolCall, specs []ToolSpec) {
	for _, c := range calls {
		i := slices.IndexFunc(specs, func(s ToolSpec) bool { return s.Name == c.Name })
		if i < 0 {
			continue
		}
		props, _ := specs[i].Parameters["properties"].(map[string]any)
		for name, value := range c.Arguments {
			text, isText := value.(string)
			prop, _ := props[name].(map[string]any)
			if !isText || prop == nil {
				continue
			}
			var typed any
			if json.Unmarshal([]byte(text), &typed) != nil {
				continue
			}
			switch v := typed.(type) {
			case float64:
				if prop["type"] == "number" || prop["type"] == "integer" && v == math.Trunc(v) {
					c.Arguments[name] = v
				}
			case bool:
				if prop["type"] == "boolean" {
					c.Arguments[name] = v
				}
			}
		}
	}
}

// toolCallMarkers open a tool call in the formats open models are trained
// on. One in the text means the server did not recognise the call.
var toolCallMarkers = []string{"<tool_call", "<|tool_call", "<function=", "<function_call", "[TOOL_CALLS]"}

// ToolCallInText reports whether content is a tool call the model wrote out
// as text instead of making. Read as prose, it ends the loop as a finished
// answer with the work never done. It is only ever reported and never run:
// text can be quoted from a web page, and a page must not be able to make a
// call.
func ToolCallInText(content string, rules permissions.RuleSet, specs []ToolSpec) bool {
	for _, marker := range toolCallMarkers {
		if strings.Contains(content, marker) {
			return true
		}
	}
	type written struct {
		Name       string          `json:"name"`
		Arguments  json.RawMessage `json:"arguments"`
		Parameters json.RawMessage `json:"parameters"`
	}
	text := []byte(unwrapJSON(content))
	var calls []written
	if json.Unmarshal(text, &calls) != nil {
		var one written
		if json.Unmarshal(text, &one) != nil {
			return false
		}
		calls = []written{one}
	}
	offered := visibleToolDefinitions(rules, specs)
	return slices.ContainsFunc(calls, func(c written) bool {
		return (c.Arguments != nil || c.Parameters != nil) &&
			slices.ContainsFunc(offered, func(d toolDefinition) bool { return d.Function.Name == c.Name })
	})
}

// unwrapJSON removes what local models put around a JSON answer: a leading
// thinking block and a Markdown code fence. Text with neither is returned
// trimmed and otherwise as it was.
func unwrapJSON(content string) string {
	s := strings.TrimSpace(content)
	if rest, ok := strings.CutPrefix(s, "<think>"); ok {
		if _, after, closed := strings.Cut(rest, "</think>"); closed {
			s = strings.TrimSpace(after)
		}
	}
	if rest, ok := strings.CutPrefix(s, "```"); ok {
		if inner, closed := strings.CutSuffix(rest, "```"); closed {
			if _, body, multiline := strings.Cut(inner, "\n"); multiline {
				s = strings.TrimSpace(body)
			}
		}
	}
	return s
}
