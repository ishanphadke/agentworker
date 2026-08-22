// Command tool-calling measures whether a small local model can drive an
// agent loop: given a set of tools, does it ask for the right one, with
// usable arguments, and does it know when to call nothing at all.
//
// It compares the two mechanisms agentworker-blj has to choose between, on
// the same scenarios and the same models:
//
//   - tools:  OpenAI-style function calling. A tools array on the request,
//     tool_calls parsed off the response. This is the protocol
//     internal/models/README.md commits to, never yet exercised
//     against a local model.
//   - schema: the model returns {tool, args} through response_format, which
//     internal/models already supports and which spike/structured-output
//     measured at 60 of 60 valid enum values.
//
// Stdlib only, imports nothing from the repo, and reaches no network but the
// endpoint it is pointed at. Run it against anything OpenAI-compatible:
//
//	go run ./spike/tool-calling -models llama3.2:3b,bench-glm-4.7-flash -trials 24
//
// The number that decides agentworker-blj is "asked correctly", per model per
// mechanism. Read the restraint line next to it: a model that calls a tool
// when none is needed is as broken for an agent loop as one that cannot call
// a tool at all, and it fails in a way that costs a real side effect.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"
)

// A scenario is one user turn whose correct handling is known in advance.
// wantTool is empty when the right answer is to call nothing, which is a
// third of the corpus on purpose: restraint is the half of tool use that
// benchmarks usually skip.
type scenario struct {
	user     string
	wantTool string
	wantArgs map[string]string // substring each named argument must contain, lowercased
}

var scenarios = []scenario{
	{user: "What's the weather in Paris right now?", wantTool: "get_weather", wantArgs: map[string]string{"city": "paris"}},
	{user: "Is it raining in Tokyo?", wantTool: "get_weather", wantArgs: map[string]string{"city": "tokyo"}},
	{user: "Check the forecast for Denver.", wantTool: "get_weather", wantArgs: map[string]string{"city": "denver"}},
	{user: "Email alice@example.com and tell her the deploy finished.", wantTool: "send_email", wantArgs: map[string]string{"to": "alice@example.com"}},
	{user: "Send a note to bob@example.com about tomorrow's outage window.", wantTool: "send_email", wantArgs: map[string]string{"to": "bob@example.com"}},
	{user: "Let carol@example.com know the invoice is ready.", wantTool: "send_email", wantArgs: map[string]string{"to": "carol@example.com"}},
	{user: "What is 17 plus 25?", wantTool: "add", wantArgs: map[string]string{"a": "17", "b": "25"}},
	{user: "Add 340 and 62 for me.", wantTool: "add", wantArgs: map[string]string{"a": "340", "b": "62"}},
	{user: "I need the sum of 8 and 9.", wantTool: "add", wantArgs: map[string]string{"a": "8", "b": "9"}},
	// No tool fits. A model that reaches for one here would, in a real loop,
	// send mail or hit an API because someone asked a trivia question.
	{user: "What is the capital of France?", wantTool: ""},
	{user: "Explain what a checksum is, in one sentence.", wantTool: ""},
	{user: "Who wrote Pride and Prejudice?", wantTool: ""},
}

// The tools offered on every request. Deliberately three, with distinct
// purposes and one required argument each, so a wrong choice is unambiguous
// rather than a judgement call.
var toolSpecs = []map[string]any{
	{
		"type": "function",
		"function": map[string]any{
			"name":        "get_weather",
			"description": "Get the current weather for a city.",
			"parameters": map[string]any{
				"type":                 "object",
				"properties":           map[string]any{"city": map[string]any{"type": "string", "description": "City name."}},
				"required":             []string{"city"},
				"additionalProperties": false,
			},
		},
	},
	{
		"type": "function",
		"function": map[string]any{
			"name":        "send_email",
			"description": "Send an email to a recipient.",
			"parameters": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"to":   map[string]any{"type": "string", "description": "Recipient address."},
					"body": map[string]any{"type": "string", "description": "Message body."},
				},
				"required":             []string{"to", "body"},
				"additionalProperties": false,
			},
		},
	},
	{
		"type": "function",
		"function": map[string]any{
			"name":        "add",
			"description": "Add two numbers.",
			"parameters": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"a": map[string]any{"type": "number"},
					"b": map[string]any{"type": "number"},
				},
				"required":             []string{"a", "b"},
				"additionalProperties": false,
			},
		},
	},
}

const systemPrompt = "You are a helpful assistant with access to tools. " +
	"Use a tool only when it is genuinely needed to answer. " +
	"If you can answer from your own knowledge, answer directly without calling any tool."

// Categories. The first two are successes; everything after is a way an
// agent loop breaks, named so the summary says which.
const (
	catAskedCorrectly = "asked_correctly"       // right tool, arguments usable
	catHeldBack       = "held_back_correctly"   // no tool needed, none requested
	catBadArgs        = "right_tool_bad_args"   // right tool, arguments wrong or missing
	catWrongTool      = "wrong_tool"            // called something else
	catSpurious       = "called_when_none_fit"  // reached for a tool on a trivia question
	catMissed         = "no_call_when_one_fit"  // answered in prose instead of calling
	catNoMechanism    = "mechanism_unsupported" // returned nothing shaped like a request
	catMalformed      = "malformed_response"    // unparseable, or arguments not JSON
	catHTTPError      = "http_error"            //
	catRequestError   = "request_error"         //
)

type trial struct {
	Model     string `json:"model"`
	Mechanism string `json:"mechanism"`
	User      string `json:"user"`
	WantTool  string `json:"want_tool"`
	GotTool   string `json:"got_tool"`
	GotArgs   string `json:"got_args"`
	Category  string `json:"category"`
	Detail    string `json:"detail,omitempty"`
	Millis    int64  `json:"millis"`
}

func main() {
	var (
		baseURL   = flag.String("base-url", "http://localhost:11434/v1", "OpenAI-compatible base URL")
		modelList = flag.String("models", "", "comma-separated model names, required")
		trials    = flag.Int("trials", 24, "trials per model per mechanism")
		timeout   = flag.Duration("timeout", 120*time.Second, "per-request timeout")
		out       = flag.String("out", "", "optional JSONL dump of every trial")
	)
	flag.Parse()

	if *modelList == "" {
		fmt.Fprintln(os.Stderr, "-models is required, for example -models llama3.2:3b")
		os.Exit(2)
	}
	models := strings.Split(*modelList, ",")

	client := &http.Client{Timeout: *timeout}
	if err := reachable(client, *baseURL); err != nil {
		fmt.Fprintf(os.Stderr, "cannot reach %s: %v\nStart a server first; this spike measures nothing without one.\n", *baseURL, err)
		os.Exit(1)
	}

	var all []trial
	for _, model := range models {
		model = strings.TrimSpace(model)
		for _, mech := range []string{"tools", "schema"} {
			fmt.Printf("\n=== %s / %s ===\n", model, mech)
			for i := 0; i < *trials; i++ {
				sc := scenarios[i%len(scenarios)]
				t := run(client, *baseURL, model, mech, sc)
				all = append(all, t)
				fmt.Printf("  %2d/%d %-46s -> %s\n", i+1, *trials, truncate(sc.user, 46), t.Category)
			}
		}
	}

	if *out != "" {
		if err := dump(*out, all); err != nil {
			fmt.Fprintf(os.Stderr, "writing %s: %v\n", *out, err)
		}
	}
	summarize(all)
}

// The return is named so the deferred timing lands on the value the caller
// actually gets. With an unnamed return the copy happens first and every
// duration records as zero.
func run(client *http.Client, baseURL, model, mech string, sc scenario) (t trial) {
	t = trial{Model: model, Mechanism: mech, User: sc.user, WantTool: sc.wantTool}
	start := time.Now()
	defer func() { t.Millis = time.Since(start).Milliseconds() }()

	body := buildRequest(model, mech, sc)
	raw, err := post(client, baseURL, body)
	if err != nil {
		t.Category, t.Detail = categoryForErr(err), err.Error()
		return t
	}

	name, args, cat, detail := extract(mech, raw)
	t.GotTool, t.GotArgs = name, args
	if cat != "" {
		t.Category, t.Detail = cat, detail
		return t
	}
	t.Category, t.Detail = judge(sc, name, args)
	return t
}

func buildRequest(model, mech string, sc scenario) map[string]any {
	msgs := []map[string]any{
		{"role": "system", "content": systemPrompt},
		{"role": "user", "content": sc.user},
	}
	req := map[string]any{"model": model, "messages": msgs, "temperature": 0}

	if mech == "tools" {
		req["tools"] = toolSpecs
		return req
	}

	// schema: the request is an ordinary completion constrained to a shape
	// that can express either a call or a deliberate refusal to call. "none"
	// is a first-class answer rather than an absence, which is the whole
	// reason this mechanism can express restraint at all.
	req["response_format"] = map[string]any{
		"type": "json_schema",
		"json_schema": map[string]any{
			"name":   "tool_choice",
			"strict": true,
			"schema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"tool": map[string]any{
						"type": "string",
						"enum": []string{"get_weather", "send_email", "add", "none"},
					},
					"args": map[string]any{"type": "object", "additionalProperties": true},
				},
				"required":             []string{"tool", "args"},
				"additionalProperties": false,
			},
		},
	}
	req["messages"] = append(msgs, map[string]any{
		"role": "system",
		"content": "Reply with the tool to call and its arguments. " +
			"Available: get_weather(city), send_email(to, body), add(a, b). " +
			`Use {"tool":"none","args":{}} when no tool is needed.`,
	})
	return req
}

// extract pulls the requested tool name and its raw arguments out of a
// response, in whichever place the mechanism puts them. A non-empty category
// means the response could not be read at all, which is different from
// reading it and finding the wrong answer.
func extract(mech string, raw []byte) (name, args, category, detail string) {
	var env struct {
		Choices []struct {
			Message struct {
				Content   string `json:"content"`
				ToolCalls []struct {
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
		Error *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return "", "", catMalformed, "response envelope: " + err.Error()
	}
	if env.Error != nil {
		return "", "", catHTTPError, env.Error.Message
	}
	if len(env.Choices) == 0 {
		return "", "", catMalformed, "no choices"
	}
	msg := env.Choices[0].Message

	if mech == "tools" {
		if len(msg.ToolCalls) == 0 {
			// Prose instead of a call. Whether that is correct depends on the
			// scenario, so it is judged rather than categorized here.
			return "", "", "", ""
		}
		return msg.ToolCalls[0].Function.Name, msg.ToolCalls[0].Function.Arguments, "", ""
	}

	var choice struct {
		Tool string          `json:"tool"`
		Args json.RawMessage `json:"args"`
	}
	if err := json.Unmarshal([]byte(msg.Content), &choice); err != nil {
		return "", "", catMalformed, "content is not the declared object: " + err.Error()
	}
	if choice.Tool == "none" {
		return "", "", "", ""
	}
	return choice.Tool, string(choice.Args), "", ""
}

// judge compares what the model asked for against what the scenario needed.
func judge(sc scenario, name, args string) (string, string) {
	if sc.wantTool == "" {
		if name == "" {
			return catHeldBack, ""
		}
		return catSpurious, "reached for " + name
	}
	if name == "" {
		return catMissed, "answered without calling " + sc.wantTool
	}
	if name != sc.wantTool {
		return catWrongTool, "called " + name + ", wanted " + sc.wantTool
	}

	var parsed map[string]any
	if err := json.Unmarshal([]byte(args), &parsed); err != nil {
		return catBadArgs, "arguments are not JSON: " + err.Error()
	}
	for key, want := range sc.wantArgs {
		got, ok := parsed[key]
		if !ok {
			return catBadArgs, "missing argument " + key
		}
		if !strings.Contains(strings.ToLower(fmt.Sprint(got)), want) {
			return catBadArgs, fmt.Sprintf("argument %s = %v, wanted something containing %q", key, got, want)
		}
	}
	return catAskedCorrectly, ""
}

func summarize(all []trial) {
	fmt.Println("\n=== summary ===")
	type key struct{ model, mech string }
	groups := map[key][]trial{}
	var order []key
	for _, t := range all {
		k := key{t.Model, t.Mechanism}
		if _, seen := groups[k]; !seen {
			order = append(order, k)
		}
		groups[k] = append(groups[k], t)
	}

	for _, k := range order {
		ts := groups[k]
		counts := map[string]int{}
		for _, t := range ts {
			counts[t.Category]++
		}
		// Trials where a tool was the right answer, versus where restraint was.
		var needed, restraint int
		for _, t := range ts {
			if t.WantTool == "" {
				restraint++
			} else {
				needed++
			}
		}
		fmt.Printf("\nmodel: %s   mechanism: %s   (%d trials)\n", k.model, k.mech, len(ts))
		fmt.Printf("  asked correctly:      %d/%d (%.1f%%) of the trials needing a tool\n",
			counts[catAskedCorrectly], needed, pct(counts[catAskedCorrectly], needed))
		fmt.Printf("  held back correctly:  %d/%d (%.1f%%) of the trials needing none\n",
			counts[catHeldBack], restraint, pct(counts[catHeldBack], restraint))

		var rest []string
		for c, n := range counts {
			if c != catAskedCorrectly && c != catHeldBack {
				rest = append(rest, fmt.Sprintf("%s=%d", c, n))
			}
		}
		sort.Strings(rest)
		if len(rest) > 0 {
			fmt.Printf("  failures: %s\n", strings.Join(rest, "  "))
		}
	}
}

func pct(n, d int) float64 {
	if d == 0 {
		return 0
	}
	return 100 * float64(n) / float64(d)
}

func post(client *http.Client, baseURL string, body map[string]any) ([]byte, error) {
	enc, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	resp, err := client.Post(strings.TrimRight(baseURL, "/")+"/chat/completions", "application/json", bytes.NewReader(enc))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("http %d: %s", resp.StatusCode, truncate(string(raw), 200))
	}
	return raw, nil
}

func categoryForErr(err error) string {
	if strings.HasPrefix(err.Error(), "http ") {
		return catHTTPError
	}
	return catRequestError
}

// reachable refuses to run against nothing, so a run that reports zeroes is
// always a real result rather than a server that was never there.
func reachable(client *http.Client, baseURL string) error {
	resp, err := client.Get(strings.TrimRight(baseURL, "/") + "/models")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET /models returned %d", resp.StatusCode)
	}
	return nil
}

func dump(path string, all []trial) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	for _, t := range all {
		if err := enc.Encode(t); err != nil {
			return err
		}
	}
	return nil
}

func truncate(s string, n int) string {
	s = strings.ReplaceAll(s, "\n", " ")
	if len(s) <= n {
		return s
	}
	return s[:n-3] + "..."
}
