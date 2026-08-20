// Command structured-output is a throwaway harness for beads issue
// agentworker-6iq. It is not wired into anything and internal/models does
// not depend on it.
//
// The engine's routing design (internal/engine/graph.go's ModelNode,
// internal/engine/validate.go's route validation) assumes that a chat
// completion request with a JSON-schema response_format containing an enum
// field reliably yields one of the declared enum values. This harness sends
// that exact kind of request, repeatedly, to an OpenAI-compatible endpoint
// (Ollama's /v1/chat/completions by default) and records whether it holds.
//
// Usage:
//
//	go run ./spike/structured-output -models llama3.2,qwen2.5:3b -trials 30
//
// See internal/models/spike-structured-output.md for how to run this against
// a real Ollama install and for the recorded findings.
package main

import (
	"bytes"
	"context"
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

// routes is the enum a routing ModelNode would declare, modeled on a
// support-ticket triage node: exactly the shape internal/engine/graph.go
// describes.
var routes = []string{"billing", "technical", "account", "shipping", "other"}

// scenario is one user message plus the route a reasonable triager would
// pick. expectedRoute is informational only (see the readme note on
// "correct" vs "valid" in the results) and is never fed to the model.
type scenario struct {
	userMessage   string
	expectedRoute string
}

var scenarios = []scenario{
	{"I was charged twice for my subscription this month.", "billing"},
	{"The app crashes every time I try to upload a photo.", "technical"},
	{"I can't remember the email I used to sign up.", "account"},
	{"My package says delivered but I never received it.", "shipping"},
	{"Do you have a referral program?", "other"},
	{"My invoice shows the wrong tax amount.", "billing"},
	{"The login page just shows a blank white screen after I enter my password.", "technical"},
	{"I want to change the display name on my profile.", "account"},
	{"The tracking number you gave me comes back invalid on the carrier's site.", "shipping"},
	{"What are your office hours?", "other"},
	{"You billed me in the wrong currency.", "billing"},
	{"Search results are empty no matter what I type.", "technical"},
}

// --- OpenAI-compatible chat completions wire types (request subset) ---

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type jsonSchemaFormat struct {
	Name   string         `json:"name"`
	Strict bool           `json:"strict"`
	Schema map[string]any `json:"schema"`
}

type responseFormat struct {
	Type       string           `json:"type"`
	JSONSchema jsonSchemaFormat `json:"json_schema"`
}

type chatRequest struct {
	Model          string         `json:"model"`
	Messages       []chatMessage  `json:"messages"`
	Temperature    float64        `json:"temperature"`
	ResponseFormat responseFormat `json:"response_format"`
}

// --- response subset ---

type chatResponse struct {
	Choices []struct {
		Message struct {
			Role      string `json:"role"`
			Content   string `json:"content"`
			Refusal   string `json:"refusal"`
			ToolCalls []any  `json:"tool_calls"`
		} `json:"message"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Error *struct {
		Message string `json:"message"`
		Type    string `json:"type"`
	} `json:"error"`
}

// routeDecision is the shape the response_format schema requires the model
// to fill in.
type routeDecision struct {
	Route  string `json:"route"`
	Reason string `json:"reason"`
}

// category buckets a trial outcome. These are the failure modes the spike
// exists to distinguish between, not just a pass/fail count.
type category string

const (
	catSuccessMatch  category = "success_valid_and_expected"
	catSuccessValid  category = "success_valid_but_unexpected_route"
	catHTTPError     category = "http_error"
	catRequestError  category = "request_error"
	catRefusal       category = "model_refusal"
	catEmptyContent  category = "empty_content"
	catMalformedJSON category = "malformed_json"
	catMissingField  category = "missing_route_field"
	catInvalidEnum   category = "invalid_enum_value"
	catResponseParse category = "response_envelope_parse_error"
)

type trialResult struct {
	Model         string   `json:"model"`
	Scenario      string   `json:"scenario"`
	ExpectedRoute string   `json:"expected_route"`
	Category      category `json:"category"`
	RawContent    string   `json:"raw_content,omitempty"`
	Detail        string   `json:"detail,omitempty"`
	Latency       string   `json:"latency"`
}

func buildSchema() map[string]any {
	return map[string]any{
		"type": "object",
		"properties": map[string]any{
			"route": map[string]any{
				"type": "string",
				"enum": routes,
			},
			"reason": map[string]any{
				"type": "string",
			},
		},
		"required":             []string{"route", "reason"},
		"additionalProperties": false,
	}
}

func systemPrompt() string {
	return fmt.Sprintf(
		"You are a support ticket router. Read the customer message and classify it into exactly one route: %s. Respond only through the provided JSON schema.",
		strings.Join(routes, ", "),
	)
}

func runTrial(ctx context.Context, client *http.Client, baseURL, model string, sc scenario, temperature float64) trialResult {
	req := chatRequest{
		Model: model,
		Messages: []chatMessage{
			{Role: "system", Content: systemPrompt()},
			{Role: "user", Content: sc.userMessage},
		},
		Temperature: temperature,
		ResponseFormat: responseFormat{
			Type: "json_schema",
			JSONSchema: jsonSchemaFormat{
				Name:   "route_decision",
				Strict: true,
				Schema: buildSchema(),
			},
		},
	}

	body, err := json.Marshal(req)
	if err != nil {
		return trialResult{Model: model, Scenario: sc.userMessage, ExpectedRoute: sc.expectedRoute,
			Category: catRequestError, Detail: fmt.Sprintf("marshal request: %v", err)}
	}

	url := strings.TrimRight(baseURL, "/") + "/chat/completions"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return trialResult{Model: model, Scenario: sc.userMessage, ExpectedRoute: sc.expectedRoute,
			Category: catRequestError, Detail: fmt.Sprintf("build request: %v", err)}
	}
	httpReq.Header.Set("Content-Type", "application/json")

	start := time.Now()
	resp, err := client.Do(httpReq)
	latency := time.Since(start)
	if err != nil {
		return trialResult{Model: model, Scenario: sc.userMessage, ExpectedRoute: sc.expectedRoute,
			Category: catRequestError, Detail: err.Error(), Latency: latency.String()}
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return trialResult{Model: model, Scenario: sc.userMessage, ExpectedRoute: sc.expectedRoute,
			Category: catRequestError, Detail: fmt.Sprintf("read response body: %v", err), Latency: latency.String()}
	}

	if resp.StatusCode != http.StatusOK {
		return trialResult{Model: model, Scenario: sc.userMessage, ExpectedRoute: sc.expectedRoute,
			Category: catHTTPError,
			Detail:   fmt.Sprintf("status %d: %s", resp.StatusCode, truncate(string(respBody), 500)),
			Latency:  latency.String()}
	}

	var cr chatResponse
	if err := json.Unmarshal(respBody, &cr); err != nil {
		return trialResult{Model: model, Scenario: sc.userMessage, ExpectedRoute: sc.expectedRoute,
			Category: catResponseParse,
			Detail:   fmt.Sprintf("unmarshal envelope: %v; body=%s", err, truncate(string(respBody), 500)),
			Latency:  latency.String()}
	}

	if cr.Error != nil {
		return trialResult{Model: model, Scenario: sc.userMessage, ExpectedRoute: sc.expectedRoute,
			Category: catHTTPError,
			Detail:   fmt.Sprintf("api error (type=%s): %s", cr.Error.Type, cr.Error.Message),
			Latency:  latency.String()}
	}

	if len(cr.Choices) == 0 {
		return trialResult{Model: model, Scenario: sc.userMessage, ExpectedRoute: sc.expectedRoute,
			Category: catEmptyContent, Detail: "no choices in response", Latency: latency.String()}
	}

	msg := cr.Choices[0].Message
	if msg.Refusal != "" {
		return trialResult{Model: model, Scenario: sc.userMessage, ExpectedRoute: sc.expectedRoute,
			Category: catRefusal, Detail: msg.Refusal, Latency: latency.String()}
	}
	if strings.TrimSpace(msg.Content) == "" {
		return trialResult{Model: model, Scenario: sc.userMessage, ExpectedRoute: sc.expectedRoute,
			Category: catEmptyContent, Detail: fmt.Sprintf("finish_reason=%s", cr.Choices[0].FinishReason), Latency: latency.String()}
	}

	var decision routeDecision
	if err := json.Unmarshal([]byte(msg.Content), &decision); err != nil {
		return trialResult{Model: model, Scenario: sc.userMessage, ExpectedRoute: sc.expectedRoute,
			Category: catMalformedJSON, RawContent: truncate(msg.Content, 500), Detail: err.Error(), Latency: latency.String()}
	}

	if decision.Route == "" {
		return trialResult{Model: model, Scenario: sc.userMessage, ExpectedRoute: sc.expectedRoute,
			Category: catMissingField, RawContent: truncate(msg.Content, 500), Latency: latency.String()}
	}

	if !contains(routes, decision.Route) {
		return trialResult{Model: model, Scenario: sc.userMessage, ExpectedRoute: sc.expectedRoute,
			Category: catInvalidEnum, RawContent: truncate(msg.Content, 500),
			Detail: fmt.Sprintf("got %q, not in declared enum", decision.Route), Latency: latency.String()}
	}

	if decision.Route == sc.expectedRoute {
		return trialResult{Model: model, Scenario: sc.userMessage, ExpectedRoute: sc.expectedRoute,
			Category: catSuccessMatch, RawContent: truncate(msg.Content, 500), Latency: latency.String()}
	}
	return trialResult{Model: model, Scenario: sc.userMessage, ExpectedRoute: sc.expectedRoute,
		Category: catSuccessValid, RawContent: truncate(msg.Content, 500),
		Detail: fmt.Sprintf("model said %q", decision.Route), Latency: latency.String()}
}

func contains(set []string, v string) bool {
	for _, s := range set {
		if s == v {
			return true
		}
	}
	return false
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "...(truncated)"
}

// checkReachable does a minimal GET against baseURL/models, which every
// OpenAI-compatible server (including Ollama) exposes, before spending time
// on trials.
func checkReachable(ctx context.Context, client *http.Client, baseURL string) error {
	url := strings.TrimRight(baseURL, "/") + "/models"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 500 {
		return fmt.Errorf("server returned status %d", resp.StatusCode)
	}
	return nil
}

func main() {
	baseURL := flag.String("base-url", "http://localhost:11434/v1", "OpenAI-compatible base URL")
	modelsFlag := flag.String("models", "llama3.2,qwen2.5:3b", "comma-separated list of model names to test (must already be pulled)")
	trials := flag.Int("trials", 30, "number of trials to run per model, cycling through the scenario set")
	temperature := flag.Float64("temperature", 0.7, "sampling temperature")
	timeout := flag.Duration("timeout", 60*time.Second, "per-request timeout")
	outPath := flag.String("out", "", "optional path to write raw per-trial results as JSONL")
	skipCheck := flag.Bool("skip-reachability-check", false, "skip the initial GET /models reachability probe")
	flag.Parse()

	models := splitAndTrim(*modelsFlag)
	if len(models) == 0 {
		fmt.Fprintln(os.Stderr, "no models given, pass -models")
		os.Exit(2)
	}

	client := &http.Client{Timeout: *timeout}
	ctx := context.Background()

	if !*skipCheck {
		if err := checkReachable(ctx, client, *baseURL); err != nil {
			fmt.Fprintf(os.Stderr, "cannot reach %s: %v\n", *baseURL, err)
			fmt.Fprintln(os.Stderr, "no OpenAI-compatible server appears to be listening. Start Ollama (`ollama serve`) or point -base-url at one that is running, then re-run.")
			os.Exit(1)
		}
	}

	var out io.Writer
	if *outPath != "" {
		f, err := os.Create(*outPath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "cannot open -out file: %v\n", err)
			os.Exit(1)
		}
		defer f.Close()
		out = f
	}

	allResults := map[string][]trialResult{}

	for _, model := range models {
		fmt.Printf("=== %s ===\n", model)
		var results []trialResult
		for i := 0; i < *trials; i++ {
			sc := scenarios[i%len(scenarios)]
			r := runTrial(ctx, client, *baseURL, model, sc, *temperature)
			results = append(results, r)
			fmt.Printf("  trial %2d/%d [%s] -> %s\n", i+1, *trials, truncate(sc.userMessage, 40), r.Category)
			if out != nil {
				line, _ := json.Marshal(r)
				fmt.Fprintln(out, string(line))
			}
		}
		allResults[model] = results
		fmt.Println()
	}

	printSummary(allResults)
}

func splitAndTrim(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func printSummary(allResults map[string][]trialResult) {
	fmt.Println("=== summary ===")
	models := make([]string, 0, len(allResults))
	for m := range allResults {
		models = append(models, m)
	}
	sort.Strings(models)

	for _, model := range models {
		results := allResults[model]
		counts := map[category]int{}
		for _, r := range results {
			counts[r.Category]++
		}
		total := len(results)
		validEnum := counts[catSuccessMatch] + counts[catSuccessValid]

		fmt.Printf("\nmodel: %s (%d trials)\n", model, total)
		fmt.Printf("  valid enum value returned: %d/%d (%.1f%%)\n", validEnum, total, pct(validEnum, total))
		fmt.Printf("    of which matched expected route: %d\n", counts[catSuccessMatch])
		fmt.Printf("    of which valid but unexpected route: %d\n", counts[catSuccessValid])

		var cats []category
		for c := range counts {
			if c == catSuccessMatch || c == catSuccessValid {
				continue
			}
			cats = append(cats, c)
		}
		sort.Slice(cats, func(i, j int) bool { return cats[i] < cats[j] })
		for _, c := range cats {
			fmt.Printf("  failure [%s]: %d\n", c, counts[c])
		}
	}
}

func pct(n, total int) float64 {
	if total == 0 {
		return 0
	}
	return 100 * float64(n) / float64(total)
}
