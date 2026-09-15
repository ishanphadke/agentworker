package models

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
)

// embeddingsPath is the one endpoint an embeddings call is sent to,
// under whatever base URL a client was given.
const embeddingsPath = "/embeddings"

// Embedder is the embeddings side of the provider layer: one call to POST
// /v1/embeddings on the same OpenAI-compatible surface Runner speaks,
// existing for the memory layer's archival index
// (internal/memory/README.md). It is a separate type from Runner because
// Runner is an engine backend for model nodes, while embeddings are
// called directly by whoever needs a vector, not through the graph.
//
// Model names resolve through Aliases exactly as the chat path resolves
// n.Model.Model, so the embed alias internal/memory/README.md describes is
// one entry in the same table rather than something each caller maps.
//
// APIKey works exactly as Runner.APIKey does, and is a field of its own
// rather than shared with a Runner because the two are separate clients
// with separate base URLs: an installation embedding locally while
// chatting with a cloud provider gives each the credential its own
// endpoint wants, and giving neither is the local default.
type Embedder struct {
	// BaseURL is the OpenAI-compatible server's base, without a trailing
	// /embeddings. Empty defaults to DefaultBaseURL.
	BaseURL string

	// HTTPClient sends the request. Nil defaults to a client bounded by
	// DefaultRequestTimeout.
	HTTPClient *http.Client

	// Aliases maps the names callers use to the models this machine runs,
	// the same table Runner reads (see Aliases). Nil sends every name as
	// written.
	Aliases Aliases

	// APIKey is the credential this client sends as its Authorization
	// header. The zero value sends no header. See Credential.
	APIKey Credential

	// MaxResponseBytes bounds one response body. Unset (<= 0) defaults to
	// DefaultMaxResponseBytes, whose doc comment sizes itself on a batch
	// of embeddings because that is the larger of the two answers this
	// package reads.
	MaxResponseBytes int64
}

// NewEmbedder returns an Embedder pointed at baseURL, or DefaultBaseURL
// when baseURL is empty.
func NewEmbedder(baseURL string) *Embedder {
	return &Embedder{BaseURL: baseURL}
}

func (e *Embedder) baseURL() string {
	if e.BaseURL == "" {
		return DefaultBaseURL
	}
	return e.BaseURL
}

func (e *Embedder) maxResponseBytes() int64 {
	if e.MaxResponseBytes <= 0 {
		return DefaultMaxResponseBytes
	}
	return e.MaxResponseBytes
}

func (e *Embedder) httpClient() *http.Client {
	if e.HTTPClient == nil {
		return defaultHTTPClient
	}
	return e.HTTPClient
}

// EmbedResult is one embeddings call's answer: the vectors, in input
// order, plus the identity that produced them.
//
// Model and Dimension are explicit rather than left for the caller to
// derive from a vector, because internal/memory/README.md makes them part
// of the archival index's identity: changing either invalidates every
// stored vector and forces a re-index rather than a config edit. The
// memory layer enforces that using what this carries.
type EmbedResult struct {
	// Model is the name the server reports having embedded with, or the
	// name that was sent when the server leaves its model field empty:
	// the concrete model, never the alias it was asked for by. The index
	// identity should follow what actually produced the vectors, and an
	// alias can be repointed while the vectors it produced cannot.
	Model string

	// Dimension is the length every vector in Vectors shares.
	Dimension int

	// Vectors holds one embedding per input, in input order.
	Vectors [][]float32
}

// embeddingsRequest is the subset of the OpenAI embeddings request body
// this package needs. Input carries either one string or a []string, the
// two shapes the API accepts.
type embeddingsRequest struct {
	Model string `json:"model"`
	Input any    `json:"input"`
}

// embeddingsResponse is the subset of the OpenAI embeddings response body
// this package reads.
type embeddingsResponse struct {
	Data []struct {
		Index     int       `json:"index"`
		Embedding []float32 `json:"embedding"`
	} `json:"data"`
	Model string `json:"model"`
	Error *struct {
		Message string `json:"message"`
		Type    string `json:"type"`
	} `json:"error"`
}

// Embed embeds one text, sent as a bare string input.
func (e *Embedder) Embed(ctx context.Context, model, text string) (EmbedResult, error) {
	if text == "" {
		return EmbedResult{}, fmt.Errorf("models: embeddings: input is empty")
	}
	return e.embed(ctx, model, text, 1)
}

// EmbedBatch embeds texts in one call, returning vectors in input order.
//
// An empty element is rejected here rather than sent: servers disagree on
// whether to error or to answer anyway, and a vector of nothing stored in
// an index is a far quieter failure than this one.
func (e *Embedder) EmbedBatch(ctx context.Context, model string, texts []string) (EmbedResult, error) {
	if len(texts) == 0 {
		return EmbedResult{}, fmt.Errorf("models: embeddings: no inputs")
	}
	for i, text := range texts {
		if text == "" {
			return EmbedResult{}, fmt.Errorf("models: embeddings: input %d is empty", i)
		}
	}
	return e.embed(ctx, model, texts, len(texts))
}

// embed is one HTTP round trip, the embeddings counterpart of Runner.send.
// There is no repair loop to hand a bad body to: every failure here is
// protocol-level and returns immediately.
func (e *Embedder) embed(ctx context.Context, model string, input any, count int) (EmbedResult, error) {
	model, _ = e.Aliases.Resolve(model)
	body, err := json.Marshal(embeddingsRequest{Model: model, Input: input})
	if err != nil {
		return EmbedResult{}, fmt.Errorf("models: embeddings: encoding request: %w", err)
	}

	url := strings.TrimRight(e.baseURL(), "/") + embeddingsPath
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return EmbedResult{}, fmt.Errorf("models: embeddings: building request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	e.APIKey.authorize(httpReq)

	resp, err := e.httpClient().Do(httpReq)
	if err != nil {
		return EmbedResult{}, fmt.Errorf("models: embeddings: sending request: %w", scrubURL(err))
	}
	defer resp.Body.Close()

	respBody, err := readCapped(resp.Body, e.maxResponseBytes(), embeddingsPath)
	if err != nil {
		return EmbedResult{}, fmt.Errorf("models: embeddings: reading response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return EmbedResult{}, fmt.Errorf("models: embeddings: server returned status %d: %s", resp.StatusCode, string(respBody))
	}

	var envelope embeddingsResponse
	if err := json.Unmarshal(respBody, &envelope); err != nil {
		return EmbedResult{}, fmt.Errorf("models: embeddings: decoding response envelope: %w", err)
	}

	vectors, err := envelope.vectors(count)
	if err != nil {
		return EmbedResult{}, fmt.Errorf("models: embeddings: %w", err)
	}

	reported := envelope.Model
	if reported == "" {
		reported = model
	}
	return EmbedResult{Model: reported, Dimension: len(vectors[0]), Vectors: vectors}, nil
}

// vectors pulls count embeddings out of an envelope, placed by their
// declared index rather than their position, or explains why the envelope
// is unusable.
func (r embeddingsResponse) vectors(count int) ([][]float32, error) {
	if r.Error != nil {
		return nil, fmt.Errorf("server returned an error (%s): %s", r.Error.Type, r.Error.Message)
	}
	if len(r.Data) != count {
		return nil, fmt.Errorf("response has %d embeddings for %d inputs", len(r.Data), count)
	}

	out := make([][]float32, count)
	for _, d := range r.Data {
		if d.Index < 0 || d.Index >= count {
			return nil, fmt.Errorf("response embedding index %d is out of range for %d inputs", d.Index, count)
		}
		if out[d.Index] != nil {
			return nil, fmt.Errorf("response repeats embedding index %d", d.Index)
		}
		if len(d.Embedding) == 0 {
			return nil, fmt.Errorf("response embedding %d is empty", d.Index)
		}
		out[d.Index] = d.Embedding
	}
	for _, v := range out[1:] {
		if len(v) != len(out[0]) {
			return nil, fmt.Errorf("response embeddings disagree on dimension: %d and %d", len(out[0]), len(v))
		}
	}
	return out, nil
}
