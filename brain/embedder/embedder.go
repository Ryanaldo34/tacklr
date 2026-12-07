// Package embedder is a client of an OpenAI-compatible embeddings API
// (POST {endpoint}/embeddings), the brain.Embedder an engine builds from an
// agent host's registration. It links no vendor SDK.
package embedder

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"strings"

	"github.com/ryanaldo34/tacklr/internal/rest"
)

// Client embeds texts with one model of one embeddings API.
type Client struct {
	api        rest.Client
	model      string
	dimensions int
}

// New is a client of the embeddings API at endpoint (its base URL, such as
// https://api.openai.com/v1) with apiKey (empty: none), whose vectors from
// model have dimensions values (zero: the model's own size, and the
// request names none). A nil client is http.DefaultClient's settings.
func New(client *http.Client, endpoint, apiKey, model string, dimensions int) *Client {
	header := http.Header{"Accept": {"application/json"}}
	if apiKey != "" {
		header.Set("Authorization", "Bearer "+apiKey)
	}
	return &Client{
		api: rest.Client{
			Base:   strings.TrimRight(endpoint, "/") + "/",
			HTTP:   cmp.Or(client, http.DefaultClient),
			Header: header,
			MapError: func(e *rest.Error) error {
				return fmt.Errorf("embeddings: %w: %s", e, strings.TrimSpace(string(e.Body)))
			},
		},
		model:      model,
		dimensions: dimensions,
	}
}

// Model is the embedding model's name.
func (c *Client) Model() string { return c.model }

// request is the body of an embeddings request.
type request struct {
	Model      string   `json:"model"`
	Input      []string `json:"input"`
	Dimensions int      `json:"dimensions,omitempty"`
}

// response is the part of an embeddings answer the client reads: the
// vectors, in the order of the texts.
type response struct {
	Data []struct {
		Embedding []float32 `json:"embedding"`
	} `json:"data"`
}

// Embed returns the API's vectors of texts, in order. It fails with the
// API's error.
func (c *Client) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	var out response
	if err := c.api.Call(ctx, http.MethodPost, "embeddings", nil, request{Model: c.model, Input: texts, Dimensions: c.dimensions}, &out); err != nil {
		return nil, err
	}
	vecs := make([][]float32, len(out.Data))
	for i, d := range out.Data {
		vecs[i] = d.Embedding
	}
	return vecs, nil
}
