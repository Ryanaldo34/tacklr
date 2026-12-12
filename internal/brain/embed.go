package brain

import (
	"cmp"
	"context"
	"fmt"
	"iter"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/internal/rest"
)

// Embedder turns text into vectors for a backend's semantic channel. Each
// backend that embeds owns its Embedder.
type Embedder interface {
	// Embed returns one vector per text, in order.
	Embed(ctx context.Context, texts []string) ([][]float32, error)
	// Model names the model and version (for example
	// "text-embedding-3-small"). Backends store it with every vector and
	// compare only vectors from the same model.
	Model() string
}

// Embedding is how a backend embeds: its Embedder and how many texts it
// sends at once. A nil Embedder embeds nothing, so the backend ranks text
// alone. Zero BatchSize is 128 and zero Concurrency is 2.
type Embedding struct {
	Embedder    Embedder
	BatchSize   int
	Concurrency int
}

// Enabled reports whether e has an Embedder.
func (e Embedding) Enabled() bool { return e.Embedder != nil }

// Model is the Embedder's model, or "" without one.
func (e Embedding) Model() string {
	if e.Embedder == nil {
		return ""
	}
	return e.Embedder.Model()
}

// Embed returns one vector per text, cloned so the Embedder cannot change
// stored vectors later. Without an Embedder it returns nil.
func (e Embedding) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	if e.Embedder == nil || len(texts) == 0 {
		return nil, nil
	}
	vecs, err := e.Embedder.Embed(ctx, texts)
	if err != nil {
		return nil, err
	}
	if len(vecs) != len(texts) {
		return nil, fmt.Errorf("embedder returned %d vectors for %d texts", len(vecs), len(texts))
	}
	for i, v := range vecs {
		vecs[i] = slices.Clone(v)
	}
	return vecs, nil
}

// Index returns in's object with the embedding of its text (none without an
// Embedder or a text), ready to store.
func (e Embedding) Index(ctx context.Context, in Indexed) (Object, error) {
	obj := in.Object
	vec, err := e.EmbedOne(ctx, in.Text)
	if err != nil {
		return Object{}, fmt.Errorf("brain: embed object: %w", err)
	}
	obj.Embedding, obj.EmbeddingModel = vec, ""
	if vec != nil {
		obj.EmbeddingModel = e.Model()
	}
	return obj, nil
}

// EmbedOne embeds text, or returns nil without an Embedder or text.
func (e Embedding) EmbedOne(ctx context.Context, text string) ([]float32, error) {
	if text == "" {
		return nil, nil
	}
	vecs, err := e.Embed(ctx, []string{text})
	if err != nil || vecs == nil {
		return nil, err
	}
	return vecs[0], nil
}

// EmbedQuery embeds a search query. A query that does not embed is logged
// and returns nil: the backend ranks it by its words alone.
func (e Embedding) EmbedQuery(ctx context.Context, query string) []float32 {
	vec, err := e.EmbedOne(ctx, query)
	if err != nil {
		slog.WarnContext(ctx, "query embed failed; searching text only", "error", err)
	}
	return vec
}

// TreePart is one part of a tree write as EmbedBatches hands it to a
// backend. A Reused part is live already: only its ID, ParentID, Namespace,
// Readers, Position and Properties are set. A new part is the whole object,
// with its embedding when the backend embeds.
type TreePart struct {
	Object Object
	Reused bool
}

// EmbedBatches is the tree-write pipeline a backend can use for
// Store.PutTree. It reads parts in order, keeps a part that reuse reports
// live as a reference, embeds the new parts' Text in batches of BatchSize
// with at most Concurrency batches at once, and passes each batch to stage
// as it finishes. Memory therefore holds a few batches, whatever the number
// of parts. It returns how many parts it read. The first error (from parts,
// embedding or stage) cancels the batches in flight and is returned once
// they stop.
func (e Embedding) EmbedBatches(ctx context.Context, parts iter.Seq2[Indexed, error], reuse func(uuid.UUID) bool, stage func(context.Context, []TreePart) error) (int, error) {
	size, slots := cmp.Or(e.BatchSize, 128), make(chan struct{}, cmp.Or(e.Concurrency, 2))
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var wg sync.WaitGroup
	flush := func(batch []TreePart, texts []string) {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			if ctx.Err() != nil {
				return
			}
			if err := e.embedBatch(ctx, batch, texts); err != nil {
				cancel(fmt.Errorf("brain: embed parts: %w", err))
				return
			}
			if err := stage(ctx, batch); err != nil {
				cancel(err)
			}
		})
	}
	var batch []TreePart
	var texts []string
	n := 0
	for p, err := range parts {
		if err != nil {
			cancel(err)
			break
		}
		if ctx.Err() != nil {
			break
		}
		n++
		if reuse(p.ID) {
			batch = append(batch, TreePart{Reused: true, Object: Object{
				ID: p.ID, ParentID: p.ParentID, Namespace: p.Namespace, Readers: p.Readers,
				Position: p.Position, Properties: p.Properties,
			}})
			texts = append(texts, "")
		} else {
			batch = append(batch, TreePart{Object: p.Object})
			texts = append(texts, p.Text)
		}
		if len(batch) == size {
			flush(batch, texts)
			batch, texts = nil, nil
		}
	}
	if len(batch) > 0 && ctx.Err() == nil {
		flush(batch, texts)
	}
	wg.Wait()
	return n, context.Cause(ctx)
}

// embedBatch embeds the batch's new parts in one Embed call. texts[i] is
// part i's text; empty means the part is reused or has no text.
func (e Embedding) embedBatch(ctx context.Context, batch []TreePart, texts []string) error {
	var idx []int
	var in []string
	for i, t := range texts {
		if t != "" && e.Embedder != nil {
			idx = append(idx, i)
			in = append(in, t)
		}
	}
	vecs, err := e.Embed(ctx, in)
	if err != nil {
		return err
	}
	for j, i := range idx {
		batch[i].Object.Embedding, batch[i].Object.EmbeddingModel = vecs[j], e.Embedder.Model()
	}
	return nil
}

// APIEmbedder is the Embedder of one model of an OpenAI-compatible
// embeddings API (POST {endpoint}/embeddings), the one an engine builds
// from an agent host's registration. It links no vendor SDK.
type APIEmbedder struct {
	api        rest.Client
	model      string
	dimensions int
}

// NewAPIEmbedder is the embedder of the embeddings API at endpoint (its
// base URL, such as https://api.openai.com/v1) with apiKey (empty: none),
// whose vectors from model have dimensions values (zero: the model's own
// size, and the request names none). A nil client is http.DefaultClient's settings.
func NewAPIEmbedder(client *http.Client, endpoint, apiKey, model string, dimensions int) *APIEmbedder {
	header := http.Header{"Accept": {"application/json"}}
	if apiKey != "" {
		header.Set("Authorization", "Bearer "+apiKey)
	}
	return &APIEmbedder{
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
func (c *APIEmbedder) Model() string { return c.model }

// embedRequest is the body of an embeddings embedRequest.
type embedRequest struct {
	Model      string   `json:"model"`
	Input      []string `json:"input"`
	Dimensions int      `json:"dimensions,omitempty"`
}

// embedResponse is the part of an embeddings answer the client reads: the
// vectors, in the order of the texts.
type embedResponse struct {
	Data []struct {
		Embedding []float32 `json:"embedding"`
	} `json:"data"`
}

// Embed returns the API's vectors of texts, in order. It fails with the
// API's error.
func (c *APIEmbedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	var out embedResponse
	if err := c.api.Call(ctx, http.MethodPost, "embeddings", nil, embedRequest{Model: c.model, Input: texts, Dimensions: c.dimensions}, &out); err != nil {
		return nil, err
	}
	vecs := make([][]float32, len(out.Data))
	for i, d := range out.Data {
		vecs[i] = d.Embedding
	}
	return vecs, nil
}
