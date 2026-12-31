package brain_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/engine/internal/brain"
	"github.com/ryanaldo34/tacklr/engine/internal/brain/storetest"
)

// embeddingsAPI is an embeddings API that answers each text with its
// length, and saw gets each request's authorization and body.
func embeddingsAPI(t *testing.T, saw func(auth string, body map[string]any)) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		saw(r.Header.Get("Authorization"), body)
		if r.URL.Path != "/v1/embeddings" {
			http.Error(w, `{"error":"no such model"}`, http.StatusNotFound)
			return
		}
		var data []map[string]any
		for _, text := range body["input"].([]any) {
			data = append(data, map[string]any{"embedding": []float32{float32(len(text.(string)))}})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// TestAPIEmbedder_embedsTextsInOrderWithItsModelKeyAndDimensions: a client
// sends its model, its dimensions and the texts with its key as a bearer
// token, and returns the API's vectors in the texts' order.
func TestAPIEmbedder_embedsTextsInOrderWithItsModelKeyAndDimensions(t *testing.T) {
	t.Parallel()
	// Arrange
	var auth string
	var body map[string]any
	url := embeddingsAPI(t, func(a string, b map[string]any) { auth, body = a, b })
	c := brain.NewAPIEmbedder(nil, url+"/v1/", "sk-embed", "text-embedding-3-small", 256)

	// Act
	vecs, err := c.Embed(t.Context(), []string{"a", "abc"})

	// Assert
	if err != nil || !reflect.DeepEqual(vecs, [][]float32{{1}, {3}}) {
		t.Fatalf("vectors %v, %v; want one per text in order", vecs, err)
	}
	if auth != "Bearer sk-embed" || body["model"] != "text-embedding-3-small" || body["dimensions"] != float64(256) || c.Model() != "text-embedding-3-small" {
		t.Fatalf("authorization %q, body %v, model %q; want the key, the model and the dimensions", auth, body, c.Model())
	}
}

// TestAPIEmbedder_anAPIErrorFailsTheEmbedWithItsBody: an embed the API refuses
// fails with the API's answer.
func TestAPIEmbedder_anAPIErrorFailsTheEmbedWithItsBody(t *testing.T) {
	t.Parallel()
	// Arrange
	var auth string
	c := brain.NewAPIEmbedder(nil, embeddingsAPI(t, func(a string, _ map[string]any) { auth = a }), "", "m", 0)

	// Act
	_, err := c.Embed(t.Context(), []string{"a"})

	// Assert
	if err == nil || !strings.Contains(err.Error(), "no such model") || auth != "" {
		t.Fatalf("embed %v with authorization %q; want the API's refusal, sent without a key", err, auth)
	}
}

// embedFunc is the host's embedding provider, the lowest-level client of a
// store. Tacklr ships no embedder, so a test gives fn the provider's answer.
type embedFunc func(ctx context.Context, texts []string) ([][]float32, error)

func (f embedFunc) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	return f(ctx, texts)
}

func (embedFunc) Model() string { return "test-model" }

// repeatVector returns n copies of v, one per embedded text.
func repeatVector(v []float32, n int) [][]float32 {
	out := make([][]float32, n)
	for i := range out {
		out[i] = v
	}
	return out
}

// TestEngine_aWriteCancelledWhileEmbeddingStoresNothing: when the caller's
// context ends after the first embed, a session save and a tree write return
// Canceled and leave nothing to find.
func TestEngine_aWriteCancelledWhileEmbeddingStoresNothing(t *testing.T) {
	t.Parallel()
	scope := storetest.Scope(t, storetest.Namespace(t, "org", "a"))
	scope.SessionID = "s1"
	msgs := []brain.SessionMessage{{ID: uuid.New(), Role: "user", SearchText: "one"}, {ID: uuid.New(), Role: "user", SearchText: "two"}, {ID: uuid.New(), Role: "user", SearchText: "three"}}
	parts := []brain.Object{{Kind: "Chunk", Content: "one"}, {Kind: "Chunk", Content: "two"}, {Kind: "Chunk", Content: "three"}}
	run := func(write func(context.Context, *brain.Engine) error) (int, error) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		emb := embedFunc(func(_ context.Context, texts []string) ([][]float32, error) {
			cancel()
			return repeatVector([]float32{1, 0}, len(texts)), nil
		})
		eng, err := brain.NewEngine(embeddingStore(brain.Embedding{Embedder: emb, BatchSize: 1}), brain.Config{})
		if err != nil {
			t.Fatal(err)
		}
		err = write(ctx, eng)
		page, _, searchErr := eng.Search(t.Context(), scope, brain.SearchRequest{Query: "one two three"})
		if searchErr != nil {
			t.Fatal(searchErr)
		}
		return len(page.Results), err
	}

	saved, saveErr := run(func(ctx context.Context, eng *brain.Engine) error {
		return eng.SaveSessionMessages(ctx, scope, "s1", uuid.New(), msgs)
	})
	stored, treeErr := run(func(ctx context.Context, eng *brain.Engine) error {
		_, err := eng.PutTree(ctx, scope, brain.Object{Kind: "Document", Title: "doc"}, brain.Parts(parts...))
		return err
	})

	if !errors.Is(saveErr, context.Canceled) || saved != 0 {
		t.Errorf("session save = %v leaving %d results, want Canceled and none", saveErr, saved)
	}
	if !errors.Is(treeErr, context.Canceled) || stored != 0 {
		t.Errorf("put tree = %v leaving %d results, want Canceled and none", treeErr, stored)
	}
}
