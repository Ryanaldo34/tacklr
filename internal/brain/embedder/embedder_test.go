package embedder_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/brain/embedder"
)

// api is an embeddings API that answers each text with its length, and
// saw gets each request's authorization and body.
func api(t *testing.T, saw func(auth string, body map[string]any)) string {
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

// TestClient_embedsTextsInOrderWithItsModelKeyAndDimensions: a client
// sends its model, its dimensions and the texts with its key as a bearer
// token, and returns the API's vectors in the texts' order.
func TestClient_embedsTextsInOrderWithItsModelKeyAndDimensions(t *testing.T) {
	t.Parallel()
	// Arrange
	var auth string
	var body map[string]any
	url := api(t, func(a string, b map[string]any) { auth, body = a, b })
	c := embedder.New(nil, url+"/v1/", "sk-embed", "text-embedding-3-small", 256)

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

// TestClient_anAPIErrorFailsTheEmbedWithItsBody: an embed the API refuses
// fails with the API's answer.
func TestClient_anAPIErrorFailsTheEmbedWithItsBody(t *testing.T) {
	t.Parallel()
	// Arrange
	var auth string
	c := embedder.New(nil, api(t, func(a string, _ map[string]any) { auth = a }), "", "m", 0)

	// Act
	_, err := c.Embed(t.Context(), []string{"a"})

	// Assert
	if err == nil || !strings.Contains(err.Error(), "no such model") || auth != "" {
		t.Fatalf("embed %v with authorization %q; want the API's refusal, sent without a key", err, auth)
	}
}
