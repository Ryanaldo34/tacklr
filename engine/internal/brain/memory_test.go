package brain_test

import (
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/brain"
	"github.com/ryanaldo34/tacklr/engine/internal/brain/storetest"
)

// embeddingStore is an empty memory store that embeds with e.
func embeddingStore(e brain.Embedding) *brain.MemoryStore {
	s := brain.NewMemoryStore()
	s.Embedding = e
	return s
}

// TestMemoryStore_contract: MemoryStore meets the store contract every brain
// store must meet.
func TestMemoryStore_contract(t *testing.T) {
	t.Parallel()
	storetest.Run(t, func(_ *testing.T, emb brain.Embedder) brain.Store {
		return embeddingStore(brain.Embedding{Embedder: emb})
	})
}
