package brain_test

import (
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/brain"
	"github.com/ryanaldo34/tacklr/engine/internal/brain/storetest"
)

// memoryGraph is an empty graph that ranks the edge notes of the relations
// these tests search.
func memoryGraph() *brain.MemoryGraph {
	return brain.NewMemoryGraph(brain.MemoryGraphOptions{EdgeRelations: []string{"about", "has_buyer"}})
}

// TestMemoryGraph_contract: MemoryGraph meets the graph contract every brain
// graph must meet.
func TestMemoryGraph_contract(t *testing.T) {
	t.Parallel()
	storetest.RunGraph(t, func(_ *testing.T, emb brain.Embedder) brain.Graph {
		return brain.NewMemoryGraph(brain.MemoryGraphOptions{
			Embedding:     brain.Embedding{Embedder: emb},
			EdgeRelations: []string{storetest.EdgeSearchLabel, storetest.OtherEdgeSearchLabel},
		})
	})
}
