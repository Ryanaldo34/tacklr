package brain_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/brain"
)

var errGraphDown = errors.New("graph down")

// downGraph is a host's graph database that fails every call while down.
type downGraph struct {
	*brain.MemoryGraph
	down atomic.Bool
}

func (g *downGraph) fail() error {
	if g.down.Load() {
		return errGraphDown
	}
	return nil
}

func (g *downGraph) Put(ctx context.Context, obj brain.Indexed) error {
	if err := g.fail(); err != nil {
		return err
	}
	return g.MemoryGraph.Put(ctx, obj)
}

func (g *downGraph) Remove(ctx context.Context, id uuid.UUID) error {
	if err := g.fail(); err != nil {
		return err
	}
	return g.MemoryGraph.Remove(ctx, id)
}

func (g *downGraph) Erase(ctx context.Context, scope brain.Scope) error {
	if err := g.fail(); err != nil {
		return err
	}
	return g.MemoryGraph.Erase(ctx, scope)
}

func (g *downGraph) Link(ctx context.Context, e brain.GraphEdge) error {
	if err := g.fail(); err != nil {
		return err
	}
	return g.MemoryGraph.Link(ctx, e)
}

func (g *downGraph) Unlink(ctx context.Context, from, to uuid.UUID, rel string) error {
	if err := g.fail(); err != nil {
		return err
	}
	return g.MemoryGraph.Unlink(ctx, from, to, rel)
}

func (g *downGraph) FindObjects(ctx context.Context, scope brain.Scope, q brain.ObjectSearch) ([]brain.ScoredID, error) {
	if err := g.fail(); err != nil {
		return nil, err
	}
	return g.MemoryGraph.FindObjects(ctx, scope, q)
}

func (g *downGraph) Neighborhood(ctx context.Context, scope brain.Scope, q brain.NeighborhoodQuery) (brain.NeighborPage, error) {
	if err := g.fail(); err != nil {
		return brain.NeighborPage{}, err
	}
	return g.MemoryGraph.Neighborhood(ctx, scope, q)
}

func (g *downGraph) Reach(ctx context.Context, scope brain.Scope, w brain.Walk) (brain.Reached, error) {
	if err := g.fail(); err != nil {
		return brain.Reached{}, err
	}
	return g.MemoryGraph.Reach(ctx, scope, w)
}

// TestEngine_aGraphThatIsDownLeavesTheStoreTheSourceOfTruth: a graph write
// that fails after the store commit is ErrGraphPut, and the row is kept
// and audited; a removal or erase the graph fails is ErrGraphRemove and
// keeps the rows, and an erase again once the graph is back finishes it;
// search and children fall back to the store, the graph's own reads
// fail, and an engine without a graph cannot continue a walk.
func TestEngine_aGraphThatIsDownLeavesTheStoreTheSourceOfTruth(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	graph := &downGraph{MemoryGraph: memoryGraph()}
	store := brain.NewMemoryStore()
	var mu sync.Mutex
	audited := map[uuid.UUID]bool{}
	eng, err := brain.NewEngine(store, brain.WithGraph(graph), brain.WithAudit(func(_ context.Context, ev brain.AuditEvent) error {
		mu.Lock()
		defer mu.Unlock()
		for _, id := range ev.ObjectIDs {
			audited[id] = audited[id] || ev.Op == brain.AuditPut
		}
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	bare, err := brain.NewEngine(store)
	if err != nil {
		t.Fatal(err)
	}
	scope := brain.Scope{Namespace: tenant(t)}
	doc, err := eng.PutTree(ctx, scope, brain.Object{Kind: "Document", Title: "doc"}, brain.Parts(brain.Object{Kind: "Chunk", Content: "part"}))
	if err != nil {
		t.Fatal(err)
	}
	other := save(t, eng, scope, brain.Object{Kind: "Document", Title: "other"})
	third := save(t, eng, scope, brain.Object{Kind: "Document", Title: "third"})
	link(t, eng, scope, doc.ID, other.ID, "about", "")
	link(t, eng, scope, doc.ID, third.ID, "about", "")
	walked, walkedRest, walkedErr := eng.Related(ctx, scope, brain.RelatedRequest{ID: doc.ID, Relations: []string{"about"}, Limit: 1})
	_, _, bareErr := bare.Next(ctx, scope, walkedRest, 1)
	graph.down.Store(true)

	children, _, childrenErr := eng.Related(ctx, scope, brain.RelatedRequest{ID: doc.ID, Count: true})
	_, saveErr := eng.Save(ctx, scope, brain.Object{Kind: "Document", Title: "written"})
	_, treeErr := eng.PutTree(ctx, scope, doc, nil)
	removeErr := eng.SoftDelete(ctx, scope, other.ID)
	_, otherErr := eng.Open(ctx, scope, other.ID)
	found, _, foundErr := eng.Search(ctx, scope, brain.SearchRequest{Query: "written"})
	failed := map[string]error{
		"link":   eng.Link(ctx, scope, brain.LinkRequest{From: other.ID, To: doc.ID, Relation: "about"}),
		"unlink": eng.Link(ctx, scope, brain.LinkRequest{From: doc.ID, To: other.ID, Relation: "about", Remove: true}),
	}
	_, _, failed["related by a relation"] = eng.Related(ctx, scope, brain.RelatedRequest{ID: doc.ID, Relations: []string{"about"}})
	_, _, failed["the next page of a walk"] = eng.Next(ctx, scope, walkedRest, 1)
	_, _, failed["search near"] = eng.Search(ctx, scope, brain.SearchRequest{Query: "doc", Near: &brain.Near{ID: doc.ID}})
	eraseErr := eng.Erase(ctx, scope)
	_, keptErr := eng.Open(ctx, scope, doc.ID)
	graph.down.Store(false)
	retryErr := eng.Erase(ctx, scope)
	_, erasedErr := eng.Open(ctx, scope, doc.ID)

	if !errors.Is(saveErr, brain.ErrGraphPut) || !errors.Is(treeErr, brain.ErrGraphPut) {
		t.Errorf("save and put tree on a graph that is down = %v and %v, want ErrGraphPut", saveErr, treeErr)
	}
	if foundErr != nil || len(found.Results) != 1 || found.Results[0].Object.Title != "written" || !audited[found.Results[0].Object.ID] {
		t.Errorf("search on a graph that is down = %+v %v, want the store's audited written record", found.Results, foundErr)
	}
	if !errors.Is(removeErr, brain.ErrGraphRemove) || otherErr != nil {
		t.Errorf("soft delete on a graph that is down = %v, then open = %v, want ErrGraphRemove and the row kept", removeErr, otherErr)
	}
	if childrenErr != nil || len(children.Results) != 1 {
		t.Errorf("children on a graph that is down = %+v %v, want the store's one part", children.Results, childrenErr)
	}
	if !errors.Is(eraseErr, brain.ErrGraphRemove) || keptErr != nil || retryErr != nil || !errors.Is(erasedErr, brain.ErrNotFound) {
		t.Errorf("erase on a graph that is down = %v (open %v), again once it is back = %v (open %v), want ErrGraphRemove and the rows kept, then everything gone", eraseErr, keptErr, retryErr, erasedErr)
	}
	if walkedErr != nil || !walked.More || !errors.Is(bareErr, brain.ErrUnsupported) {
		t.Errorf("a walk of two in pages of one = more %v %v, continued without a graph = %v, want more, then ErrUnsupported", walked.More, walkedErr, bareErr)
	}
	for name, err := range failed {
		if !errors.Is(err, errGraphDown) {
			t.Errorf("%s on a graph that is down = %v, want its failure", name, err)
		}
	}
}
