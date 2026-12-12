//go:build integration

package helixgraph_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	helix "github.com/helixdb/helix-db/sdks/go"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/brain/helixgraph"
	"github.com/ryanaldo34/tacklr/internal/brain/storetest"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// TestHelixGraph_contract: Helix meets the graph contract every brain graph
// must meet.
func TestHelixGraph_contract(t *testing.T) {
	t.Parallel()
	base := startHelix(t)
	g := open(t, base, nil)
	storetest.RunGraph(t, func(t *testing.T, emb brain.Embedder) brain.Graph {
		if emb == nil {
			return g
		}
		return open(t, base, func(o *helixgraph.Options) { o.Embedding = brain.Embedding{Embedder: emb} })
	})
}

// newHelixProxy is a proxy in front of a Helix of the test's own.
func newHelixProxy(t *testing.T) helixProxy {
	t.Helper()
	return proxyTo(t, startHelix(t))
}

// open opens a graph over the Helix at url with options as change sets
// them; a nil change keeps them.
func open(t *testing.T, url string, change func(*helixgraph.Options)) *helixgraph.Graph {
	t.Helper()
	client, err := helix.NewClient(url)
	if err != nil {
		t.Fatal(err)
	}
	opts := options()
	if change != nil {
		change(&opts)
	}
	g, err := helixgraph.Open(t.Context(), client, opts)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

// TestGraph_searchPastMaxOverfetchRanksOnlyReadableElements: when more hidden
// nodes or edges than MaxOverfetch rank first, a search still returns the
// readable node or edge.
func TestGraph_searchPastMaxOverfetchRanksOnlyReadableElements(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	client, err := helix.NewClient(startHelix(t))
	if err != nil {
		t.Fatal(err)
	}
	opts := options()
	opts.MaxOverfetch = 1
	opts.Embedding = brain.Embedding{Embedder: &storetest.Embedder{}}
	g, err := helixgraph.Open(ctx, client, opts)
	if err != nil {
		t.Fatal(err)
	}
	word := "w" + strings.ReplaceAll(uuid.NewString(), "-", "")
	put := func(ns knowledge.Namespace, marker string, readers ...string) uuid.UUID {
		id := uuid.New()
		if err := g.Put(ctx, brain.Indexed{Object: brain.Object{ID: id, Kind: "Document", Namespace: ns, Readers: readers}, Text: word + " " + marker}); err != nil {
			t.Fatal(err)
		}
		return id
	}
	link := func(ns knowledge.Namespace, from, to uuid.UUID, marker string) {
		if err := g.Link(ctx, brain.GraphEdge{Namespace: ns, From: from, To: to, RelationType: storetest.EdgeSearchLabel, Meta: knowledge.EdgeMeta{Note: word + " " + marker}}); err != nil {
			t.Fatal(err)
		}
	}
	nodes := knowledge.Namespace{{Name: "org", Value: uuid.NewString()}}
	open := put(nodes, "vecb")
	put(nodes, "veca", "legal")
	put(nodes, "veca", "legal")
	edges := knowledge.Namespace{{Name: "org", Value: uuid.NewString()}}
	a, b, secret := put(edges, ""), put(edges, ""), put(edges, "", "legal")
	link(edges, a, secret, "veca")
	link(edges, b, secret, "veca")
	link(edges, a, b, "vecb")

	objects, objErr := g.FindObjects(ctx, brain.Scope{Namespace: nodes}, brain.ObjectSearch{Query: word + " veca", Limit: 1})
	found, edgeErr := g.FindLinks(ctx, brain.Scope{Namespace: edges}, brain.LinkSearch{RelationType: storetest.EdgeSearchLabel, Query: word + " veca", Limit: 1})

	if objErr != nil || len(objects) != 1 || objects[0].ID != open {
		t.Errorf("object search past the overfetch = %+v %v, want the readable node", objects, objErr)
	}
	if edgeErr != nil || len(found) != 1 || found[0].FromID != a || found[0].ToID != b {
		t.Errorf("edge search past the overfetch = %+v %v, want a→b", found, edgeErr)
	}
}

// TestEngine_aGraphThatIsDownLeavesTheStoreTheSourceOfTruth: while Helix
// fails every request, a graph write after the store commit is
// ErrGraphPut and the row is kept and audited; a removal or an erase is
// ErrGraphRemove and keeps the rows, and an erase again once Helix is back
// finishes it; search and children fall back to the store, the graph's own
// reads fail, and an engine without a graph cannot continue a walk.
func TestEngine_aGraphThatIsDownLeavesTheStoreTheSourceOfTruth(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	p := newHelixProxy(t)
	graph, err := helixgraph.Open(ctx, p.client, options())
	if err != nil {
		t.Fatal(err)
	}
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
	scope := brain.Scope{Namespace: knowledge.Namespace{{Name: "org", Value: uuid.NewString()}}}
	doc, err := eng.PutTree(ctx, scope, brain.Object{Kind: "Document", Title: "doc"}, brain.Parts(brain.Object{Kind: "Chunk", Content: "part"}))
	if err != nil {
		t.Fatal(err)
	}
	var others []brain.Object
	for _, title := range []string{"other", "third"} {
		obj, err := eng.Save(ctx, scope, brain.Object{Kind: "Document", Title: title})
		if err != nil {
			t.Fatal(err)
		}
		if err := eng.Link(ctx, scope, brain.LinkRequest{From: doc.ID, To: obj.ID, Relation: "about"}); err != nil {
			t.Fatal(err)
		}
		others = append(others, obj)
	}
	other := others[0]
	walked, walkedRest, walkedErr := eng.Related(ctx, scope, brain.RelatedRequest{ID: doc.ID, Relations: []string{"about"}, Limit: 1})
	_, _, bareErr := bare.Next(ctx, scope, walkedRest, 1)
	p.Set(answer("*", http.StatusServiceUnavailable, ""))

	children, _, childrenErr := eng.Related(ctx, scope, brain.RelatedRequest{ID: doc.ID, Count: true})
	_, saveErr := eng.Save(ctx, scope, brain.Object{Kind: "Document", Title: "written"})
	_, treeErr := eng.PutTree(ctx, scope, doc, brain.Parts())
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
	p.Set()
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
		if _, ok := errors.AsType[*helix.HelixError](err); !ok {
			t.Errorf("%s on a graph that is down = %v, want Helix's failure", name, err)
		}
	}
}

// helixImage is the Helix server the live tests run against.
const helixImage = "ghcr.io/helixdb/helixdb:v0.0.12"

// startHelix runs a Helix server of t's own, removed when t ends, and
// returns its base URL.
func startHelix(t testing.TB) string {
	t.Helper()
	ctx := context.Background()
	ctr, err := testcontainers.Run(ctx, helixImage,
		testcontainers.WithExposedPorts("8080/tcp"),
		testcontainers.WithWaitStrategy(wait.ForHTTP("/readyz").WithPort("8080/tcp").WithStartupTimeout(2*time.Minute)),
	)
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatalf("helix container: %v", err)
	}
	url, err := ctr.PortEndpoint(ctx, "8080/tcp", "http")
	if err != nil {
		t.Fatalf("helix container: %v", err)
	}
	return url
}
