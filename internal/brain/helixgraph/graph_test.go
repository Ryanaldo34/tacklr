package helixgraph_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	helix "github.com/helixdb/helix-db/sdks/go"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/brain/helixgraph"
	"github.com/ryanaldo34/tacklr/internal/brain/storetest"
	"github.com/ryanaldo34/tacklr/internal/faultproxy"
	"github.com/ryanaldo34/tacklr/internal/helixtest"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// TestHelixGraph_contract: Helix meets the graph contract every brain graph
// must meet.
func TestHelixGraph_contract(t *testing.T) {
	t.Parallel()
	base := helixtest.Start(t)
	g := open(t, base, nil)
	storetest.RunGraph(t, func(t *testing.T, emb brain.Embedder) brain.Graph {
		if emb == nil {
			return g
		}
		return open(t, base, func(o *helixgraph.Options) { o.Embedding = brain.Embedding{Embedder: emb} })
	})
}

// TestOpen_failsUntilHelixHasBuiltEveryIndex: Open fails on a bad index
// receipt, a refused or malformed build status, or a stopped build; it
// tries again through a reset connection, a gateway error, a conflict and
// a running build until every index is active, and gives up when ctx ends.
func TestOpen_failsUntilHelixHasBuiltEveryIndex(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "{}") }))
	t.Cleanup(backend.Close)
	p := proxyTo(t, backend.URL)
	create, status := "brain_create_indexes", "brain_index_operation"
	op := uuid.NewString()
	accepted := answer(create, http.StatusOK, `{"text":{"kind":"accepted","operation_id":"`+op+`","index_id":"1","generation":"1"},`+
		`"tenant":{"kind":"existing_operation","operation_id":"`+op+`"},"object_id":{"kind":"already_active","index_id":"2","generation":"1"}}`)
	build := func(state string) string {
		return `{"op":{"status":"` + state + `","blocker_code":"invalid_source_data","operation_id":"` + op + `","index_id":"1","generation":"1","operation_kind":"build","family":"text","stage":"scan","attempt":1,"progress":{"entities":"0","input_bytes":"0","output_operations":"0","output_bytes":"0"}}}`
	}
	once := func(r faultproxy.Rule) faultproxy.Rule { r.Once = true; return r }
	opts := options()

	errs := map[string]error{}
	for name, rules := range map[string][]faultproxy.Rule{
		"a bad receipt":      {answer(create, http.StatusOK, `{"text":{"kind":"unknown"}}`)},
		"a refused status":   {accepted, answer(status, http.StatusBadRequest, "")},
		"a malformed status": {accepted, answer(status, http.StatusOK, `{"op":{}}`)},
		"a blocked build":    {accepted, answer(status, http.StatusOK, build("blocked"))},
	} {
		p.Set(rules...)
		_, errs[name] = helixgraph.Open(ctx, p.client, opts)
	}
	p.Set(
		once(faultproxy.Rule{Match: query(create), Fault: faultproxy.Reset()}),
		once(answer(create, http.StatusBadGateway, "")),
		once(answer(create, http.StatusConflict, "")),
		accepted,
		once(answer(status, http.StatusOK, build("running"))),
		answer(status, http.StatusOK, build("succeeded")),
	)
	_, retried := helixgraph.Open(ctx, p.client, opts)
	p.Set(accepted, answer(status, http.StatusOK, build("running")))
	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	_, building := helixgraph.Open(short, p.client, opts)

	for name, err := range errs {
		if err == nil {
			t.Errorf("open with %s succeeded, want an error", name)
		}
	}
	if retried != nil {
		t.Errorf("open through a reset, a gateway error, a conflict and a running build = %v, want it active", retried)
	}
	if !errors.Is(building, context.DeadlineExceeded) {
		t.Errorf("open while a build keeps running = %v, want the context's end", building)
	}
}

// TestGraph_failsEachCallOnAFailedOrMalformedAnswer: an answer Helix
// refuses, or one that does not decode, fails the call.
func TestGraph_failsEachCallOnAFailedOrMalformedAnswer(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	p := newHelixProxy(t)
	g, err := helixgraph.Open(ctx, p.client, options())
	if err != nil {
		t.Fatal(err)
	}
	scope := brain.Scope{Namespace: knowledge.Namespace{{Name: "org", Value: uuid.NewString()}}}
	id := uuid.New()
	walk := brain.Walk{ObjectID: id, Direction: brain.DirectionBoth, MaxHops: 1, FrontierK: 10}

	p.Set(answer("brain_neighborhood", http.StatusOK, `{"page1_rows":"x"}`))
	_, malformedWalk := g.Neighborhood(ctx, scope, brain.NeighborhoodQuery{Walk: walk, Limit: 10})
	p.Set(answer("brain_reach", http.StatusOK, `{"ids1":"x"}`))
	_, malformedReach := g.Reach(ctx, scope, walk)
	p.Set(answer("*", http.StatusBadRequest, ""))
	failed := map[string]error{
		"put":    g.Put(ctx, brain.Indexed{Object: brain.Object{ID: id, Kind: "Document", Namespace: scope.Namespace}, Text: "x"}),
		"remove": g.Remove(ctx, id),
		"erase":  g.Erase(ctx, scope),
		"link":   g.Link(ctx, brain.GraphEdge{Namespace: scope.Namespace, From: id, To: id, RelationType: storetest.EdgeSearchLabel}),
		"unlink": g.Unlink(ctx, id, id, storetest.EdgeSearchLabel),
	}
	_, failed["find objects"] = g.FindObjects(ctx, scope, brain.ObjectSearch{Query: "x", Limit: 1})
	_, failed["find links"] = g.FindLinks(ctx, scope, brain.LinkSearch{Query: "x", Limit: 1})
	_, failed["neighborhood"] = g.Neighborhood(ctx, scope, brain.NeighborhoodQuery{Walk: walk, Limit: 10})
	_, failed["reach"] = g.Reach(ctx, scope, walk)
	failed["a malformed walk"], failed["a malformed reach"] = malformedWalk, malformedReach

	for name, err := range failed {
		if err == nil {
			t.Errorf("%s on a failing Helix succeeded, want an error", name)
		}
	}
}

// helixProxy is a fault proxy in front of a Helix, and a client that goes
// through it.
type helixProxy struct {
	*faultproxy.Proxy
	client *helix.Client
}

// newHelixProxy is a proxy in front of a Helix of the test's own.
func newHelixProxy(t *testing.T) helixProxy {
	t.Helper()
	return proxyTo(t, helixtest.Start(t))
}

func proxyTo(t *testing.T, base string) helixProxy {
	t.Helper()
	target, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	p := faultproxy.Start(t, target)
	client, err := helix.NewClient(p.URL())
	if err != nil {
		t.Fatal(err)
	}
	return helixProxy{Proxy: p, client: client}
}

// query matches the requests for the Helix query name, or every request for
// "*".
func query(name string) func(*http.Request) bool {
	return func(r *http.Request) bool {
		var req struct {
			QueryName string `json:"query_name"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		return name == "*" || req.QueryName == name
	}
}

// answer answers the requests for the query with status and body.
func answer(name string, status int, body string) faultproxy.Rule {
	return faultproxy.Rule{Match: query(name), Fault: faultproxy.Answer(status, body)}
}

// options are the graph's options: vector indexes of storetest.Dimension
// and an edge index on each relation the contract searches. A nil change
// keeps them; change can add an Embedding.
func options() helixgraph.Options {
	return helixgraph.Options{
		Dimension:     storetest.Dimension,
		EdgeRelations: []string{storetest.EdgeSearchLabel, storetest.OtherEdgeSearchLabel},
	}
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
	client, err := helix.NewClient(helixtest.Start(t))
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
