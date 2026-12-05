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

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/brain/graphtest"
	"github.com/ryanaldo34/tacklr/brain/helixgraph"
	"github.com/ryanaldo34/tacklr/internal/faultproxy"
	"github.com/ryanaldo34/tacklr/internal/helixtest"
)

// TestHelixGraph_contract: Helix meets the graph contract every brain graph
// must meet.
func TestHelixGraph_contract(t *testing.T) {
	t.Parallel()
	base := helixtest.Start(t)
	g := helixtest.Open(t, base, nil)
	graphtest.Run(t, func(t *testing.T, emb brain.Embedder) brain.Graph {
		if emb == nil {
			return g
		}
		return helixtest.Open(t, base, func(o *helixgraph.Options) { o.Embedding = brain.Embedding{Embedder: emb} })
	})
}

// TestOpen_failsUntilHelixHasBuiltEveryIndex: Open fails on a bad index
// receipt, a failed or malformed build status, or a stopped build; it tries
// again through a reset connection, a gateway error, a conflict and a
// running build until every index is active, and gives up when ctx ends.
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

	errs := map[string]error{}
	for name, rules := range map[string][]faultproxy.Rule{
		"a bad receipt":      {answer(create, http.StatusOK, `{"text":{"kind":"unknown"}}`)},
		"a failed status":    {accepted, answer(status, http.StatusInternalServerError, "")},
		"a malformed status": {accepted, answer(status, http.StatusOK, `{"op":{}}`)},
		"a blocked build":    {accepted, answer(status, http.StatusOK, build("blocked"))},
	} {
		p.Set(rules...)
		_, errs[name] = helixgraph.Open(ctx, p.client, helixtest.Options())
	}
	p.Set(
		once(faultproxy.Rule{Match: query(create), Fault: faultproxy.Reset()}),
		once(answer(create, http.StatusBadGateway, "")),
		once(answer(create, http.StatusConflict, "")),
		accepted,
		once(answer(status, http.StatusOK, build("running"))),
		answer(status, http.StatusOK, build("succeeded")),
	)
	_, retried := helixgraph.Open(ctx, p.client, helixtest.Options())
	p.Set(accepted, answer(status, http.StatusOK, build("running")))
	short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	_, building := helixgraph.Open(short, p.client, helixtest.Options())
	cancel()

	for name, err := range errs {
		if err == nil {
			t.Errorf("open with %s succeeded, want an error", name)
		}
	}
	if retried != nil {
		t.Errorf("open through a reset, a gateway error, a conflict and a running build = %v, want it active", retried)
	}
	if !errors.Is(building, context.DeadlineExceeded) {
		t.Errorf("open while a build keeps running = %v, want the deadline", building)
	}
}

// TestEngine_aFailingHelixLeavesTheStoreTheSourceOfTruth: a graph write that
// fails after the store commit is still audited and leaves the row; related
// falls back to containment; graph reads, a malformed answer, and the next
// page of a walk report the failure, and an engine without a graph cannot
// continue a walk.
func TestEngine_aFailingHelixLeavesTheStoreTheSourceOfTruth(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	helixProxy := newHelixProxy(t)
	g, err := helixgraph.Open(ctx, helixProxy.client, helixtest.Options())
	if err != nil {
		t.Fatal(err)
	}
	store := brain.NewMemoryStore()
	var mu sync.Mutex
	audited := map[uuid.UUID]bool{}
	eng, err := brain.NewEngine(store, brain.WithGraph(g),
		brain.WithAudit(func(ctx context.Context, ev brain.AuditEvent) error {
			mu.Lock()
			defer mu.Unlock()
			for _, id := range ev.ObjectIDs {
				audited[id] = audited[id] || ev.Op == brain.AuditPut
			}
			return ctx.Err()
		}))
	if err != nil {
		t.Fatal(err)
	}
	scope := brain.Scope{Namespace: brain.Namespace{{Name: "org", Value: uuid.NewString()}}}
	doc, err := eng.PutTree(ctx, scope, brain.Object{Kind: "Document", Title: "doc"}, brain.Parts(brain.Object{Kind: "Chunk", Content: "part"}))
	if err != nil {
		t.Fatal(err)
	}
	other, err := eng.Save(ctx, scope, brain.Object{Kind: "Document", Title: "other"})
	if err != nil {
		t.Fatal(err)
	}
	third, err := eng.Save(ctx, scope, brain.Object{Kind: "Document", Title: "third"})
	if err != nil {
		t.Fatal(err)
	}
	for _, to := range []uuid.UUID{other.ID, third.ID} {
		if err := eng.Link(ctx, scope, brain.LinkRequest{From: doc.ID, To: to, Relation: "references"}); err != nil {
			t.Fatal(err)
		}
	}
	bare, err := brain.NewEngine(store)
	if err != nil {
		t.Fatal(err)
	}
	walked, walkedErr := eng.Related(ctx, scope, brain.RelatedRequest{ID: doc.ID, Relations: []string{"references"}, Limit: 1})
	_, bareErr := bare.Next(ctx, scope, walked.Rest, 1)
	near := brain.SearchRequest{Query: "doc", Near: &brain.Near{ID: doc.ID}}
	helixProxy.failWith("brain_neighborhood", `{"page1_rows":"x"}`)
	_, malformedWalk := eng.Related(ctx, scope, brain.RelatedRequest{ID: doc.ID, Relations: []string{"references"}})
	helixProxy.failWith("brain_reach", `{"ids1":"x"}`)
	_, malformedReach := eng.Search(ctx, scope, near)
	helixProxy.Clear()

	helixProxy.fail("*", http.StatusBadRequest, "")
	_, saveErr := eng.Save(ctx, scope, brain.Object{Kind: "Document", Title: "written"})
	_, treeErr := eng.PutTree(ctx, scope, doc, nil)
	removeErr := eng.SoftDelete(ctx, scope, other.ID)
	children, childrenErr := eng.Related(ctx, scope, brain.RelatedRequest{ID: doc.ID, Count: true})
	found, foundErr := eng.Search(ctx, scope, brain.SearchRequest{Query: "written"})
	failed := map[string]error{
		"link":   eng.Link(ctx, scope, brain.LinkRequest{From: other.ID, To: doc.ID, Relation: "references"}),
		"unlink": eng.Link(ctx, scope, brain.LinkRequest{From: doc.ID, To: other.ID, Relation: "references", Remove: true}),
	}
	_, failed["related by a relation"] = eng.Related(ctx, scope, brain.RelatedRequest{ID: doc.ID, Relations: []string{"references"}})
	_, failed["the next page of a walk"] = eng.Next(ctx, scope, walked.Rest, 1)
	_, failed["search near"] = eng.Search(ctx, scope, near)
	failed["a malformed walk"], failed["a malformed reach"] = malformedWalk, malformedReach
	helixProxy.hang("brain_put_object")
	short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	_, hungErr := eng.Save(short, scope, brain.Object{Kind: "Document", Title: "hung"})
	cancel()
	helixProxy.fail("*", http.StatusBadRequest, "")
	hung, _ := eng.Search(ctx, scope, brain.SearchRequest{Query: "hung"})
	_, otherErr := eng.Open(ctx, scope, other.ID)
	kidsTree, _ := store.GetTree(ctx, scope, doc.ID, 0)
	kids := kidsTree.Parts
	eraseErr := eng.Erase(ctx, scope)
	_, keptErr := eng.Open(ctx, scope, doc.ID)
	helixProxy.Clear()
	retryErr := eng.Erase(ctx, scope)
	_, erasedErr := eng.Open(ctx, scope, doc.ID)
	left, leftErr := eng.Search(ctx, scope, brain.SearchRequest{Query: "doc"})

	for name, err := range map[string]error{"save": saveErr, "put tree": treeErr, "hung save": hungErr} {
		if !errors.Is(err, brain.ErrGraphPut) {
			t.Errorf("%s on a failing graph = %v, want ErrGraphPut", name, err)
		}
	}
	if !errors.Is(hungErr, context.DeadlineExceeded) {
		t.Errorf("save whose graph write outlives the caller = %v, want the deadline", hungErr)
	}
	for name, p := range map[string]brain.Page{"written": found, "hung": hung} {
		for o := range p.Results.Objects() {
			if !audited[o.ID] {
				t.Errorf("the %s record's committed save on a failing graph was not audited", name)
			}
		}
	}
	if foundErr != nil || titles(found) != "written" || titles(hung) != "hung" || len(kids) != 0 {
		t.Errorf("search on a failing graph = %q %v and %q, parts %v, want the store's written and hung records, and no parts", titles(found), foundErr, titles(hung), kids)
	}
	if !errors.Is(removeErr, brain.ErrGraphRemove) || otherErr != nil {
		t.Errorf("soft delete on a failing graph = %v, then open = %v, want ErrGraphRemove and the row kept", removeErr, otherErr)
	}
	if !errors.Is(eraseErr, brain.ErrGraphRemove) || keptErr != nil {
		t.Errorf("erase on a failing graph = %v, then open = %v, want ErrGraphRemove and the rows kept", eraseErr, keptErr)
	}
	if retryErr != nil || !errors.Is(erasedErr, brain.ErrNotFound) || leftErr != nil || len(left.Results) != 0 {
		t.Errorf("erase again once the graph is back = %v, open %v, search %+v %v, want everything gone from store and graph", retryErr, erasedErr, left.Results, leftErr)
	}
	if walkedErr != nil || !walked.More || !errors.Is(bareErr, brain.ErrUnsupported) {
		t.Errorf("a walk of two in pages of one = more %v %v, continued without a graph = %v, want more, then ErrUnsupported", walked.More, walkedErr, bareErr)
	}
	if childrenErr != nil || len(children.Results) != 0 {
		t.Errorf("related on a failing graph = %+v %v, want the children only (none left)", children.Results, childrenErr)
	}
	for name, err := range failed {
		if err == nil {
			t.Errorf("%s on a failing graph succeeded, want an error", name)
		}
	}
}

// titles joins the titles of a page's objects.
func titles(p brain.Page) string {
	var out []string
	for _, r := range p.Results {
		if r.Object != nil {
			out = append(out, r.Object.Title)
		}
	}
	return strings.Join(out, ",")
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

func (p helixProxy) fail(name string, status int, body string) { p.Set(answer(name, status, body)) }

func (p helixProxy) failWith(name, body string) { p.fail(name, http.StatusOK, body) }

func (p helixProxy) hang(name string) {
	p.Set(faultproxy.Rule{Match: query(name), Fault: faultproxy.Hang()})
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
	opts := helixtest.Options()
	opts.MaxOverfetch = 1
	opts.Embedding = brain.Embedding{Embedder: graphtest.Embedder{}}
	g, err := helixgraph.Open(ctx, client, opts)
	if err != nil {
		t.Fatal(err)
	}
	word := "w" + strings.ReplaceAll(uuid.NewString(), "-", "")
	put := func(ns brain.Namespace, marker string, readers ...string) uuid.UUID {
		id := uuid.New()
		if err := g.Put(ctx, brain.Indexed{Object: brain.Object{ID: id, Kind: "Document", Namespace: ns, Readers: readers}, Text: word + " " + marker}); err != nil {
			t.Fatal(err)
		}
		return id
	}
	link := func(ns brain.Namespace, from, to uuid.UUID, marker string) {
		if err := g.Link(ctx, brain.GraphEdge{Namespace: ns, From: from, To: to, RelationType: graphtest.EdgeSearchLabel, Meta: brain.EdgeMeta{Note: word + " " + marker}}); err != nil {
			t.Fatal(err)
		}
	}
	// Two hidden nodes are more than MaxOverfetch, and match the query best.
	nodes := brain.Namespace{{Name: "org", Value: uuid.NewString()}}
	open := put(nodes, "vecb")
	put(nodes, "veca", "legal")
	put(nodes, "veca", "legal")
	// One hidden node, but two of its edges are more than MaxOverfetch.
	edges := brain.Namespace{{Name: "org", Value: uuid.NewString()}}
	a, b, secret := put(edges, ""), put(edges, ""), put(edges, "", "legal")
	link(edges, a, secret, "veca")
	link(edges, b, secret, "veca")
	link(edges, a, b, "vecb")

	objects, objErr := g.FindObjects(ctx, brain.Scope{Namespace: nodes}, brain.ObjectSearch{Query: word + " veca", Limit: 1})
	found, edgeErr := g.FindLinks(ctx, brain.Scope{Namespace: edges}, brain.LinkSearch{RelationType: graphtest.EdgeSearchLabel, Query: word + " veca", Limit: 1})

	if objErr != nil || len(objects) != 1 || objects[0].ID != open {
		t.Errorf("object search past the overfetch = %+v %v, want the readable node", objects, objErr)
	}
	if edgeErr != nil || len(found) != 1 || found[0].FromID != a || found[0].ToID != b {
		t.Errorf("edge search past the overfetch = %+v %v, want a→b", found, edgeErr)
	}
}
