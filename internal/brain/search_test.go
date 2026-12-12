package brain_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/brain/storetest"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// docWithParts saves a Document titled title with one part per body.
func docWithParts(t *testing.T, eng *brain.Engine, scope brain.Scope, title string, props map[string]any, bodies ...string) brain.Object {
	t.Helper()
	parts := make([]brain.Object, len(bodies))
	for i, b := range bodies {
		parts[i] = brain.Object{Kind: "Chunk", Title: title + " part", Content: b}
	}
	doc, err := eng.PutTree(t.Context(), scope, brain.Object{Kind: "Document", Title: title, Properties: props}, brain.Parts(parts...))
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

// TestSearch_ranksRecordsAndTheirPartsInTheCallersTenant: a search returns the
// caller's records found by their own words, their parts' words, a filter on
// the record, a kind, an id or an exact phrase; an empty query or a bad
// filter is invalid.
func TestSearch_ranksRecordsAndTheirPartsInTheCallersTenant(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	eng, err := brain.NewEngine(brain.NewMemoryStore())
	if err != nil {
		t.Fatal(err)
	}
	scope, other := brain.Scope{Namespace: tenant(t)}, brain.Scope{Namespace: tenant(t)}
	guide := docWithParts(t, eng, scope, "OAuth guide", nil, "Implement OAuth PKCE for mobile clients with authorization code flow")
	docWithParts(t, eng, other, "Other tenant", nil, "OAuth PKCE elsewhere")
	policy := save(t, eng, scope, brain.Object{Kind: "Fact", Title: "Refund policy", Content: "refunds within 30 days"})
	open := docWithParts(t, eng, scope, "Deal A", map[string]any{"stage": "negotiation"}, "pipeline revenue forecast")
	docWithParts(t, eng, scope, "Deal B", map[string]any{"stage": "closed"}, "pipeline revenue forecast")
	search := func(req brain.SearchRequest) []knowledge.RichObject {
		page, _, err := eng.Search(ctx, scope, req)
		if err != nil {
			t.Fatal(err)
		}
		return slices.Collect(page.Results.Objects())
	}

	byPart := search(brain.SearchRequest{Query: "oauth pkce implementation"})
	byRecord := search(brain.SearchRequest{Query: "refunds"})
	filtered := search(brain.SearchRequest{Query: "pipeline revenue", Filters: storetest.Filter(t, map[string]any{"stage": "negotiation"})})
	byKind := search(brain.SearchRequest{Query: "pipeline revenue", Kind: "Fact"})
	byID := search(brain.SearchRequest{Query: policy.ID.String()})
	exact := search(brain.SearchRequest{Query: `"Refund policy"`})
	_, _, emptyErr := eng.Search(ctx, scope, brain.SearchRequest{Query: "  "})
	_, _, filterErr := eng.Search(ctx, scope, brain.SearchRequest{Query: "q", Filters: storetest.Filter(t, map[string]any{"due-date": "x"})})

	if len(byPart) != 1 || byPart[0].ID != guide.ID || len(byPart[0].Evidence) == 0 || byPart[0].Content != "" {
		t.Errorf("search by a part's words = %+v, want the guide alone, with evidence and without content", byPart)
	}
	if !slices.Equal(idsOf(byRecord), []uuid.UUID{policy.ID}) {
		t.Errorf("search a record without parts = %v, want the policy", titlesOf(byRecord))
	}
	if !slices.Equal(idsOf(filtered), []uuid.UUID{open.ID}) {
		t.Errorf("filter on the record of a matching part = %v, want Deal A", titlesOf(filtered))
	}
	if len(byKind) != 0 {
		t.Errorf("search a kind with no match = %v, want none", titlesOf(byKind))
	}
	if !slices.Equal(idsOf(byID), []uuid.UUID{policy.ID}) || len(exact) == 0 || exact[0].ID != policy.ID {
		t.Errorf("search by id = %v, exact = %v, want the policy", titlesOf(byID), titlesOf(exact))
	}
	if !errors.Is(emptyErr, brain.ErrInvalid) || !errors.Is(filterErr, brain.ErrInvalid) {
		t.Errorf("empty query %v, bad filter %v, want ErrInvalid", emptyErr, filterErr)
	}
}

// TestSearch_quotesARecordsBestPartsAroundTheQuery: a record keeps only its
// EvidenceN best parts as evidence, and each part is quoted in at most
// SnippetCap runes around the first query word, with an ellipsis on each cut
// side; a part that holds no query word is quoted from its start, and a part
// with no text has an empty quote.
func TestSearch_quotesARecordsBestPartsAroundTheQuery(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithConfig(brain.EngineConfig{EvidenceN: 2, SnippetCap: 60}))
	if err != nil {
		t.Fatal(err)
	}
	scope := brain.Scope{Namespace: tenant(t)}
	middle := strings.Repeat("é", 50) + " oauth " + strings.Repeat("y", 50)
	manual, err := eng.PutTree(ctx, scope, brain.Object{Kind: "Document", Title: "Manual"}, brain.Parts(
		brain.Object{Kind: "Chunk", Title: "setup", Content: middle},
		brain.Object{Kind: "Chunk", Title: "oauth notes", Content: strings.Repeat("z", 100)},
		brain.Object{Kind: "Chunk", Title: "oauth blank"},
		brain.Object{Kind: "Chunk", Title: "short", Content: "oauth"},
	))
	if err != nil {
		t.Fatal(err)
	}

	page, _, searchErr := eng.Search(ctx, scope, brain.SearchRequest{Query: "oauth"})
	within, _, withinErr := eng.Search(ctx, scope, brain.SearchRequest{Query: "oauth", Within: manual.ID})

	got := slices.Collect(page.Results.Objects())
	if searchErr != nil || len(got) != 1 || got[0].ID != manual.ID || len(got[0].Evidence) != 2 {
		t.Errorf("search = %+v %v, want the manual with its 2 best parts", got, searchErr)
	}
	var quotes []string
	for o := range within.Results.Objects() {
		quotes = append(quotes, o.Evidence[0].Snippet)
	}
	slices.Sort(quotes)
	want := []string{"", "oauth", strings.Repeat("z", 60) + "…", "…" + strings.Repeat("é", 39) + " oauth " + strings.Repeat("y", 14) + "…"}
	slices.Sort(want)
	if withinErr != nil || !slices.Equal(quotes, want) {
		t.Errorf("quotes within the manual = %q %v, want %q", quotes, withinErr, want)
	}
}

// TestSearch_facetsCountTheKindsAndFieldValuesOfAPage: a page counts its kinds
// and the few-valued fields of its records; under a catalog it counts only the
// kind's fields.
func TestSearch_facetsCountTheKindsAndFieldValuesOfAPage(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	open, err := brain.NewEngine(brain.NewMemoryStore())
	if err != nil {
		t.Fatal(err)
	}
	catalogStore := brain.NewMemoryStore()
	catalog, err := brain.NewEngine(catalogStore, brain.WithKinds(
		knowledge.KindSpec{Kind: "Deal", IsParent: true, Fields: []knowledge.FieldSpec{{Name: "stage", Type: knowledge.FieldTypeString}}}))
	if err != nil {
		t.Fatal(err)
	}
	scope := brain.Scope{Namespace: tenant(t)}
	for _, stage := range []string{"open", "open", "won"} {
		save(t, open, scope, brain.Object{Kind: "Deal", Title: "renewal deal", Properties: map[string]any{"stage": stage, "ref": uuid.NewString(), "owner": "ann"}})
		save(t, catalog, scope, brain.Object{Kind: "Deal", Title: "renewal deal", Properties: map[string]any{"stage": stage}})
	}
	for i := range 7 {
		save(t, open, scope, brain.Object{Kind: "Note", Title: fmt.Sprint("renewal note ", i), Properties: map[string]any{"ref": uuid.NewString(), "tags": []any{"a"}}})
	}
	if err := storetest.Put(ctx, catalogStore, brain.Object{ID: uuid.New(), Kind: "Deal", Title: "renewal deal", Namespace: scope.Namespace, Properties: map[string]any{"stage": "lost", "color": "red"}}); err != nil {
		t.Fatal(err)
	}

	openPage, _, openErr := open.Search(ctx, scope, brain.SearchRequest{Query: "renewal", Limit: 20})
	catalogPage, _, catalogErr := catalog.Search(ctx, scope, brain.SearchRequest{Query: "renewal", Kind: "Deal"})

	if openErr != nil || openPage.Facets.Kinds["Deal"] != 3 || openPage.Facets.Kinds["Note"] != 7 {
		t.Errorf("open-mode kinds = %v %v, want 3 deals and 7 notes", openPage.Facets.Kinds, openErr)
	}
	if got := openPage.Facets.Properties; got["stage"]["open"] != 2 || got["stage"]["won"] != 1 || got["owner"]["ann"] != 3 || got["ref"] != nil || got["tags"] != nil {
		t.Errorf("open-mode properties = %v, want stage and owner, and not the many-valued ref or the list", got)
	}
	if got := catalogPage.Facets.Properties; catalogErr != nil || len(got) != 1 || got["stage"]["open"] != 2 || got["stage"]["won"] != 1 || got["stage"]["lost"] != 1 {
		t.Errorf("catalog properties = %v %v, want only the kind's field", got, catalogErr)
	}
}

// TestSearch_morePagesThroughTheRestEvenAfterACheckpoint: Next pages through
// every result once, also from a rest restored from a checkpoint, and a rest
// that does not parse does not load.
func TestSearch_morePagesThroughTheRestEvenAfterACheckpoint(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	eng, err := brain.NewEngine(brain.NewMemoryStore())
	if err != nil {
		t.Fatal(err)
	}
	scope := brain.Scope{Namespace: tenant(t)}
	for i := range 5 {
		save(t, eng, scope, brain.Object{Kind: "Note", Title: fmt.Sprintf("shared retrieval note %d", i)})
	}
	first, firstRest, err := eng.Search(ctx, scope, brain.SearchRequest{Query: "shared retrieval", Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	checkpoint, err := json.Marshal(firstRest)
	if err != nil {
		t.Fatal(err)
	}
	var restored brain.Rest
	if err := json.Unmarshal(checkpoint, &restored); err != nil {
		t.Fatal(err)
	}
	second, secondRest, secondErr := eng.Next(ctx, scope, restored, 2)
	last, lastRest, lastErr := eng.Next(ctx, scope, secondRest, 10)
	var corrupt map[string]brain.Rest
	corruptErr := json.Unmarshal([]byte(`{"search":{"refs":"not a list"}}`), &corrupt)

	seen := map[uuid.UUID]bool{}
	for _, o := range slices.Concat(slices.Collect(first.Results.Objects()), slices.Collect(second.Results.Objects()), slices.Collect(last.Results.Objects())) {
		seen[o.ID] = true
	}
	if !first.More || secondErr != nil || !second.More || lastErr != nil || last.More || len(slices.Collect(last.Results.Objects())) != 1 || len(seen) != 5 {
		t.Errorf("pages of 2, 2 and the rest = %v %v %v (more %v %v %v), want all 5 once", titlesOf(slices.Collect(first.Results.Objects())), titlesOf(slices.Collect(second.Results.Objects())), titlesOf(slices.Collect(last.Results.Objects())), first.More, second.More, last.More)
	}
	if !lastRest.Empty() {
		t.Errorf("the last page's rest = %+v, want none", lastRest)
	}
	if corruptErr == nil {
		t.Error("a checkpoint whose rest does not parse loaded, want an error")
	}
}

// TestSearch_listsAKindNewestFirstAndSearchesWithinOrNearOneRecord: a search
// with only a kind lists it newest first, a search within a record or one of
// its parts returns that record's matching parts, and a search near a record
// ranks only the records linked to it (none for a record without links). A
// search with nothing to match, or a near search without a query, with
// within or over containment is invalid, and one without a graph is
// unsupported.
func TestSearch_listsAKindNewestFirstAndSearchesWithinOrNearOneRecord(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := brain.NewMemoryStore()
	eng, err := brain.NewEngine(store, brain.WithGraph(memoryGraph()))
	if err != nil {
		t.Fatal(err)
	}
	scope := brain.Scope{Namespace: tenant(t)}
	contract := docWithParts(t, eng, scope, "contract", nil, "the penalty clause applies", "payment terms", "late penalty fees")
	docWithParts(t, eng, scope, "other", nil, "penalty for another deal")
	first := save(t, eng, scope, brain.Object{Kind: "Note", Title: "first"})
	second := save(t, eng, scope, brain.Object{Kind: "Note", Title: "second penalty"})
	link(t, eng, scope, contract.ID, second.ID, "references", "")
	noGraph, err := brain.NewEngine(store)
	if err != nil {
		t.Fatal(err)
	}
	partsTree, err := store.GetTree(ctx, scope, contract.ID, brain.PartQuery{})
	parts := partsTree.Parts
	if err != nil {
		t.Fatal(err)
	}
	within := func(ref uuid.UUID) ([]string, error) {
		page, _, err := eng.Search(ctx, scope, brain.SearchRequest{Query: "penalty", Within: ref})
		var got []string
		for _, o := range slices.Collect(page.Results.Objects()) {
			got = append(got, o.Evidence[0].Snippet)
		}
		slices.Sort(got)
		return got, err
	}

	listed, listedRest, listErr := eng.Search(ctx, scope, brain.SearchRequest{Kind: "Note", Limit: 1})
	rest, _, restErr := eng.Next(ctx, scope, listedRest, 1)
	byRecord, recordErr := within(contract.ID)
	byPart, partErr := within(parts[1].ID)
	_, _, nothing := eng.Search(ctx, scope, brain.SearchRequest{})
	_, _, withinNothing := eng.Search(ctx, scope, brain.SearchRequest{Kind: "Note", Within: contract.ID})
	near := func(e *brain.Engine, req brain.SearchRequest) (knowledge.Page, error) {
		if req.Query == "" && req.Kind == "" {
			req.Query = "penalty"
		}
		page, _, err := e.Search(ctx, scope, req)
		return page, err
	}
	nearContract, nearErr := near(eng, brain.SearchRequest{Near: &brain.Near{ID: contract.ID}})
	nearFirst, nearFirstErr := near(eng, brain.SearchRequest{Near: &brain.Near{ID: first.ID}})
	_, nearNothing := near(eng, brain.SearchRequest{Kind: "Note", Near: &brain.Near{ID: contract.ID}})
	_, nearWithin := near(eng, brain.SearchRequest{Within: contract.ID, Near: &brain.Near{ID: contract.ID}})
	_, nearParts := near(eng, brain.SearchRequest{Near: &brain.Near{ID: contract.ID, Relations: []string{"contains"}}})
	_, nearNoGraph := near(noGraph, brain.SearchRequest{Near: &brain.Near{ID: contract.ID}})

	newest := func(p knowledge.Page) string {
		for o := range p.Results.Objects() {
			return o.Title
		}
		return ""
	}
	if listErr != nil || restErr != nil || !listed.More || newest(listed) != second.Title || newest(rest) != first.Title {
		t.Errorf("list Notes one per page = %v then %v (%v, %v), want second then first", titlesOf(slices.Collect(listed.Results.Objects())), titlesOf(slices.Collect(rest.Results.Objects())), listErr, restErr)
	}
	want := []string{"late penalty fees", "the penalty clause applies"}
	if recordErr != nil || partErr != nil || !slices.Equal(byRecord, want) || !slices.Equal(byPart, want) {
		t.Errorf("search within the contract = %v %v, within one of its parts = %v %v, want its two penalty parts", byRecord, recordErr, byPart, partErr)
	}
	if got := idsOf(slices.Collect(nearContract.Results.Objects())); nearErr != nil || !slices.Equal(got, []uuid.UUID{second.ID}) {
		t.Errorf("search near the contract = %v %v, want only the note it links to", got, nearErr)
	}
	if nearFirstErr != nil || len(nearFirst.Results) != 0 {
		t.Errorf("search near a record without links = %+v %v, want nothing", nearFirst.Results, nearFirstErr)
	}
	if !errors.Is(nearNoGraph, brain.ErrUnsupported) {
		t.Errorf("search near without a graph = %v, want ErrUnsupported", nearNoGraph)
	}
	for name, tc := range map[string]struct {
		err  error
		want string
	}{
		"no query, kind or filters": {nothing, "kind or filters"},
		"within with no query":      {withinNothing, "related"},
		"near with no query":        {nearNothing, "related"},
		"near and within":           {nearWithin, "not both"},
		"near over containment":     {nearParts, "graph relations"},
	} {
		if !errors.Is(tc.err, brain.ErrInvalid) || !strings.Contains(tc.err.Error(), tc.want) {
			t.Errorf("%s = %v, want ErrInvalid naming %q", name, tc.err, tc.want)
		}
	}
}

// TestSearch_theStoreDecidesGraphHitsLinkOnlyPagesAndRelationlessGraphs:
// a graph hit whose stored row no longer passes the filter is dropped, a
// page of links alone keeps its links, and a graph that indexes no relation
// still serves objects.
func TestSearch_theStoreDecidesGraphHitsLinkOnlyPagesAndRelationlessGraphs(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := brain.NewMemoryStore()
	eng, err := brain.NewEngine(store, brain.WithGraph(memoryGraph()))
	if err != nil {
		t.Fatal(err)
	}
	bare, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithGraph(brain.NewMemoryGraph(brain.MemoryGraphOptions{})))
	if err != nil {
		t.Fatal(err)
	}
	scope := brain.Scope{Namespace: tenant(t)}
	deal := save(t, eng, scope, brain.Object{Kind: "Deal", Title: "acme renewal", Properties: map[string]any{"stage": "open"}})
	person := save(t, eng, scope, brain.Object{Kind: "Person", Title: "Sam"})
	link(t, eng, scope, deal.ID, person.ID, "about", "countersigned quarterly")
	moved := deal
	moved.Properties = map[string]any{"stage": "closed"}
	if err := storetest.Put(ctx, store, moved); err != nil {
		t.Fatal(err)
	}
	save(t, bare, scope, brain.Object{Kind: "Deal", Title: "acme renewal"})

	stale, _, staleErr := eng.Search(ctx, scope, brain.SearchRequest{Query: "acme renewal", Filters: storetest.Filter(t, map[string]any{"stage": "open"})})
	closed, _, closedErr := eng.Search(ctx, scope, brain.SearchRequest{Query: "acme renewal", Filters: storetest.Filter(t, map[string]any{"stage": "closed"})})
	links, _, linksErr := eng.Search(ctx, scope, brain.SearchRequest{Query: "countersigned quarterly"})
	plain, _, plainErr := bare.Search(ctx, scope, brain.SearchRequest{Query: "acme renewal"})

	if staleErr != nil || closedErr != nil || len(stale.Results) != 0 || !slices.Equal(idsOf(slices.Collect(closed.Results.Objects())), []uuid.UUID{deal.ID}) {
		t.Errorf("stage open = %v %v, closed = %v %v, want only the stored stage to match", titlesOf(slices.Collect(stale.Results.Objects())), staleErr, titlesOf(slices.Collect(closed.Results.Objects())), closedErr)
	}
	var firstLink knowledge.LinkResult
	for l := range links.Results.Links() {
		firstLink = l
		break
	}
	if linksErr != nil || len(links.Results) != 1 || firstLink.To.ID != person.ID {
		t.Errorf("search a note = %+v %v, want the link", links.Results, linksErr)
	}
	if plainErr != nil || len(slices.Collect(plain.Results.Objects())) != 1 {
		t.Errorf("search with a relationless graph = %v %v, want the deal", titlesOf(slices.Collect(plain.Results.Objects())), plainErr)
	}
}

func titlesOf(objs []knowledge.RichObject) []string {
	out := make([]string, len(objs))
	for i, o := range objs {
		out[i] = o.Title
	}
	return out
}

func idsOf(objs []knowledge.RichObject) []uuid.UUID {
	out := make([]uuid.UUID, len(objs))
	for i, o := range objs {
		out[i] = o.ID
	}
	return out
}

// TestEval_fusedSearchLandsEachKindOfResultOnItsQuery is the ranking golden
// for the engine's reciprocal rank fusion (k=60) of the store and the graph:
// an entity record wins its kind-filtered query, a chunk's words land on its
// record with the chunk as evidence, a note's words land on the link, and a
// query that matches both a record and a note returns both near the top. A
// record ranks in two sources (the store and the graph index its text), a
// link in one, so a link leads only on words no record holds.
func TestEval_fusedSearchLandsEachKindOfResultOnItsQuery(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithGraph(memoryGraph()), brain.WithKinds(
		knowledge.KindSpec{Kind: "Deal", IsParent: true, Fields: []knowledge.FieldSpec{{Name: "stage", Type: knowledge.FieldTypeString}}},
		knowledge.KindSpec{Kind: "Fact", IsParent: true},
		knowledge.KindSpec{Kind: "Buyer", IsParent: true},
		knowledge.KindSpec{Kind: "Chunk", IsPart: true},
	))
	if err != nil {
		t.Fatal(err)
	}
	scope := brain.Scope{Namespace: tenant(t)}
	const pricing = "pricing email about Acme renewal risk and budget"
	fact := save(t, eng, scope, brain.Object{Kind: "Fact", Title: "Budget cut risk", Content: "customer signaled budget pressure on renewal"})
	buyer := save(t, eng, scope, brain.Object{Kind: "Buyer", Title: "Contoso LLC", Summary: "primary economic buyer"})
	noiseDeal := save(t, eng, scope, brain.Object{Kind: "Deal", Title: "Other Pipeline Deal", Summary: "unrelated opportunity", Properties: map[string]any{"stage": "prospect"}})
	deal, err := eng.PutTree(ctx, scope, brain.Object{Kind: "Deal", Title: "Acme Enterprise Renewal", Summary: "enterprise renewal opportunity", Properties: map[string]any{"stage": "negotiation"}},
		brain.Parts(brain.Object{Kind: "Chunk", Title: "pricing thread", Content: pricing}))
	if err != nil {
		t.Fatal(err)
	}
	noiseDoc, err := eng.PutTree(ctx, scope, brain.Object{Kind: "Deal", Title: "Noise Doc Parent", Summary: "holder for noise chunk"},
		brain.Parts(brain.Object{Kind: "Chunk", Title: "noise", Content: pricing}))
	if err != nil {
		t.Fatal(err)
	}
	link(t, eng, scope, fact.ID, deal.ID, "about", "")
	if err := eng.Link(ctx, scope, brain.LinkRequest{From: deal.ID, To: buyer.ID, Relation: "has_buyer",
		Meta: knowledge.EdgeMeta{Note: "primary economic buyer, signed off after the security review", Role: "primary"}}); err != nil {
		t.Fatal(err)
	}
	link(t, eng, scope, noiseDeal.ID, buyer.ID, "has_buyer", "")
	search := func(req brain.SearchRequest) []knowledge.Result {
		page, _, err := eng.Search(ctx, scope, req)
		if err != nil {
			t.Fatal(err)
		}
		return page.Results
	}

	entity := search(brain.SearchRequest{Query: "Acme Enterprise Renewal", Kind: "Deal"})
	chunk := search(brain.SearchRequest{Query: "pricing email Acme renewal risk budget"})
	byStage := search(brain.SearchRequest{Query: "renewal", Kind: "Deal", Filters: storetest.Filter(t, map[string]any{"stage": "negotiation"})})
	note := search(brain.SearchRequest{Query: "signed off after the security review"})
	both := search(brain.SearchRequest{Query: "economic buyer"})

	if len(entity) == 0 || entity[0].Object == nil || entity[0].Object.ID != deal.ID {
		t.Errorf("the entity query = %v, want the Acme deal first", describe(entity))
	}
	if len(chunk) == 0 || chunk[0].Object == nil || chunk[0].Object.ID != deal.ID || len(chunk[0].Object.Evidence) == 0 ||
		!slices.Contains(describe(chunk[:min(3, len(chunk))]), noiseDoc.Title) {
		t.Errorf("the chunk query = %v, want the deal first with the chunk as evidence, and the noise record in the top 3", describe(chunk))
	}
	if len(byStage) != 1 || byStage[0].Object.ID != deal.ID {
		t.Errorf("the filtered query = %v, want the negotiating deal alone", describe(byStage))
	}
	if len(note) == 0 || note[0].Link == nil || note[0].Link.From.ID != deal.ID || note[0].Link.To.ID != buyer.ID || note[0].Link.Meta.Role != "primary" {
		t.Errorf("the note query = %v, want the deal→buyer link first, with its meta", describe(note))
	}
	if top := describe(both[:min(3, len(both))]); !slices.Contains(top, buyer.Title) || !slices.Contains(top, "has_buyer") {
		t.Errorf("the record-and-note query = %v, want the buyer and the link in the top 3", describe(both))
	}
}

// describe names each result: an object by its title, a link by its relation.
func describe(results []knowledge.Result) []string {
	out := make([]string, len(results))
	for i, r := range results {
		if r.Link != nil {
			out[i] = r.Link.Relation
		} else {
			out[i] = r.Object.Title
		}
	}
	return out
}
