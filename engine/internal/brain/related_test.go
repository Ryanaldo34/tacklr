package brain_test

import (
	"errors"
	"maps"
	"slices"
	"testing"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/engine/internal/brain"
	"github.com/ryanaldo34/tacklr/engine/internal/brain/storetest"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// TestRelated_listsARecordsChildrenOrAPartsParentAndNearbyParts: Related lists
// a record's parts in order, counted and in pages, or a part's record and the
// parts next to it, which a filter narrows; a graph relation with no graph
// lists nothing; an unknown id is not found, and an unknown direction or a
// bad filter is invalid.
func TestRelated_listsARecordsChildrenOrAPartsParentAndNearbyParts(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := brain.NewMemoryStore()
	eng, err := brain.NewEngine(store, brain.Config{})
	if err != nil {
		t.Fatal(err)
	}
	scope := storetest.Scope(t, tenant(t))
	doc := docWithParts(t, eng, scope, "Doc", nil, "p1", "p2", "p3", "p4", "p5", "p6", "p7", "p8", "p9", "p10", "p11", "p12", "p13")
	partsTree, err := store.GetTree(ctx, scope, doc.ID, brain.PartQuery{})
	parts := partsTree.Parts
	if err != nil {
		t.Fatal(err)
	}

	children, _, childrenErr := eng.Related(ctx, scope, brain.RelatedRequest{ID: doc.ID, Limit: 13, Count: true})
	first, firstRest, firstErr := eng.Related(ctx, scope, brain.RelatedRequest{ID: doc.ID, Relations: []string{"contains"}, Limit: 3})
	rest, _, restErr := eng.Next(ctx, scope, firstRest, 10)
	around, _, aroundErr := eng.Related(ctx, scope, brain.RelatedRequest{ID: parts[0].ID})
	parentOnly, _, parentErr := eng.Related(ctx, scope, brain.RelatedRequest{ID: parts[3].ID, Filters: brain.Filter{Kind: brain.StringMatch{Eq: "Document"}}})
	byRelation, _, relationErr := eng.Related(ctx, scope, brain.RelatedRequest{ID: doc.ID, Relations: []string{"references"}})
	_, _, missing := eng.Related(ctx, scope, brain.RelatedRequest{ID: uuid.New()})
	_, _, missingByRelation := eng.Related(ctx, scope, brain.RelatedRequest{ID: uuid.New(), Relations: []string{"references"}})
	_, _, sideways := eng.Related(ctx, scope, brain.RelatedRequest{ID: doc.ID, Direction: "sideways"})
	_, _, badFilter := eng.Related(ctx, scope, brain.RelatedRequest{ID: doc.ID, Filters: storetest.Filter(t, map[string]any{"due-date": "x"})})

	got := slices.Collect(children.Results.Objects())
	if childrenErr != nil || !slices.Equal(idsOf(got), idsOf(objectsOfParts(parts))) || got[0].Relation.Type != brain.RelationChild {
		t.Errorf("children = %v %v, want the 13 parts in order, tagged child", titlesOf(got), childrenErr)
	}
	if c := children.Counts; c == nil || c.Total != 13 || !maps.Equal(c.ByRelation, map[string]int{brain.RelationChild: 13}) {
		t.Errorf("children counted = %+v, want 13 children", c)
	}
	if got := idsOf(slices.Collect(parentOnly.Results.Objects())); parentErr != nil || !slices.Equal(got, []uuid.UUID{doc.ID}) {
		t.Errorf("around a part, only Documents = %v %v, want its record", got, parentErr)
	}
	if firstErr != nil || restErr != nil || !first.More || len(slices.Collect(first.Results.Objects())) != 3 || len(slices.Collect(rest.Results.Objects())) != 10 || rest.More {
		t.Errorf("children in pages of 3 = %d then %d (more %v %v), want 3 then 10", len(slices.Collect(first.Results.Objects())), len(slices.Collect(rest.Results.Objects())), first.More, rest.More)
	}
	var tags []string
	for _, o := range slices.Collect(around.Results.Objects()) {
		tags = append(tags, o.Relation.Type)
	}
	wantTags := []string{brain.RelationParent, brain.RelationSibling, brain.RelationSibling, brain.RelationSibling, brain.RelationSibling, brain.RelationSibling}
	if aroundErr != nil || !slices.Equal(idsOf(slices.Collect(around.Results.Objects())), []uuid.UUID{doc.ID, parts[1].ID, parts[2].ID, parts[3].ID, parts[4].ID, parts[5].ID}) || !slices.Equal(tags, wantTags) {
		t.Errorf("around the first part = %v %v %v, want its parent and the 5 parts after it", titlesOf(slices.Collect(around.Results.Objects())), tags, aroundErr)
	}
	if relationErr != nil || len(byRelation.Results) != 0 {
		t.Errorf("a graph relation without a graph = %+v %v, want nothing", byRelation.Results, relationErr)
	}
	if !errors.Is(missing, brain.ErrNotFound) || !errors.Is(missingByRelation, brain.ErrNotFound) {
		t.Errorf("missing = %v, by a relation = %v, want ErrNotFound", missing, missingByRelation)
	}
	for name, err := range map[string]error{"an unknown direction": sideways, "a bad filter": badFilter} {
		if !errors.Is(err, brain.ErrInvalid) {
			t.Errorf("related with %s = %v, want ErrInvalid", name, err)
		}
	}
}

func objectsOfParts(parts []brain.Object) []knowledge.RichObject {
	out := make([]knowledge.RichObject, len(parts))
	for i, p := range parts {
		out[i] = p.Rich(false)
	}
	return out
}

// TestRelated_pagesARecordsChildrenThenItsLinks: a record's children come
// a page at a time, then the records its links reach, and the counts on
// the first page cover both.
func TestRelated_pagesARecordsChildrenThenItsLinks(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.Config{Graph: memoryGraph()})
	if err != nil {
		t.Fatal(err)
	}
	scope := storetest.Scope(t, tenant(t))
	doc := docWithParts(t, eng, scope, "Doc", nil, "p1", "p2", "p3", "p4", "p5", "p6", "p7", "p8", "p9", "p10", "p11", "p12")
	person := save(t, eng, scope, brain.Object{Kind: "Person", Title: "Sam"})
	link(t, eng, scope, doc.ID, person.ID, "about", "")

	first, rest, firstErr := eng.Related(ctx, scope, brain.RelatedRequest{ID: doc.ID, Limit: 3, Count: true})
	second, _, secondErr := eng.Next(ctx, scope, rest, 10)

	var relations []string
	for _, page := range []knowledge.Page{first, second} {
		for o := range page.Results.Objects() {
			relations = append(relations, o.Relation.Type)
		}
	}
	if firstErr != nil || secondErr != nil || !first.More || second.More || !slices.Equal(relations, append(slices.Repeat([]string{"child"}, 12), "about")) {
		t.Errorf("related in pages of 3, then 10 = %v (more %v, %v) %v %v, want the 12 children, then the link", relations, first.More, second.More, firstErr, secondErr)
	}
	if c := first.Counts; c == nil || c.Total != 13 || !maps.Equal(c.ByRelation, map[string]int{brain.RelationChild: 12, "about": 1}) {
		t.Errorf("counts = %+v, want 12 children and 1 link", c)
	}
}
