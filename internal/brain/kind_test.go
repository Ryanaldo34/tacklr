package brain_test

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/brain/storetest"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// TestPersistKinds_rejectsInvalidFields: a kind with no name, or a field
// that is not a property key, reserved, of an unknown type, repeated, or an
// enum on a non-string, is rejected with the reason.
func TestPersistKinds_rejectsInvalidFields(t *testing.T) {
	t.Parallel()
	doc := func(fields ...knowledge.FieldSpec) knowledge.KindSpec {
		return knowledge.KindSpec{Kind: "Document", Fields: fields}
	}
	cases := []struct {
		name string
		spec knowledge.KindSpec
		want string
	}{
		{"empty kind", knowledge.KindSpec{}, "kind is required"},
		{"invalid property key", doc(knowledge.FieldSpec{Name: "bad-key!", Type: knowledge.FieldTypeString}), "not a valid property key"},
		{"reserved name", doc(knowledge.FieldSpec{Name: "content", Type: knowledge.FieldTypeString}), "reserved"},
		{"unknown type", doc(knowledge.FieldSpec{Name: "stage"}), "unknown type"},
		{"duplicate field", doc(knowledge.FieldSpec{Name: "stage", Type: knowledge.FieldTypeString}, knowledge.FieldSpec{Name: "stage", Type: knowledge.FieldTypeNumber}), "duplicate"},
		{"enum on number", doc(knowledge.FieldSpec{Name: "stage", Type: knowledge.FieldTypeNumber, Enum: []string{"1"}}), "enum is only valid on string"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := brain.PersistKinds(t.Context(), brain.NewMemoryStore(), tc.spec)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want containing %q", err, tc.want)
			}
		})
	}
}

// TestFilterPlan_catalogRules: under a catalog, a filter is valid
// only when it names registered kinds and fields of the right type; each case
// is one return path.
func TestFilterPlan_catalogRules(t *testing.T) {
	t.Parallel()
	store := brain.NewMemoryStore()
	eng, err := brain.NewEngine(store, brain.WithKinds(
		knowledge.KindSpec{
			Kind: "Document", IsParent: true,
			Fields: []knowledge.FieldSpec{
				{Name: "stage", Type: knowledge.FieldTypeString},
				{Name: "amount", Type: knowledge.FieldTypeNumber},
				{Name: "signed", Type: knowledge.FieldTypeBoolean},
				{Name: "due", Type: knowledge.FieldTypeDateTime},
			},
		},
		knowledge.KindSpec{
			Kind: "Deal", IsParent: true,
			Fields: []knowledge.FieldSpec{{Name: "amount", Type: knowledge.FieldTypeNumber}},
		},
	))
	if err != nil {
		t.Fatal(err)
	}
	cat := eng.Kinds()

	cases := []struct {
		name    string
		filters brain.Filter
		wantErr string
	}{
		{"property requires kind", storetest.Filter(t, map[string]any{"stage": "open"}), "filter \"stage\" needs a kind; kinds: Deal, Document"},
		{"unregistered kind", storetest.Filter(t, map[string]any{"kind": "Orphan"}), "unknown kind \"Orphan\"; kinds: Deal, Document"},
		{"unknown property", storetest.Filter(t, map[string]any{"kind": "Document", "unknown": "x"}), "unknown filter \"unknown\" for Document; filterable: amount, due, signed, stage"},
		{"wrong type", storetest.Filter(t, map[string]any{"kind": "Document", "stage": 1}), "want string"},
		{"a number field given text", storetest.Filter(t, map[string]any{"kind": "Document", "amount": "many"}), "want number"},
		{"a boolean field given text", storetest.Filter(t, map[string]any{"kind": "Document", "signed": "yes"}), "want boolean"},
		{"a boolean field given a list", storetest.Filter(t, map[string]any{"kind": "Document", "signed": []any{true}}), "list values"},
		{"a datetime field given a number", storetest.Filter(t, map[string]any{"kind": "Document", "due": 5}), "want datetime"},
		{"a list item of the wrong type", storetest.Filter(t, map[string]any{"kind": "Document", "stage": []any{"open", 2}}), "want string, got int"},
		{"valid datetime and boolean", storetest.Filter(t, map[string]any{"kind": "Document", "due": "2026-01-02", "signed": true}), ""},
		{"kind list intersection", storetest.Filter(t, map[string]any{"kind": []any{"Document", "Deal"}, "stage": "open"}), "unknown filter \"stage\" for Deal; filterable: amount"},
		{"valid single kind", storetest.Filter(t, map[string]any{"kind": "Document", "stage": "open"}), ""},
		{"valid list filter", storetest.Filter(t, map[string]any{"kind": "Document", "stage": []any{"open", "closed"}}), ""},
		{"valid shared field on one kind", storetest.Filter(t, map[string]any{"kind": "Deal", "amount": 42}), ""},
		{"valid multi-kind shared field", storetest.Filter(t, map[string]any{"kind": []any{"Document", "Deal"}, "amount": 1.5}), ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := tc.filters.Plan(cat)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if !errors.Is(err, brain.ErrInvalid) || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("got %v, want ErrInvalid containing %q", err, tc.wantErr)
			}
		})
	}
}

// TestSearch_catalogRestrictsKinds: under a catalog, a search returns
// exactly the registered record whose part matches, not the record of an
// unregistered kind with the same words.
func TestSearch_catalogRestrictsKinds(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := brain.NewMemoryStore()
	scope := brain.Scope{Namespace: tenant(t)}
	docID, orphanID := uuid.New(), uuid.New()
	for _, obj := range []brain.Object{
		{ID: docID, Kind: "Document", Title: "Deal memo"},
		{ID: uuid.New(), Kind: "Chunk", Content: "negotiation terms", ParentID: &docID, Position: new(1)},
		{ID: orphanID, Kind: "OrphanKind", Title: "orphan parent"},
		{ID: uuid.New(), Kind: "OrphanKind", Content: "negotiation terms", ParentID: &orphanID, Position: new(1)},
	} {
		obj.Namespace = scope.Namespace
		if err := storetest.Put(ctx, store, obj); err != nil {
			t.Fatal(err)
		}
	}
	eng, err := brain.NewEngine(store, brain.WithKinds(
		knowledge.KindSpec{Kind: "Document", IsParent: true},
		knowledge.KindSpec{Kind: "Chunk", IsPart: true},
	))
	if err != nil {
		t.Fatal(err)
	}

	page, _, searchErr := eng.Search(ctx, scope, brain.SearchRequest{Query: "negotiation"})

	if got := slices.Collect(page.Results.Objects()); searchErr != nil || !slices.Equal(idsOf(got), []uuid.UUID{docID}) {
		t.Errorf("search under a catalog = %v %v, want the Document alone, through its Chunk", titlesOf(got), searchErr)
	}
}

// TestPersistKinds_storesValidKindsForTheNextEngine: PersistKinds upserts
// valid kinds, so an engine built from Store.ListKinds serves
// the latest of each, and refuses a batch with an invalid or a repeated
// kind, writing none of it.
func TestPersistKinds_storesValidKindsForTheNextEngine(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := brain.NewMemoryStore()
	v1 := knowledge.KindSpec{Kind: "Document", IsParent: true, Description: "docs v1"}
	v2 := knowledge.KindSpec{Kind: "Document", IsParent: true, Description: "docs v2", Fields: []knowledge.FieldSpec{{Name: "stage", Type: knowledge.FieldTypeString}}}
	chunk := knowledge.KindSpec{Kind: "Chunk", IsPart: true}

	firstErr := brain.PersistKinds(ctx, store, v1, chunk)
	secondErr := brain.PersistKinds(ctx, store, v2)
	invalidErr := brain.PersistKinds(ctx, store, knowledge.KindSpec{Kind: "Note"}, knowledge.KindSpec{})
	repeatedErr := brain.PersistKinds(ctx, store, knowledge.KindSpec{Kind: "Note"}, knowledge.KindSpec{Kind: "Note"})
	stored, listErr := store.ListKinds(ctx)
	eng, engErr := brain.NewEngine(store, brain.WithKinds(stored...))

	if err := errors.Join(firstErr, secondErr, listErr, engErr); err != nil {
		t.Fatal(err)
	}
	if invalidErr == nil || !strings.Contains(repeatedErr.Error(), "duplicate kind") {
		t.Errorf("persist an invalid kind = %v, a repeated one = %v, want both refused", invalidErr, repeatedErr)
	}
	doc := eng.Kinds()["Document"]
	if !slices.Equal(eng.Kinds().RecordKinds(), []string{"Document"}) || doc.Description != "docs v2" || len(doc.Fields) != 1 {
		t.Errorf("kinds from the store = %+v, want Chunk and Document v2 with its stage field", eng.Kinds())
	}
}
