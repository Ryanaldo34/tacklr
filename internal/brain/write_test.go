package brain_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/brain/storetest"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// TestPut_catalogEnforced: under a catalog, Save rejects an object that breaks
// its kind (each case is one return path), and saves a record and its part
// that keep it. Examples do not close a field the way an enum does.
func TestPut_catalogEnforced(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.Config{Kinds: []knowledge.KindSpec{
		{
			Kind: "Document", IsParent: true,
			Fields: []knowledge.FieldSpec{
				{Name: "stage", Type: knowledge.FieldTypeString, Required: true},
				{Name: "amount", Type: knowledge.FieldTypeNumber},
				{Name: "when", Type: knowledge.FieldTypeDateTime},
				{Name: "tier", Type: knowledge.FieldTypeString, Enum: []string{"gold", "silver"}},
				{Name: "note", Type: knowledge.FieldTypeString, Examples: []string{"hello"}},
			},
		},
		{Kind: "Chunk", IsPart: true},
	}})
	if err != nil {
		t.Fatal(err)
	}
	ns := storetest.Namespace(t, "id", uuid.NewString())
	scope := brain.Scope{Namespace: ns}
	pid := uuid.New()

	cases := []struct {
		name    string
		obj     brain.Object
		wantErr string
	}{
		{"unknown kind", brain.Object{Kind: "Orphan"}, "not registered"},
		{"missing required", brain.Object{Kind: "Document"}, "required property"},
		{"unknown property", brain.Object{Kind: "Document", Properties: map[string]any{"stage": "open", "nope": 1}}, "not defined"},
		{"wrong type", brain.Object{Kind: "Document", Properties: map[string]any{"stage": 3}}, "want string"},
		{"parent with parent_id", brain.Object{Kind: "Document", ParentID: &pid, Properties: map[string]any{"stage": "open"}}, "must not have parent_id"},
		{"part without parent", brain.Object{Kind: "Chunk"}, "requires parent_id"},
		{"bad datetime", brain.Object{Kind: "Document", Properties: map[string]any{"stage": "open", "when": "nope"}}, "RFC3339"},
		{"value outside the enum", brain.Object{Kind: "Document", Properties: map[string]any{"stage": "open", "tier": "Yellowish"}}, "enum"},
		{"no kind", brain.Object{}, "kind is required"},
		{"invalid namespace", brain.Object{Kind: "Document", Namespace: knowledge.Namespace{{Name: "", Value: "x"}}}, "namespace attr"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := eng.Save(ctx, scope, tc.obj)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("got %v, want containing %q", err, tc.wantErr)
			}
		})
	}

	doc, err := eng.Save(ctx, scope, brain.Object{
		Kind: "Document", Title: "memo",
		Properties: map[string]any{
			"stage":    "open",
			"amount":   10,
			"when":     time.Date(2024, 6, 1, 0, 0, 0, 0, time.UTC),
			"tier":     "gold",
			"note":     "not one of the examples",
			"when2":    nil,
			"vfs_path": "/workspace/work/memo.md",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	pos := 1
	if _, err := eng.Save(ctx, scope, brain.Object{
		Kind: "Chunk", Title: "c1", Content: "body",
		ParentID: &doc.ID, Position: &pos,
	}); err != nil {
		t.Fatal(err)
	}
}

// TestObject_entityIndexTextListsTheIndexedFieldsInKeyOrder: a record's
// index text is its title, summary, indexed properties in key order (each Go
// number type as its number) and content; a SkipIndex field, a blank, nil or
// nested value and the store's own properties stay out.
func TestObject_entityIndexTextListsTheIndexedFieldsInKeyOrder(t *testing.T) {
	t.Parallel()
	spec := knowledge.KindSpec{Kind: "Deal", Fields: []knowledge.FieldSpec{{Name: "message_id", Type: knowledge.FieldTypeString, SkipIndex: true}}}
	deal := brain.Object{
		Kind: "Deal", Title: " Acme renewal ", Summary: "enterprise opportunity", Content: "the renewal terms",
		Properties: map[string]any{
			"stage": "open", "amount": 120000.0, "hot": true, "message_id": "msg-1", brain.PropVFSPath: "/acme.md", "count": 7,
			"share": float32(0.5), "rank": int32(3), "views": int64(4000), "seats": json.Number("12"), "owner": "  ", "lost": nil,
			"meta": map[string]any{"a": 1},
		},
	}

	got := deal.EntityIndexText(spec)

	want := "Acme renewal\nenterprise opportunity\namount: 120000\ncount: 7\nhot: true\nrank: 3\nseats: 12\nshare: 0.5\nstage: open\nviews: 4000\nthe renewal terms"
	if got != want {
		t.Errorf("index text = %q, want %q", got, want)
	}
}

// TestLink_needsTwoVisibleRecordsARelationAndAGraph: a link needs two visible
// records, a relation that is not containment and takes their kinds, a live
// context and a graph; a soft-deleted object cannot be saved, and another
// tenant cannot soft delete.
func TestLink_needsTwoVisibleRecordsARelationAndAGraph(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := brain.NewMemoryStore()
	eng, err := brain.NewEngine(store, brain.Config{Graph: memoryGraph()})
	if err != nil {
		t.Fatal(err)
	}
	storeOnly, err := brain.NewEngine(store, brain.Config{})
	if err != nil {
		t.Fatal(err)
	}
	typed, err := brain.NewEngine(store, brain.Config{Graph: memoryGraph(), Relations: []knowledge.RelationSpec{{Relation: "about", To: []string{"Document"}}}})
	if err != nil {
		t.Fatal(err)
	}
	scope := brain.Scope{Namespace: tenant(t)}
	doc := docWithParts(t, eng, scope, "A", nil, "a part")
	b := save(t, eng, scope, brain.Object{Kind: "Note", Title: "B"})
	partsTree, err := store.GetTree(ctx, scope, doc.ID, brain.PartQuery{})
	parts := partsTree.Parts
	if err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	try := func(eng *brain.Engine, ctx context.Context, req brain.LinkRequest) error {
		return eng.Link(ctx, scope, req)
	}

	for name, tc := range map[string]struct {
		err, want error
	}{
		"a part as an end":                  {try(eng, ctx, brain.LinkRequest{From: parts[0].ID, To: b.ID, Relation: "about"}), brain.ErrInvalid},
		"a missing end":                     {try(eng, ctx, brain.LinkRequest{From: doc.ID, To: uuid.New(), Relation: "about"}), brain.ErrNotFound},
		"no relation":                       {try(eng, ctx, brain.LinkRequest{From: doc.ID, To: b.ID}), brain.ErrInvalid},
		"containment":                       {try(eng, ctx, brain.LinkRequest{From: doc.ID, To: b.ID, Relation: "contains"}), brain.ErrInvalid},
		"a cancelled call":                  {try(eng, cancelled, brain.LinkRequest{From: doc.ID, To: b.ID, Relation: "about"}), context.Canceled},
		"an engine without a graph":         {try(storeOnly, ctx, brain.LinkRequest{From: doc.ID, To: b.ID, Relation: "about"}), brain.ErrUnsupported},
		"an end the relation does not take": {try(typed, ctx, brain.LinkRequest{From: doc.ID, To: b.ID, Relation: "about"}), brain.ErrInvalid},
		"a relation not registered":         {try(typed, ctx, brain.LinkRequest{From: doc.ID, To: b.ID, Relation: "cites"}), brain.ErrInvalid},
	} {
		if !errors.Is(tc.err, tc.want) {
			t.Errorf("link with %s = %v, want %v", name, tc.err, tc.want)
		}
	}
	now := time.Now().UTC()
	gone := b
	gone.DeletedAt = &now
	if _, err := eng.Save(ctx, scope, gone); !errors.Is(err, brain.ErrInvalid) {
		t.Errorf("save a soft-deleted object = %v, want ErrInvalid", err)
	}
	if err := eng.SoftDelete(ctx, brain.Scope{Namespace: tenant(t)}, doc.ID); !errors.Is(err, brain.ErrNotFound) {
		t.Errorf("soft delete from another tenant = %v, want ErrNotFound", err)
	}
}

// save saves obj through eng and returns it.
func save(t testing.TB, eng *brain.Engine, scope brain.Scope, obj brain.Object) brain.Object {
	t.Helper()
	saved, err := eng.Save(t.Context(), scope, obj)
	if err != nil {
		t.Fatal(err)
	}
	return saved
}

// link links from→to through eng.
func link(t testing.TB, eng *brain.Engine, scope brain.Scope, from, to uuid.UUID, rel, note string) {
	t.Helper()
	if err := eng.Link(t.Context(), scope, brain.LinkRequest{From: from, To: to, Relation: rel, Meta: knowledge.EdgeMeta{Note: note}}); err != nil {
		t.Fatal(err)
	}
}

// TestEngine_putKeepsObjectsInsideTheCallersScope: a write outside the
// caller's scope, a part under a part, a tree rooted at a part, or a part
// under another tenant's record fails; a narrower namespace is saved.
func TestEngine_putKeepsObjectsInsideTheCallersScope(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.Config{})
	if err != nil {
		t.Fatal(err)
	}
	a := brain.Scope{Namespace: storetest.Namespace(t, "org", "a")}
	b := brain.Scope{Namespace: storetest.Namespace(t, "org", "b")}
	parentA, err := eng.Save(ctx, a, brain.Object{Kind: "Document", Title: "A's doc"})
	if err != nil {
		t.Fatal(err)
	}

	chunk, err := eng.Save(ctx, a, brain.Object{Kind: "Chunk", ParentID: &parentA.ID, Content: "body"})
	if err != nil {
		t.Fatal(err)
	}

	_, outsideErr := eng.Save(ctx, a, brain.Object{Kind: "Note", Namespace: b.Namespace})
	_, nestedErr := eng.Save(ctx, a, brain.Object{Kind: "Chunk", ParentID: &chunk.ID, Content: "nested"})
	_, partErr := eng.Save(ctx, b, brain.Object{Kind: "Chunk", ParentID: &parentA.ID, Content: "planted"})
	_, treeErr := eng.PutTree(ctx, a, chunk, nil)
	narrowed, narrowErr := eng.Save(ctx, a, brain.Object{Kind: "Note", Namespace: storetest.Namespace(t, "org", "a", "team", "x")})

	if !errors.Is(outsideErr, brain.ErrInvalid) {
		t.Errorf("object namespace outside scope = %v, want ErrInvalid", outsideErr)
	}
	if !errors.Is(nestedErr, brain.ErrInvalid) || !errors.Is(treeErr, brain.ErrInvalid) {
		t.Errorf("part under a part = %v, tree rooted at a part = %v, want ErrInvalid", nestedErr, treeErr)
	}
	if !errors.Is(partErr, brain.ErrNotFound) {
		t.Errorf("part under another tenant's parent = %v, want ErrNotFound", partErr)
	}
	if narrowErr != nil || !narrowed.Namespace.Equal(storetest.Namespace(t, "org", "a", "team", "x")) {
		t.Errorf("narrower namespace = %+v %v", narrowed.Namespace, narrowErr)
	}
}
