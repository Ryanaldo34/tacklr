package brain_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/brain/storetest"
)

// TestEngine_openReadsTheObjectItsKindAndItsFirstChildren: Open returns an
// object with its content, its registered kind and its first 10 parts by
// position; a part of an unregistered kind opens without children or kind; an object is visible from its org
// but not from a sibling workspace; a soft-deleted object, another tenant's
// object or an unindexed path is not found; Resolve finds an object by path or
// id, and a call with no id is invalid.
func TestEngine_openReadsTheObjectItsKindAndItsFirstChildren(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := brain.NewMemoryStore()
	ns := tenant(t)
	scope := brain.Scope{Namespace: ns}
	parent := brain.Object{ID: uuid.New(), Kind: "Document", Title: "Parent", Content: "the body", Namespace: ns,
		Properties: map[string]any{brain.PropVFSPath: "/workspace/doc.md"}}
	if err := storetest.Put(ctx, store, parent); err != nil {
		t.Fatal(err)
	}
	var firstPart uuid.UUID
	for i := range 12 {
		pos := 11 - i
		part := brain.Object{ID: uuid.New(), Kind: "Chunk", Title: "part", Content: "c", Namespace: ns, ParentID: &parent.ID, Position: &pos}
		if pos == 0 {
			firstPart = part.ID
		}
		if err := storetest.Put(ctx, store, part); err != nil {
			t.Fatal(err)
		}
	}
	nested := brain.Object{ID: uuid.New(), Kind: "Note", Title: "nested", Namespace: append(ns.Clone(), brain.Attr{Name: "workspace", Value: "west"})}
	deleted := time.Now().UTC()
	gone := brain.Object{ID: uuid.New(), Kind: "Note", Namespace: ns, DeletedAt: &deleted}
	for _, o := range []brain.Object{nested, gone} {
		if err := storetest.Put(ctx, store, o); err != nil {
			t.Fatal(err)
		}
	}
	eng, err := brain.NewEngine(store, brain.WithKinds(brain.KindSpec{Kind: "Document", Description: "A parent doc", IsParent: true,
		Fields: []brain.FieldSpec{{Name: "status", Type: brain.FieldTypeString}}}))
	if err != nil {
		t.Fatal(err)
	}
	east := brain.Scope{Namespace: append(ns.Clone(), brain.Attr{Name: "workspace", Value: "east"})}

	opened, openErr := eng.Open(ctx, scope, parent.ID)
	part, partErr := eng.Open(ctx, scope, firstPart)
	fromOrg, nestedErr := eng.Open(ctx, scope, nested.ID)
	_, eastErr := eng.Open(ctx, east, nested.ID)
	_, goneErr := eng.Open(ctx, scope, gone.ID)
	_, otherErr := eng.Open(ctx, brain.Scope{Namespace: tenant(t)}, parent.ID)
	_, nilErr := eng.Open(ctx, scope, uuid.Nil)
	byPath, pathErr := eng.Resolve(ctx, scope, "/workspace/./doc.md")
	byID, idErr := eng.Resolve(ctx, scope, nested.ID.String())
	_, unindexedErr := eng.Resolve(ctx, scope, "/workspace/other.md")
	_, emptyErr := eng.Resolve(ctx, scope, "workspace/doc.md")
	raw, rawErr := eng.Get(ctx, scope, parent.ID)
	_, rawNilErr := eng.Get(ctx, scope, uuid.Nil)
	_, rawMissingErr := eng.Get(ctx, scope, uuid.New())

	if openErr != nil || opened.Object.Content != "the body" || opened.Kind == nil || opened.Kind.Description != "A parent doc" || len(opened.Kind.Fields) != 1 {
		t.Errorf("open = %+v %v, want the content and the registered kind with its field", opened, openErr)
	}
	if len(opened.Children) != 10 || !opened.MoreChildren || opened.Children[0].ID != firstPart || opened.Children[0].Content != "" {
		t.Errorf("open children = %d (more %v), want the first 10 by position, without content", len(opened.Children), opened.MoreChildren)
	}
	if partErr != nil || len(part.Children) != 0 || part.Kind != nil {
		t.Errorf("open a part = %+v %v, want no children and no registered kind", part, partErr)
	}
	if nestedErr != nil || fromOrg.Object.Title != "nested" || !errors.Is(eastErr, brain.ErrNotFound) {
		t.Errorf("a workspace object from its org = %v, from another workspace = %v, want visible and not found", nestedErr, eastErr)
	}
	for name, err := range map[string]error{"soft-deleted": goneErr, "another tenant": otherErr, "an unindexed path": unindexedErr, "a get of an unknown id": rawMissingErr} {
		if !errors.Is(err, brain.ErrNotFound) {
			t.Errorf("open %s = %v, want ErrNotFound", name, err)
		}
	}
	if !errors.Is(nilErr, brain.ErrInvalid) || !errors.Is(emptyErr, brain.ErrInvalid) || !errors.Is(rawNilErr, brain.ErrInvalid) {
		t.Errorf("no id: open %v, resolve %v, get %v, want ErrInvalid", nilErr, emptyErr, rawNilErr)
	}
	if pathErr != nil || byPath != parent.ID || idErr != nil || byID != nested.ID {
		t.Errorf("resolve by path = %s %v, by id = %s %v", byPath, pathErr, byID, idErr)
	}
	if rawErr != nil || raw.Properties[brain.PropVFSPath] != "/workspace/doc.md" {
		t.Errorf("get = %+v %v, want the stored object", raw, rawErr)
	}
}

// TestNewEngine_requiresAStoreAndValidKinds: NewEngine fails with no store,
// or an invalid or a repeated kind across its options, and otherwise serves
// the kinds it was given, with no graph.
func TestNewEngine_requiresAStoreAndValidKinds(t *testing.T) {
	t.Parallel()
	_, noStore := brain.NewEngine(nil)
	_, badKind := brain.NewEngine(brain.NewMemoryStore(), brain.WithKinds(brain.KindSpec{Kind: ""}), brain.WithKinds(brain.KindSpec{Kind: "Note"}))
	_, repeated := brain.NewEngine(brain.NewMemoryStore(), brain.WithKinds(brain.KindSpec{Kind: "Note"}), brain.WithKinds(brain.KindSpec{Kind: "Note"}))
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithKinds(brain.KindSpec{Kind: "Note"}))

	if noStore == nil || badKind == nil || repeated == nil {
		t.Errorf("no store %v, bad kind %v, repeated kind %v, want errors", noStore, badKind, repeated)
	}
	if err != nil || eng.HasGraph() || !slices.Equal(eng.Kinds().RecordKinds(), []string{"Note"}) {
		t.Errorf("engine = %v, graph %v, kinds %v", err, eng.HasGraph(), eng.Kinds().RecordKinds())
	}
}
