package brain_test

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/brain/storetest"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// TestEngine_openReadsTheObjectItsKindAndItsFirstChildren: Open returns an
// object with its content, its registered kind and its first 10 parts by
// position; a part of an unregistered kind opens without children or kind; an object is visible from its org
// but not from a sibling workspace; a soft-deleted object, another tenant's
// object or an unindexed path is not found; Resolve finds an object by path or
// id, and a ref that is neither is invalid.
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
	nested := brain.Object{ID: uuid.New(), Kind: "Note", Title: "nested", Namespace: append(ns.Clone(), knowledge.Attr{Name: "workspace", Value: "west"})}
	deleted := time.Now().UTC()
	gone := brain.Object{ID: uuid.New(), Kind: "Note", Namespace: ns, DeletedAt: &deleted}
	for _, o := range []brain.Object{nested, gone} {
		if err := storetest.Put(ctx, store, o); err != nil {
			t.Fatal(err)
		}
	}
	eng, err := brain.NewEngine(store, brain.Config{Kinds: []knowledge.KindSpec{{Kind: "Document", Description: "A parent doc", IsParent: true,
		Fields: []knowledge.FieldSpec{{Name: "status", Type: knowledge.FieldTypeString}}}}})
	if err != nil {
		t.Fatal(err)
	}
	east := brain.Scope{Namespace: append(ns.Clone(), knowledge.Attr{Name: "workspace", Value: "east"})}

	opened, openErr := eng.Open(ctx, scope, parent.ID)
	part, partErr := eng.Open(ctx, scope, firstPart)
	fromOrg, nestedErr := eng.Open(ctx, scope, nested.ID)
	_, eastErr := eng.Open(ctx, east, nested.ID)
	_, goneErr := eng.Open(ctx, scope, gone.ID)
	_, otherErr := eng.Open(ctx, brain.Scope{Namespace: tenant(t)}, parent.ID)
	byPath, pathErr := eng.Resolve(ctx, scope, "/workspace/./doc.md")
	byID, idErr := eng.Resolve(ctx, scope, nested.ID.String())
	_, unindexedErr := eng.Resolve(ctx, scope, "/workspace/other.md")
	_, emptyErr := eng.Resolve(ctx, scope, "workspace/doc.md")
	raw, rawErr := eng.Get(ctx, scope, parent.ID)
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
	if !errors.Is(emptyErr, brain.ErrInvalid) {
		t.Errorf("resolve a relative path = %v, want ErrInvalid", emptyErr)
	}
	if pathErr != nil || byPath != parent.ID || idErr != nil || byID != nested.ID {
		t.Errorf("resolve by path = %s %v, by id = %s %v", byPath, pathErr, byID, idErr)
	}
	if rawErr != nil || raw.Properties[brain.PropVFSPath] != "/workspace/doc.md" {
		t.Errorf("get = %+v %v, want the stored object", raw, rawErr)
	}
}

// tenant is a namespace no other test uses.
func tenant(t testing.TB) knowledge.Namespace { return storetest.Namespace(t, "org", uuid.NewString()) }

// TestEngine_searchAndRelatedAreSafeToRunConcurrently: many searches and
// related reads of one engine at the same time all succeed (run with -race).
func TestEngine_searchAndRelatedAreSafeToRunConcurrently(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.Config{})
	if err != nil {
		t.Fatal(err)
	}
	scope := brain.Scope{Namespace: tenant(t)}
	doc := docWithParts(t, eng, scope, "Doc", nil, "concurrent retrieval token", "concurrent retrieval token", "concurrent retrieval token")
	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for range 16 {
		wg.Go(func() {
			if _, _, err := eng.Search(ctx, scope, brain.SearchRequest{Query: "concurrent retrieval"}); err != nil {
				errs <- err
			}
			if _, _, err := eng.Related(ctx, scope, brain.RelatedRequest{ID: doc.ID}); err != nil {
				errs <- err
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

// TestEngine_everyEntryPointRejectsAnEmptyScope: every engine call with an
// empty scope is ErrInvalid.
func TestEngine_everyEntryPointRejectsAnEmptyScope(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.Config{})
	if err != nil {
		t.Fatal(err)
	}
	var none brain.Scope
	id := uuid.New()
	errs := map[string]error{
		"soft delete":  eng.SoftDelete(ctx, none, id),
		"link":         eng.Link(ctx, none, brain.LinkRequest{From: id, To: id, Relation: "rel"}),
		"erase":        eng.Erase(ctx, none),
		"save session": eng.SaveSessionMessages(ctx, nil, "s", uuid.New(), []brain.SessionMessage{{ID: uuid.New(), Role: "user"}}),
	}
	_, errs["save"] = eng.Save(ctx, none, brain.Object{Kind: "Note"})
	_, errs["put tree"] = eng.PutTree(ctx, none, brain.Object{Kind: "Note"}, nil)
	_, errs["purge deleted"] = eng.PurgeDeleted(ctx, none, time.Now())
	_, errs["get"] = eng.Get(ctx, none, id)
	_, errs["open"] = eng.Open(ctx, none, id)
	_, errs["resolve"] = eng.Resolve(ctx, none, "/x")
	_, _, errs["search"] = eng.Search(ctx, none, brain.SearchRequest{Query: "q"})
	_, _, errs["next"] = eng.Next(ctx, none, brain.Rest{}, 1)
	_, _, errs["related"] = eng.Related(ctx, none, brain.RelatedRequest{ID: id})

	for name, err := range errs {
		if !errors.Is(err, brain.ErrInvalid) {
			t.Errorf("%s with empty scope = %v, want ErrInvalid", name, err)
		}
	}
}
