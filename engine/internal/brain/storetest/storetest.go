// Package storetest is the contract every brain store and graph backend
// must meet. Run it from a backend's own tests (Run for MemoryStore and
// postgres.Store, RunGraph for MemoryGraph and helixgraph), so a new
// backend or method cannot ship without the same tenant, tree, walk and
// search rules.
//
// Graph cases write fresh object ids, namespaces and search words, so they
// never see each other's data, even on one long-lived graph.
//
// Two tenants share one store. Each case asserts what a caller gets under
// its own scope: its own rows, and ErrNotFound for another tenant's ids.
// Engine validates every call first, so the contract makes only valid calls.
// A store owns its embedding, so the contract hands
// newStore the Embedder a case needs (nil: lexical only).
package storetest

import (
	"context"
	"encoding/json"
	"errors"
	"iter"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/engine/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// Dimension is the length of every vector Embedder returns.
const Dimension = 3

// Embedder embeds a text as the vector of the first word of it that has
// one: car and automobile share (1, 0, 0), banana and fruit (0, 1, 0); the
// markers veca, vecb and vecc are (1, 0, 0), (0.6, 0, 0.8) and
// (0.9, 0, 0.1); anything else is (0, 0, 1). Markers are ordinary words to
// text search. It counts every text it embeds, and fails on a text with
// the word poison.
type Embedder struct{ texts atomic.Int64 }

var synonyms = map[string][]float32{
	"car": {1, 0, 0}, "automobile": {1, 0, 0},
	"banana": {0, 1, 0}, "fruit": {0, 1, 0},
	"veca": {1, 0, 0}, "vecb": {0.6, 0, 0.8}, "vecc": {0.9, 0, 0.1},
}

// Embed implements brain.Embedder.
func (e *Embedder) Embed(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, text := range texts {
		if strings.Contains(text, "poison") {
			return nil, errors.New("embedder down")
		}
		out[i] = []float32{0, 0, 1}
		for _, word := range strings.Fields(strings.ToLower(text)) {
			if v, ok := synonyms[word]; ok {
				out[i] = v
				break
			}
		}
	}
	e.texts.Add(int64(len(texts)))
	return out, nil
}

// Model implements brain.Embedder.
func (*Embedder) Model() string { return "storetest-synonyms" }

// Texts is how many texts e has embedded.
func (e *Embedder) Texts() int { return int(e.texts.Load()) }

// Take is the texts embedded since the last Take, and starts the count again.
func (e *Embedder) Take() int { return int(e.texts.Swap(0)) }

// Run runs the contract. newStore returns an empty store for each case,
// which embeds with emb (nil: lexical only).
func Run(t *testing.T, newStore func(t *testing.T, emb brain.Embedder) brain.Store) {
	t.Run("another tenant's id is not found for reads and writes", func(t *testing.T) {
		t.Parallel()
		ctx, s, f := arrange(t, newStore, nil)
		takeover := newDoc(f.b, "stolen")
		takeover.ID = f.docA

		_, putErr := s.Put(ctx, f.scopeB, indexed(takeover))
		_, treeErr := s.PutTree(ctx, f.scopeB, indexed(takeover), Parts())
		delErr := s.SoftDelete(ctx, f.scopeB, f.docA, time.Now().UTC())
		_, getErr := s.Get(ctx, f.scopeB, f.docA)
		_, treeReadErr := s.GetTree(ctx, f.scopeB, f.docA, brain.PartQuery{})
		mine, mineErr := s.Get(ctx, f.scopeA, f.docA)

		for name, err := range map[string]error{"put": putErr, "put tree": treeErr, "soft delete": delErr, "get": getErr, "get tree": treeReadErr} {
			if !errors.Is(err, brain.ErrNotFound) {
				t.Errorf("%s as tenant B = %v, want ErrNotFound", name, err)
			}
		}
		if mineErr != nil || mine.Title != "doc a" || !mine.Namespace.Equal(f.a) {
			t.Errorf("tenant A row after B's writes = %+v %v", mine, mineErr)
		}
	})

	t.Run("every read and search returns only the caller's tenant", func(t *testing.T) {
		t.Parallel()
		ctx, s, f := arrange(t, newStore, &Embedder{})

		many, _ := s.GetMany(ctx, f.scopeB, []uuid.UUID{f.docA, f.docB})
		byProp, propErr := s.GetByPath(ctx, f.scopeB, "/shared.md")
		_, unknownErr := s.GetByPath(ctx, f.scopeB, "/missing.md")
		semantic, _ := s.Search(ctx, f.scopeB, brain.RecordSearch{Query: "shared", Limit: 10})
		exact, _ := s.Search(ctx, f.scopeB, brain.RecordSearch{Query: "shared", Exact: true, Limit: 10})

		if got := objectIDs(many); !slices.Equal(got, []uuid.UUID{f.docB}) {
			t.Errorf("get many = %v, want [%s]", got, f.docB)
		}
		if propErr != nil || byProp.ID != f.docB || !errors.Is(unknownErr, brain.ErrNotFound) {
			t.Errorf("get by path = %s %v, an unknown path = %v", byProp.ID, propErr, unknownErr)
		}
		for name, hits := range map[string][]brain.ScoredID{"search": semantic, "exact search": exact} {
			mine := []uuid.UUID{f.docB, f.chunkB}
			for _, h := range hits {
				if !slices.Contains(mine, h.ID) || (h.ID == f.chunkB && *h.ParentID != f.docB) {
					t.Errorf("%s hit %s, want only tenant B's record and its part", name, h.ID)
				}
			}
			if !slices.Contains(IDs(hits), f.chunkB) {
				t.Errorf("%s = %v, want tenant B's matching part", name, IDs(hits))
			}
		}
	})

	t.Run("a scope on another tenant reaches nothing, even with the same attrs", func(t *testing.T) {
		t.Parallel()
		ctx, s, f := arrange(t, newStore, nil)
		teamNS := append(f.a.Clone(), knowledge.Attr{Name: "team", Value: "x"})
		doc := newDoc(teamNS, "team plan")
		_, err := s.PutTree(ctx, Scope(t, teamNS), indexed(doc), Parts(Chunk(doc, "shared roadmap text", 0)))
		must(t, err)
		other := Scope(t, knowledge.Namespace{{Name: "team", Value: "x"}, f.a[0]})

		_, getErr := s.Get(ctx, other, doc.ID)
		hits, _ := s.Search(ctx, other, brain.RecordSearch{Query: "shared", Limit: 10})
		eraseErr := s.Erase(ctx, other)
		kept, keptErr := s.Get(ctx, Scope(t, teamNS), doc.ID)

		if !errors.Is(getErr, brain.ErrNotFound) || len(hits) != 0 {
			t.Errorf("another tenant's get = %v, search = %v, want nothing", getErr, IDs(hits))
		}
		if eraseErr != nil || keptErr != nil || kept.ID != doc.ID {
			t.Errorf("another tenant's erase = %v, then the owner's get = %v, want nothing erased", eraseErr, keptErr)
		}
	})

	t.Run("readers limit an object to scopes holding one of its principals", func(t *testing.T) {
		t.Parallel()
		ctx, s, f := arrange(t, newStore, nil)
		restricted := newDoc(f.a, "board minutes")
		restricted.Readers = []string{"group:board"}
		chunk := Chunk(restricted, "quarterly board minutes", 0)
		_, err := s.PutTree(ctx, f.scopeA, indexed(restricted), Parts(chunk))
		must(t, err)
		board := Scope(t, f.a, "user:ann", "group:board")

		got, getErr := s.Get(ctx, board, restricted.ID)
		hits, _ := s.Search(ctx, board, brain.RecordSearch{Query: "quarterly", Limit: 10})
		_, hiddenErr := s.Get(ctx, f.scopeA, restricted.ID)
		hidden, _ := s.Search(ctx, f.scopeA, brain.RecordSearch{Query: "quarterly", Limit: 10})
		_, updateErr := s.Put(ctx, f.scopeA, indexed(restricted))

		if getErr != nil || !slices.Equal(got.Readers, []string{"group:board"}) {
			t.Errorf("board member get = %+v %v", got, getErr)
		}
		if got := IDs(hits); !slices.Equal(got, []uuid.UUID{chunk.ID}) {
			t.Errorf("board member search = %v", got)
		}
		if !errors.Is(hiddenErr, brain.ErrNotFound) || len(hidden) != 0 || !errors.Is(updateErr, brain.ErrNotFound) {
			t.Errorf("non-member get = %v, search = %v, put = %v, want nothing", hiddenErr, IDs(hidden), updateErr)
		}
	})

	t.Run("put tree replaces parts and soft delete takes the parts too", func(t *testing.T) {
		t.Parallel()
		ctx, s, f := arrange(t, newStore, nil)
		parent := newDoc(f.a, "doc a")
		parent.ID = f.docA
		next := Chunk(parent, "replacement text", 0)

		_, replaced := s.PutTree(ctx, f.scopeA, indexed(parent), Parts(next))
		swapped := treeParts(ctx, s, f.scopeA, f.docA)
		deleted := s.SoftDelete(ctx, f.scopeA, f.docA, time.Now().UTC())
		_, partErr := s.Get(ctx, f.scopeA, next.ID)

		if replaced != nil || !slices.Equal(objectIDs(swapped), []uuid.UUID{next.ID}) {
			t.Errorf("parts after replace = %v %v", objectIDs(swapped), replaced)
		}
		if deleted != nil || !errors.Is(partErr, brain.ErrNotFound) {
			t.Errorf("part after parent soft delete = %v (delete %v)", partErr, deleted)
		}
	})

	t.Run("put tree indexes only new parts, moves reused ones, and loses to a tree committed first", func(t *testing.T) {
		t.Parallel()
		emb := &Embedder{}
		ctx, s, f := arrange(t, newStore, emb)
		parent := newDoc(f.a, "doc a")
		parent.ID = f.docA
		first, second := Chunk(parent, "car manual", 0), Chunk(parent, "banana bread", 1)
		_, err := s.PutTree(ctx, f.scopeA, indexed(parent), Parts(first, second))
		must(t, err)
		before := emb.Texts()
		moved := second
		moved.Position = new(0)
		added := Chunk(parent, "appendix text", 1)

		_, reorderErr := s.PutTree(ctx, f.scopeA, indexed(parent), Parts(moved, added))
		reordered := treeParts(ctx, s, f.scopeA, f.docA)
		embedded := emb.Texts() - before
		racing := func(yield func(brain.Indexed, error) bool) {
			if !yield(Chunk(parent, "loser text", 0), nil) {
				return
			}
			_, err := s.PutTree(ctx, f.scopeA, indexed(parent), Parts(Chunk(parent, "winner text", 0)))
			must(t, err)
		}
		_, conflictErr := s.PutTree(ctx, f.scopeA, indexed(parent), racing)
		won := treeParts(ctx, s, f.scopeA, f.docA)
		bySynonym, _ := s.Search(ctx, f.scopeA, brain.RecordSearch{Query: "winner", Limit: 10})
		purging := func(yield func(brain.Indexed, error) bool) {
			must(t, s.SoftDelete(ctx, f.scopeA, won[0].ID, time.Now().UTC()))
			_, err := s.PurgeDeleted(ctx, f.scopeA, time.Now().Add(time.Minute))
			must(t, err)
			yield(brain.Indexed{Object: won[0], Text: won[0].Content}, nil)
		}
		_, goneErr := s.PutTree(ctx, f.scopeA, indexed(parent), purging)

		if reorderErr != nil || !slices.Equal(contents(reordered), []string{"banana bread", "appendix text"}) {
			t.Errorf("parts after reorder = %v %v, want the reused part first, then the new one", contents(reordered), reorderErr)
		}
		if embedded != 2 {
			t.Errorf("reorder embedded %d texts, want the parent and the new part (2)", embedded)
		}
		if !errors.Is(conflictErr, brain.ErrConflict) || !slices.Equal(contents(won), []string{"winner text"}) || !slices.Contains(IDs(bySynonym), won[0].ID) {
			t.Errorf("tree that lost the race = %v, parts %v, want ErrConflict and the winner's tree", conflictErr, contents(won))
		}
		if !errors.Is(goneErr, brain.ErrConflict) {
			t.Errorf("tree reusing a purged part = %v, want ErrConflict", goneErr)
		}
	})

	t.Run("get tree reads an object, a part's record, and the parts the query picks by key", func(t *testing.T) {
		t.Parallel()
		ctx, s, f := arrange(t, newStore, nil)
		parent := newDoc(f.a, "doc a")
		parent.ID = f.docA
		first, second, third, fourth := Chunk(parent, "one", 0), Chunk(parent, "two", 1), Chunk(parent, "three", 2), Chunk(parent, "four", 3)
		third.Title = "intro"
		_, err := s.PutTree(ctx, f.scopeA, indexed(parent), Parts(third, fourth, first, second))
		must(t, err)
		key := brain.PartKey{Position: 0, ID: first.ID}

		record, recordErr := s.GetTree(ctx, f.scopeA, f.docA, brain.PartQuery{Limit: 2})
		after, afterErr := s.GetTree(ctx, f.scopeA, f.docA, brain.PartQuery{After: &key, Limit: 1})
		part, partErr := s.GetTree(ctx, f.scopeA, second.ID, brain.PartQuery{Around: 1})
		filtered, filteredErr := s.GetTree(ctx, f.scopeA, f.docA, brain.PartQuery{Filters: plan(t, brain.Filter{Title: brain.StringMatch{In: []string{"chunk"}}, UpdatedAfter: time.Unix(1, 0)})})
		_, missingErr := s.GetTree(ctx, f.scopeA, uuid.New(), brain.PartQuery{})

		if recordErr != nil || record.Object.ID != f.docA || record.Parent != nil || record.Total != 4 || !slices.Equal(objectIDs(record.Parts), []uuid.UUID{first.ID, second.ID}) {
			t.Errorf("tree of doc a, two parts = %+v %v, want doc a with its first two parts of four by position", record, recordErr)
		}
		if afterErr != nil || after.Total != 3 || !slices.Equal(objectIDs(after.Parts), []uuid.UUID{second.ID}) {
			t.Errorf("tree after the first part, one part = %+v %v, want the second of three", after.Parts, afterErr)
		}
		if partErr != nil || part.Object.ID != second.ID || part.Parent == nil || part.Parent.ID != f.docA || !slices.Equal(objectIDs(part.Parts), []uuid.UUID{first.ID, second.ID, third.ID}) {
			t.Errorf("tree of a part = %+v %v, want the part, doc a, and the parts one position from it", part, partErr)
		}
		if filteredErr != nil || filtered.Total != 3 || !slices.Equal(objectIDs(filtered.Parts), []uuid.UUID{first.ID, second.ID, fourth.ID}) {
			t.Errorf("tree filtered on the parts' title and time = %+v %v, want the three titled chunk", filtered.Parts, filteredErr)
		}
		if !errors.Is(missingErr, brain.ErrNotFound) {
			t.Errorf("tree of an unknown id = %v, want ErrNotFound", missingErr)
		}
	})

	t.Run("search ranks by meaning, and exact search by the words and the title", func(t *testing.T) {
		t.Parallel()
		ctx, s, f := arrange(t, newStore, &Embedder{})
		parent := newDoc(f.a, "doc a")
		parent.ID = f.docA
		car, title, blank := Chunk(parent, "the car is red", 0), Chunk(parent, "red notes", 1), Chunk(parent, "", 2)
		title.Title, blank.Title = "red", ""
		_, err := s.PutTree(ctx, f.scopeA, indexed(parent), Parts(car, title, blank))
		must(t, err)
		search := func(q brain.RecordSearch) []uuid.UUID {
			q.Limit = 10
			hits, err := s.Search(ctx, f.scopeA, q)
			must(t, err)
			return IDs(hits)
		}

		if got := search(brain.RecordSearch{Query: "automobile"}); len(got) == 0 || got[0] != car.ID {
			t.Errorf("search by a synonym = %v, want the car part first", got)
		}
		if got := search(brain.RecordSearch{Query: "automobile", Exact: true}); len(got) != 0 {
			t.Errorf("exact search by a synonym = %v, want nothing", got)
		}
		if got := search(brain.RecordSearch{Query: "red", Exact: true}); len(got) != 2 || got[0] != title.ID {
			t.Errorf("exact search = %v, want the part titled red first", got)
		}
		if hits, _ := s.Search(ctx, f.scopeA, brain.RecordSearch{Query: "red", Limit: 1}); len(hits) != 1 {
			t.Errorf("search with limit 1 = %v", IDs(hits))
		}
		if got := search(brain.RecordSearch{Query: "!?", Exact: true}); len(got) != 0 {
			t.Errorf("exact search with no words = %v, want nothing", got)
		}
	})

	t.Run("an embedding failure fails a write, but not a search", func(t *testing.T) {
		t.Parallel()
		ctx, s, f := arrange(t, newStore, &Embedder{})
		poisoned := newDoc(f.a, "poison")

		_, putErr := s.Put(ctx, f.scopeA, indexed(poisoned))
		tree := newDoc(f.a, "doc")
		_, treeErr := s.PutTree(ctx, f.scopeA, indexed(tree), Parts(Chunk(tree, "poison part", 0)))
		_, parentErr := s.PutTree(ctx, f.scopeA, indexed(newDoc(f.a, "poison parent")), Parts())
		_, getErr := s.Get(ctx, f.scopeA, poisoned.ID)
		byWords, searchErr := s.Search(ctx, f.scopeA, brain.RecordSearch{Query: "poison roadmap", Limit: 10})

		if searchErr != nil || !slices.Equal(IDs(byWords), []uuid.UUID{f.chunkA}) {
			t.Errorf("search whose query does not embed = %v %v, want the lexical hit", IDs(byWords), searchErr)
		}
		if putErr == nil || treeErr == nil || parentErr == nil || !errors.Is(getErr, brain.ErrNotFound) {
			t.Errorf("writes with a failing embedder = %v, %v, %v, then get %v, want them to fail and store nothing", putErr, treeErr, parentErr, getErr)
		}
	})

	t.Run("search filters narrow hits the same way in every store", func(t *testing.T) {
		t.Parallel()
		ctx, s, f := arrange(t, newStore, nil)
		openDoc := newDoc(f.a, "open deal")
		openDoc.ID = f.docA
		openDoc.Properties = map[string]any{"stage": "open", "amount": 10.0, "urgent": true, "label": "true"}
		closedDoc := newDoc(f.a, "closed deal")
		closedDoc.Kind = "Note"
		closedDoc.Properties = map[string]any{"stage": "closed", "amount": 20.0, "urgent": false, "label": true, "owner": nil, "meta": map[string]any{"a": 1.0}}
		open, closed := Chunk(openDoc, "roadmap open item", 0), Chunk(closedDoc, "roadmap closed item", 0)
		for _, tree := range []struct {
			doc  brain.Object
			part brain.Indexed
		}{{openDoc, open}, {closedDoc, closed}} {
			_, err := s.PutTree(ctx, f.scopeA, indexed(tree.doc), Parts(tree.part))
			must(t, err)
		}
		both := []uuid.UUID{open.ID, closed.ID}

		for _, tc := range []struct {
			filter map[string]any
			want   []uuid.UUID
		}{
			{map[string]any{"stage": "open"}, []uuid.UUID{open.ID}},
			{map[string]any{"stage": []any{"open", "closed"}}, both},
			{map[string]any{"amount": 10}, []uuid.UUID{open.ID}},
			{map[string]any{"amount": int64(20)}, []uuid.UUID{closed.ID}},
			{map[string]any{"amount": float32(10)}, []uuid.UUID{open.ID}},
			{map[string]any{"amount": json.Number("20")}, []uuid.UUID{closed.ID}},
			{map[string]any{"amount": []any{int32(10), 20.0}}, both},
			{map[string]any{"urgent": false}, []uuid.UUID{closed.ID}},
			{map[string]any{"label": "true"}, []uuid.UUID{open.ID}},
			{map[string]any{"kind": []any{"Note"}}, []uuid.UUID{closed.ID}},
			{map[string]any{"title": "open deal"}, []uuid.UUID{open.ID}},
			{map[string]any{"updated_after": "2000-01-01"}, both},
			{map[string]any{"updated_before": "2000-01-01"}, nil},
			{map[string]any{"missing": "x"}, nil},
			{map[string]any{"owner": "x"}, nil},
			{map[string]any{"meta": "x"}, nil},
			{map[string]any{"created_after": "2000-01-01"}, both},
		} {
			hits, err := s.Search(ctx, f.scopeA, brain.RecordSearch{Query: "roadmap", Filters: plan(t, Filter(t, tc.filter)), Limit: 10})
			got := sortedIDs(IDs(hits))
			if err != nil || !slices.Equal(got, sortedIDs(tc.want)) {
				t.Errorf("filter %v = %v %v, want %v", tc.filter, got, err, tc.want)
			}
		}
	})

	t.Run("within keeps one record's parts, ids keep their records' rows, and an empty query lists the filtered records newest first", func(t *testing.T) {
		t.Parallel()
		ctx, s, f := arrange(t, newStore, nil)
		hour := time.Hour
		older, newer, closed := newDoc(f.a, "older"), newDoc(f.a, "newer"), newDoc(f.a, "closed")
		older.UpdatedAt, newer.UpdatedAt, closed.UpdatedAt = older.UpdatedAt.Add(-3*hour), newer.UpdatedAt.Add(-2*hour), closed.UpdatedAt.Add(-hour)
		older.Properties = map[string]any{"stage": "open"}
		newer.Properties = map[string]any{"stage": "open"}
		closed.Properties = map[string]any{"stage": "closed"}
		olderChunk := Chunk(older, "shared roadmap text", 0)
		_, err := s.PutTree(ctx, f.scopeA, indexed(older), Parts(olderChunk))
		must(t, err)
		for _, doc := range []brain.Object{newer, closed} {
			_, err := s.Put(ctx, f.scopeA, indexed(doc))
			must(t, err)
		}
		open, all := plan(t, Filter(t, map[string]any{"stage": "open"})), plan(t, Filter(t, map[string]any{"updated_after": "2000-01-01"}))

		within, withinErr := s.Search(ctx, f.scopeA, brain.RecordSearch{Query: "roadmap", Within: f.docA, Limit: 10})
		exactWithin, exactErr := s.Search(ctx, f.scopeA, brain.RecordSearch{Query: "roadmap", Exact: true, Within: f.docA, Limit: 10})
		listed, listErr := s.Search(ctx, f.scopeA, brain.RecordSearch{Filters: open, Limit: 10})
		newest, newestErr := s.Search(ctx, f.scopeA, brain.RecordSearch{Filters: all, Limit: 2})
		among, amongErr := s.Search(ctx, f.scopeA, brain.RecordSearch{Query: "roadmap", IDs: []uuid.UUID{older.ID}, Limit: 10})
		listedAmong, listedAmongErr := s.Search(ctx, f.scopeA, brain.RecordSearch{Filters: open, IDs: []uuid.UUID{older.ID, closed.ID}, Limit: 10})

		for name, tc := range map[string]struct {
			got  []brain.ScoredID
			err  error
			want []uuid.UUID
		}{
			"search within doc a":          {within, withinErr, []uuid.UUID{f.chunkA}},
			"exact search within doc a":    {exactWithin, exactErr, []uuid.UUID{f.chunkA}},
			"list the open records":        {listed, listErr, []uuid.UUID{newer.ID, older.ID}},
			"list the newest two records":  {newest, newestErr, []uuid.UUID{f.docA, closed.ID}},
			"search among ids":             {among, amongErr, []uuid.UUID{olderChunk.ID}},
			"list the open records of ids": {listedAmong, listedAmongErr, []uuid.UUID{older.ID}},
		} {
			if tc.err != nil || !slices.Equal(IDs(tc.got), tc.want) {
				t.Errorf("%s = %v %v, want %v", name, IDs(tc.got), tc.err, tc.want)
			}
		}
	})

	t.Run("search ranks a record by its own text, with no part", func(t *testing.T) {
		t.Parallel()
		ctx, s, f := arrange(t, newStore, nil)
		policy := newDoc(f.a, "Refund policy")
		policy.Content = "refunds within thirty days"
		_, err := s.Put(ctx, f.scopeA, brain.Indexed{Object: policy, Text: policy.Title + " " + policy.Content})
		must(t, err)

		hits, err := s.Search(ctx, f.scopeA, brain.RecordSearch{Query: "refunds", Limit: 10})

		if err != nil || !slices.Equal(IDs(hits), []uuid.UUID{policy.ID}) || hits[0].ParentID != nil {
			t.Errorf("search a record's own words = %v %v, want the record, with no parent", IDs(hits), err)
		}
	})

	t.Run("purge and erase remove only the scope's rows, and purge ages out what is saved under a session", func(t *testing.T) {
		t.Parallel()
		ctx, s, f := arrange(t, newStore, nil)
		saved := map[string]uuid.UUID{}
		for name, ns := range map[string]knowledge.Namespace{"a": f.a, "b": f.b} {
			window := newDoc(ns.ForSession("s1"), "window")
			_, err := s.Put(ctx, Scope(t, ns).Session("s1"), indexed(window))
			must(t, err)
			saved[name] = window.ID
		}
		must(t, s.SoftDelete(ctx, f.scopeB, f.chunkB, time.Now().UTC()))

		purgedB, purgeErr := s.PurgeDeleted(ctx, f.scopeB, time.Now().Add(time.Minute))
		eraseErr := s.Erase(ctx, f.scopeA)
		_, goneErr := s.Get(ctx, f.scopeA, f.docA)
		_, windowErr := s.Get(ctx, Scope(t, f.a).Session("s1"), saved["a"])
		keptB, keptErr := s.Get(ctx, f.scopeB, f.docB)

		if purgeErr != nil || purgedB != 2 {
			t.Errorf("purge deleted = %d %v, want B's deleted part and its saved window", purgedB, purgeErr)
		}
		if eraseErr != nil || !errors.Is(goneErr, brain.ErrNotFound) || !errors.Is(windowErr, brain.ErrNotFound) {
			t.Errorf("erase = %v, then get %v and %v, want A's record and saved window gone", eraseErr, goneErr, windowErr)
		}
		if keptErr != nil || keptB.ID != f.docB {
			t.Errorf("tenant B after A's erase = %v %v", keptB.ID, keptErr)
		}
	})

	t.Run("what is saved under a session is read only by a scope that names the session", func(t *testing.T) {
		t.Parallel()
		ctx, s, f := arrange(t, newStore, nil)
		session := Scope(t, f.a)
		session.SessionID = "s1"
		window := newDoc(f.a.ForSession("s1"), "window")
		message := Chunk(window, "zebra transcript", 0)
		_, err := s.PutTree(ctx, session.Session("s1"), indexed(window), Parts(message))
		must(t, err)

		named, namedErr := s.Search(ctx, session, brain.RecordSearch{Query: "zebra", Limit: 10})
		_, hostErr := s.Get(ctx, f.scopeA, message.ID)

		if namedErr != nil || !slices.Equal(IDs(named), []uuid.UUID{message.ID}) || !errors.Is(hostErr, brain.ErrNotFound) {
			t.Errorf("search naming the session = %v %v, get without it = %v, want the message, then ErrNotFound", IDs(named), namedErr, hostErr)
		}
	})
}

type fixture struct {
	a, b           knowledge.Namespace
	scopeA, scopeB brain.Scope
	docA, docB     uuid.UUID
	chunkA, chunkB uuid.UUID
}

// arrange writes one Document with one Chunk per tenant into a store that
// embeds with emb. Both carry the same path property and text, so only the
// scope tells them apart.
func arrange(t *testing.T, newStore func(t *testing.T, emb brain.Embedder) brain.Store, emb *Embedder) (context.Context, brain.Store, fixture) {
	t.Helper()
	ctx := t.Context()
	var e brain.Embedder
	if emb != nil {
		e = emb
	}
	s := newStore(t, e)
	f := fixture{
		a: knowledge.Namespace{{Name: "org", Value: "a"}},
		b: knowledge.Namespace{{Name: "org", Value: "b"}},
	}
	f.scopeA, f.scopeB = Scope(t, f.a), Scope(t, f.b)
	for _, tenant := range []struct {
		ns    knowledge.Namespace
		doc   *uuid.UUID
		chunk *uuid.UUID
		title string
	}{{f.a, &f.docA, &f.chunkA, "doc a"}, {f.b, &f.docB, &f.chunkB, "doc b"}} {
		doc := newDoc(tenant.ns, tenant.title)
		chunk := Chunk(doc, "shared roadmap text", 0)
		_, err := s.PutTree(ctx, Scope(t, tenant.ns), indexed(doc), Parts(chunk))
		must(t, err)
		*tenant.doc, *tenant.chunk = doc.ID, chunk.ID
	}
	return ctx, s, f
}

func newDoc(ns knowledge.Namespace, title string) brain.Object {
	now := time.Now().UTC()
	return brain.Object{
		ID: uuid.New(), Kind: "Document", Title: title, Namespace: ns,
		Properties: map[string]any{brain.PropVFSPath: "/shared.md"}, CreatedAt: now, UpdatedAt: now,
	}
}

// Chunk is a part of parent at position, indexed by its content, as
// Engine hands it to PutTree.
func Chunk(parent brain.Object, content string, position int) brain.Indexed {
	return brain.Indexed{Object: brain.Object{
		ID: uuid.New(), Kind: "Chunk", Title: "chunk", Content: content, Namespace: parent.Namespace,
		Readers: parent.Readers, ParentID: &parent.ID, Position: new(position), Properties: map[string]any{},
		CreatedAt: parent.CreatedAt, UpdatedAt: parent.UpdatedAt,
	}, Text: content}
}

func indexed(obj brain.Object) brain.Indexed {
	return brain.Indexed{Object: obj, Text: obj.Title}
}

// Parts yields in as PutTree parts.
func Parts(in ...brain.Indexed) iter.Seq2[brain.Indexed, error] {
	return func(yield func(brain.Indexed, error) bool) {
		for _, p := range in {
			if !yield(p, nil) {
				return
			}
		}
	}
}

func contents(objs []brain.Object) []string {
	out := make([]string, len(objs))
	for i, o := range objs {
		out[i] = o.Content
	}
	return out
}

func objectIDs(objs []brain.Object) []uuid.UUID {
	out := make([]uuid.UUID, len(objs))
	for i, o := range objs {
		out[i] = o.ID
	}
	return out
}

// IDs are the ids of hits, in order.
func IDs(hits []brain.ScoredID) []uuid.UUID {
	out := make([]uuid.UUID, len(hits))
	for i, h := range hits {
		out[i] = h.ID
	}
	return out
}

func sortedIDs(in []uuid.UUID) []uuid.UUID {
	return slices.SortedFunc(slices.Values(in), func(a, b uuid.UUID) int { return strings.Compare(a.String(), b.String()) })
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// treeParts is id's record's parts under scope.
func treeParts(ctx context.Context, s brain.Store, scope brain.Scope, id uuid.UUID) []brain.Object {
	t, _ := s.GetTree(ctx, scope, id, brain.PartQuery{})
	return t.Parts
}

// Namespace parses nv into a namespace, failing the test when it is invalid.
func Namespace(t testing.TB, nv ...string) knowledge.Namespace {
	t.Helper()
	ns, err := knowledge.ParseNamespace(nv...)
	if err != nil {
		t.Fatal(err)
	}
	return ns
}

// Filter decodes m into a filter, failing the test when it is invalid.
func Filter(t testing.TB, m map[string]any) brain.Filter {
	t.Helper()
	f, err := brain.DecodeFilter(m)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// plan is f's open-mode plan.
func plan(t testing.TB, f brain.Filter) brain.FilterPlan {
	t.Helper()
	p, err := f.Plan(nil)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// Put writes obj straight to s under obj's own namespace, indexed by its text.
func Put(ctx context.Context, s brain.Store, obj brain.Object) error {
	scope, err := brain.NewScope(obj.Namespace, nil, "")
	if err != nil {
		return err
	}
	_, err = s.Put(ctx, scope, brain.Indexed{Object: obj, Text: obj.IndexText()})
	return err
}

// Scope is the scope of ns for principals, failing the test when ns is
// invalid.
func Scope(t testing.TB, ns knowledge.Namespace, principals ...string) brain.Scope {
	t.Helper()
	scope, err := brain.NewScope(ns, principals, "")
	if err != nil {
		t.Fatal(err)
	}
	return scope
}
