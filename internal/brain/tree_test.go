package brain_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/brain/storetest"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// TestEngine_putTreeHoldsAFewBatchesWhateverTheTreeSize: a tree of 1000 new
// parts is read at most one batch per embedding slot, plus the one it fills,
// ahead of the embedder, and every part is embedded and stored in order.
func TestEngine_putTreeHoldsAFewBatchesWhateverTheTreeSize(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	emb := &storetest.Embedder{}
	const batch, slots, total = 4, 2, 1000
	store := embeddingStore(brain.Embedding{Embedder: emb, BatchSize: batch, Concurrency: slots})
	eng, err := brain.NewEngine(store)
	if err != nil {
		t.Fatal(err)
	}
	scope := brain.Scope{Namespace: tenant(t)}
	var held int
	parts := func(yield func(brain.Object, error) bool) {
		for i := range total {
			held = max(held, i-emb.Texts())
			if !yield(brain.Object{Kind: "Chunk", Content: fmt.Sprintf("part %d", i)}, nil) {
				return
			}
		}
	}

	doc, err := eng.PutTree(ctx, scope, brain.Object{Kind: "Document", Title: "big"}, parts)
	kidsTree, treeErr := store.GetTree(ctx, scope, doc.ID, brain.PartQuery{})
	kids := kidsTree.Parts

	if err != nil || treeErr != nil {
		t.Fatalf("put tree = %v, get tree = %v", err, treeErr)
	}
	if held > batch*(slots+1) {
		t.Errorf("parts held before embedding = %d, want at most %d", held, batch*(slots+1))
	}
	if len(kids) != total || kids[0].Content != "part 0" || kids[total-1].Content != fmt.Sprintf("part %d", total-1) {
		t.Errorf("children = %d, want %d in order", len(kids), total)
	}
}

// TestEngine_putTreeFailsOnABadPartOrSourceAndKeepsThePreviousTree: a part
// of an unknown kind, a failed read of the parts, or an embedder that answers
// short fails the tree write and leaves the previous tree as it was.
func TestEngine_putTreeFailsOnABadPartOrSourceAndKeepsThePreviousTree(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	scope := brain.Scope{Namespace: storetest.Namespace(t, "org", "a")}
	failing := func(yield func(brain.Object, error) bool) {
		if yield(brain.Object{Kind: "Chunk", Content: "first"}, nil) {
			yield(brain.Object{}, errors.New("disk read failed"))
		}
	}
	catalog := brain.WithKinds(knowledge.KindSpec{Kind: "Document", IsParent: true}, knowledge.KindSpec{Kind: "Chunk", IsPart: true})

	emb := embedFunc(func(_ context.Context, texts []string) ([][]float32, error) {
		n := len(texts)
		for _, text := range texts {
			if strings.Contains(text, "short") {
				n--
			}
		}
		return repeatVector([]float32{1, 0}, n), nil
	})

	for name, tc := range map[string]struct {
		opts  []brain.EngineOption
		title string
		parts iter.Seq2[brain.Object, error]
		want  string
	}{
		"a source read error":                 {nil, "v2", failing, "disk read failed"},
		"a parent the embedder answers short": {nil, "short v2", brain.Parts(brain.Object{Kind: "Chunk", Content: "x"}), "returned 0 vectors for 1 texts"},
		"a part of an unknown kind":           {[]brain.EngineOption{catalog}, "v2", brain.Parts(brain.Object{Kind: "Unknown", Content: "x"}), "Unknown"},
	} {
		store := embeddingStore(brain.Embedding{Embedder: emb})
		eng, err := brain.NewEngine(store, tc.opts...)
		if err != nil {
			t.Fatal(err)
		}
		doc, err := eng.PutTree(ctx, scope, brain.Object{Kind: "Document", Title: "v1"}, brain.Parts(brain.Object{Kind: "Chunk", Content: "kept"}))
		if err != nil {
			t.Fatal(err)
		}
		renamed := doc
		renamed.Title = tc.title

		_, err = eng.PutTree(ctx, scope, renamed, tc.parts)
		kidsTree, _ := store.GetTree(ctx, scope, doc.ID, brain.PartQuery{})
		kids := kidsTree.Parts
		parent, _ := store.Get(ctx, scope, doc.ID)

		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: put tree = %v, want %q", name, err, tc.want)
		}
		if len(kids) != 1 || kids[0].Content != "kept" || parent.Title != "v1" {
			t.Errorf("%s: parent %q, parts %v, want the previous tree", name, parent.Title, kids)
		}
	}
}
