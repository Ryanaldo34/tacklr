package vfsindex_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfsindex"
)

func treeLocal(t *testing.T, members ...vfs.Member) *vfs.MountSession {
	t.Helper()
	ms, err := vfs.Tree(members...)(context.Background(), t.Name(), vfs.Request{})
	if err != nil {
		t.Fatal(err)
	}
	return ms
}

// tinyChunks makes a few short lines span several chunks.
var tinyChunks = vfsindex.ChunkSizes{Min: 8, Avg: 16, Max: 32}

// TestNewMountIndexer_needsASessionAnEngineAndANamespace: an indexer
// without a mount session, a brain engine or a scope namespace does not
// build.
func TestNewMountIndexer_needsASessionAnEngineAndANamespace(t *testing.T) {
	t.Parallel()
	h := newHarness(t)

	_, noSession := vfsindex.NewMountIndexer(nil, h.eng, h.idx.Scope)
	_, noEngine := vfsindex.NewMountIndexer(h.ms, nil, h.idx.Scope)
	_, noNamespace := vfsindex.NewMountIndexer(h.ms, h.eng, brain.Scope{})

	if noSession == nil || noEngine == nil || noNamespace == nil {
		t.Fatalf("session = %v, engine = %v, namespace = %v, want each refused", noSession, noEngine, noNamespace)
	}
}

// TestMountIndexer_indexesAFileSoSearchFindsItsDocument: an indexed file is
// a Document at its path whose chunks hold the file, and a search for a
// word in it finds the Document.
func TestMountIndexer_indexesAFileSoSearchFindsItsDocument(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	h := newHarness(t)
	const vpath = "/workspace/work/note.txt"
	body := "alpha line\nbeta TODO findme\ngamma line\ndelta line\n"
	h.write(t, "note.txt", body)

	res, err := h.idx.IndexPath(ctx, vpath)

	if err != nil || res != vfsindex.PathIndexed {
		t.Fatalf("index = %q %v", res, err)
	}
	doc, err := h.eng.Get(ctx, h.idx.Scope, h.idx.DocumentID(vpath))
	if err != nil || doc.Properties[vfsindex.PropVFSPath] != vpath {
		t.Fatalf("document = %+v %v, want one at %s", doc, err, vpath)
	}
	if h.stored(vpath) != strings.TrimSuffix(body, "\n") {
		t.Fatalf("chunks = %q, want the file", h.stored(vpath))
	}
	page, err := h.eng.Search(ctx, h.idx.Scope, brain.SearchRequest{Query: "findme"})
	if hits := slices.Collect(page.Results.Objects()); err != nil || len(hits) == 0 || hits[0].ID != doc.ID {
		t.Fatalf("search = %+v %v, want the document", hits, err)
	}
}

// TestMountIndexer_skipsAFileWhoseVersionIsIndexed: an index of a file
// whose version is already indexed is skipped, by path or by its stat, and
// a stat with no version always reads.
func TestMountIndexer_skipsAFileWhoseVersionIsIndexed(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	h := newHarness(t)
	const vpath = "/workspace/work/a.txt"
	h.write(t, "a.txt", "hello searchable-phrase\n")
	if _, err := h.idx.IndexPath(ctx, vpath); err != nil {
		t.Fatal(err)
	}
	st, err := h.ms.Route(ctx, vpath).Stat(ctx)
	if err != nil {
		t.Fatal(err)
	}

	byPath, pathErr := h.idx.IndexPath(ctx, vpath)
	byStat, statErr := h.idx.IndexFile(ctx, vpath, st)
	st.Version = ""
	noVersion, noVersionErr := h.idx.IndexFile(ctx, vpath, st)

	if pathErr != nil || statErr != nil || byPath != vfsindex.PathSkipped || byStat != vfsindex.PathSkipped {
		t.Fatalf("by path = %q %v, by stat = %q %v, want skipped", byPath, pathErr, byStat, statErr)
	}
	if noVersionErr != nil || noVersion != vfsindex.PathIndexed {
		t.Fatalf("a stat with no version = %q %v, want indexed", noVersion, noVersionErr)
	}
}

// TestMountIndexer_aRewriteReindexes: an index after the file changes
// replaces its chunks with the new text.
func TestMountIndexer_aRewriteReindexes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	h := newHarness(t)
	h.idx.Chunking = tinyChunks
	const vpath = "/workspace/work/note.txt"
	h.write(t, "note.txt", "alpha line\nbeta line\ngamma line\n")
	if _, err := h.idx.IndexPath(ctx, vpath); err != nil {
		t.Fatal(err)
	}
	h.write(t, "note.txt", "rewritten uniquephrase\n")

	res, err := h.idx.IndexPath(ctx, vpath)

	if err != nil || res != vfsindex.PathIndexed || h.stored(vpath) != "rewritten uniquephrase" {
		t.Fatalf("reindex = %q %v, chunks %q, want the rewrite", res, err, h.stored(vpath))
	}
}

// TestMountIndexer_anEditToOneSectionKeepsTheOtherSectionsChunks: a
// Markdown edit gives the edited section a new chunk and a new source
// version, and the other sections keep theirs.
func TestMountIndexer_anEditToOneSectionKeepsTheOtherSectionsChunks(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	h := newHarness(t)
	const vpath = "/workspace/work/guide.md"
	sections := func() (map[string]uuid.UUID, string) {
		t.Helper()
		kids, err := listChildren(ctx, h.eng, h.idx.Scope, h.idx.DocumentID(vpath))
		if err != nil {
			t.Fatal(err)
		}
		ids := map[string]uuid.UUID{}
		for _, k := range kids {
			obj, err := h.eng.Get(ctx, h.idx.Scope, k.ID)
			if err != nil {
				t.Fatal(err)
			}
			ids[obj.Properties[vfsindex.PropBlockID].(string)] = obj.ID
		}
		doc, err := h.eng.Get(ctx, h.idx.Scope, h.idx.DocumentID(vpath))
		if err != nil {
			t.Fatal(err)
		}
		version, _ := doc.Properties[vfsindex.PropSourceVersion].(string)
		return ids, version
	}
	h.write(t, "guide.md", "intro line\n\n# Title\n\n## Install\n\npip install x\n\n## API\n\ncall me\n")
	if _, err := h.idx.IndexPath(ctx, vpath); err != nil {
		t.Fatal(err)
	}
	before, beforeVersion := sections()
	h.write(t, "guide.md", "intro line\n\n# Title\n\n## Install\n\npip install y\n\n## API\n\ncall me\n")

	_, err := h.idx.IndexPath(ctx, vpath)
	after, afterVersion := sections()

	if err != nil || afterVersion == "" || afterVersion == beforeVersion {
		t.Fatalf("reindex = %v, source version %q -> %q, want a new version", err, beforeVersion, afterVersion)
	}
	if after["title/install"] == before["title/install"] || after["title/api"] != before["title/api"] || after["preamble"] != before["preamble"] {
		t.Fatalf("chunks %v -> %v, want only the install section new", before, after)
	}
}

// TestMountIndexer_aRemovedFileIsUnindexed: an index of a path whose file
// is gone removes its Document.
func TestMountIndexer_aRemovedFileIsUnindexed(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	h := newHarness(t)
	const vpath = "/workspace/work/note.txt"
	h.write(t, "note.txt", "soon gone\n")
	if _, err := h.idx.IndexPath(ctx, vpath); err != nil {
		t.Fatal(err)
	}
	if err := h.ms.Route(ctx, vpath).Remove(ctx); err != nil {
		t.Fatal(err)
	}

	res, err := h.idx.IndexPath(ctx, vpath)
	_, getErr := h.eng.Get(ctx, h.idx.Scope, h.idx.DocumentID(vpath))

	if err != nil || res != vfsindex.PathRemoved || !errors.Is(getErr, brain.ErrNotFound) {
		t.Fatalf("index = %q %v, then get = %v, want removed", res, err, getErr)
	}
}

// TestMountIndexer_skipsWhatIsNotTextOrNotIndexed: an image, text or
// Markdown with a NUL byte or invalid UTF-8, and a file on a NotIndexed
// member are skipped, and a directory is a directory.
func TestMountIndexer_skipsWhatIsNotTextOrNotIndexed(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		file string
		body []byte
		want vfsindex.PathIndexResult
	}{
		"an image":                      {"work/x.png", []byte{0x89, 'P', 'N', 'G'}, vfsindex.PathSkipped},
		"text with a NUL":               {"work/binlike.txt", []byte("ok\x00null"), vfsindex.PathSkipped},
		"Markdown with a NUL":           {"work/binlike.md", []byte("# Head\n\nok\x00null"), vfsindex.PathSkipped},
		"text that is not UTF-8":        {"work/noutf8.txt", bytes.Repeat([]byte{0x80}, 600), vfsindex.PathSkipped},
		"Markdown that is not UTF-8":    {"work/noutf8.md", bytes.Repeat([]byte{0x80}, 600), vfsindex.PathSkipped},
		"a file on a NotIndexed member": {"off/hidden.txt", []byte("hidden-none-token\n"), vfsindex.PathSkipped},
		"a directory":                   {"work/dir/", nil, vfsindex.PathDirectory},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			h := newHarness(t)
			vpath := "/workspace/" + strings.TrimSuffix(c.file, "/")
			if strings.HasSuffix(c.file, "/") {
				if err := h.ms.Route(ctx, vpath).MkdirAll(ctx); err != nil {
					t.Fatal(err)
				}
			} else if err := h.ms.Route(ctx, vpath).WriteFile(ctx, c.body); err != nil {
				t.Fatal(err)
			}
			st, err := h.ms.Route(ctx, vpath).Stat(ctx)
			if err != nil {
				t.Fatal(err)
			}

			byPath, pathErr := h.idx.IndexPath(ctx, vpath)
			byStat, statErr := h.idx.IndexFile(ctx, vpath, st)

			if pathErr != nil || statErr != nil || byPath != c.want || byStat != c.want {
				t.Fatalf("by path = %q %v, by stat = %q %v, want %q", byPath, pathErr, byStat, statErr, c.want)
			}
		})
	}
}

// TestMountIndexer_refusesARelativePathAndAnEndedContext: every call fails
// for a path that is not absolute, and for a context that ended.
func TestMountIndexer_refusesARelativePathAndAnEndedContext(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	h := newHarness(t)
	h.write(t, "a.txt", "text\n")
	st, err := h.ms.Route(ctx, "/workspace/work/a.txt").Stat(ctx)
	if err != nil {
		t.Fatal(err)
	}
	calls := map[string]func(context.Context, string) error{
		"IndexPath":   func(ctx context.Context, p string) error { _, err := h.idx.IndexPath(ctx, p); return err },
		"IndexFile":   func(ctx context.Context, p string) error { _, err := h.idx.IndexFile(ctx, p, st); return err },
		"UnindexPath": func(ctx context.Context, p string) error { _, err := h.idx.UnindexPath(ctx, p); return err },
	}

	for name, call := range calls {
		relativeErr := call(ctx, "relative")
		canceledErr := call(canceled, "/workspace/work/a.txt")

		if relativeErr == nil || !errors.Is(canceledErr, context.Canceled) {
			t.Errorf("%s: relative = %v, canceled = %v", name, relativeErr, canceledErr)
		}
	}
}

// TestMountIndexer_zeroSettingsTakeTheDefaultsAndALongFileIndexesItsPrefix:
// an indexer with no chunk sizes, byte limit or kinds indexes with the
// defaults, and a file over MaxIndexBytes indexes its first bytes.
func TestMountIndexer_zeroSettingsTakeTheDefaultsAndALongFileIndexesItsPrefix(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	h := newHarness(t)
	h.idx.Chunking, h.idx.MaxIndexBytes, h.idx.DocumentKind, h.idx.ChunkKind = vfsindex.ChunkSizes{}, 0, "", ""
	h.write(t, "a.txt", "hello defaults\n")
	if res, err := h.idx.IndexPath(ctx, "/workspace/work/a.txt"); err != nil || res != vfsindex.PathIndexed {
		t.Fatalf("index with defaults = %q %v", res, err)
	}
	h.idx.MaxIndexBytes, h.idx.Chunking = 32, tinyChunks
	h.write(t, "long.txt", "head-unique-token\n"+strings.Repeat("wordline\n", 40)+"tail-unique-token\n")

	res, err := h.idx.IndexPath(ctx, "/workspace/work/long.txt")

	stored := h.stored("/workspace/work/long.txt")
	if err != nil || res != vfsindex.PathIndexed || !strings.Contains(stored, "head-unique-token") || strings.Contains(stored, "tail-unique-token") {
		t.Fatalf("index = %q %v, chunks %q, want the head only", res, err, stored)
	}
}
