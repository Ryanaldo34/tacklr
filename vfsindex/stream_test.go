package vfsindex_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/brain/storetest"
	"github.com/ryanaldo34/tacklr/internal/testdrive"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
	"github.com/ryanaldo34/tacklr/vfsindex"
)

// hookEmbedder is a host embedder that runs hook once, the first time it
// embeds a text that contains trigger. An empty trigger fires on the first
// call.
type hookEmbedder struct {
	storetest.Embedder
	trigger string
	hook    func()
	fired   atomic.Bool
}

func (e *hookEmbedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	if e.hook != nil && slices.ContainsFunc(texts, func(s string) bool { return strings.Contains(s, e.trigger) }) && e.fired.CompareAndSwap(false, true) {
		e.hook()
	}
	return e.Embedder.Embed(ctx, texts)
}

// harness indexes the local mount /workspace/work, beside the NotIndexed
// local mount /workspace/off, into a fresh engine.
type harness struct {
	dir   string
	ms    *vfs.MountSession
	idx   *vfsindex.MountIndexer
	eng   *brain.Engine
	store *brain.MemoryStore
	emb   *hookEmbedder
}

func newHarness(t *testing.T, opts ...brain.EngineOption) harness {
	t.Helper()
	dir := t.TempDir()
	ms := treeLocal(t, vfs.At("work", vfs.Local(dir)), vfs.At("off", vfs.Local(t.TempDir())).NotIndexed())
	emb := &hookEmbedder{}
	// One text a batch: chunks embed while the file is still read.
	store := brain.NewMemoryStore(brain.WithMemoryEmbedding(brain.Embedding{Embedder: emb, BatchSize: 1}))
	eng, err := brain.NewEngine(store, opts...)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := vfsindex.NewMountIndexer(ms, eng, brain.Scope{Namespace: storetest.Namespace(t, "id", uuid.NewString())})
	if err != nil {
		t.Fatal(err)
	}
	return harness{dir: dir, ms: ms, idx: idx, eng: eng, store: store, emb: emb}
}

// write stores body at /workspace/work/name.
func (h harness) write(t *testing.T, name, body string) {
	t.Helper()
	if err := h.ms.Route(t.Context(), "/workspace/work/"+name).WriteFile(t.Context(), []byte(body)); err != nil {
		t.Fatal(err)
	}
}

// stored is the indexed text of vpath's chunks in order.
func (h harness) stored(vpath string) string {
	tree, _ := h.store.GetTree(context.Background(), h.idx.Scope, h.idx.DocumentID(vpath), 0)
	return joinStored(tree.Parts)
}

func numberedLines(n int) string {
	var b strings.Builder
	for i := 1; i <= n; i++ {
		fmt.Fprintf(&b, "line %03d records a distinct fact about topic %d\n", i, i*7)
	}
	return b.String()
}

func TestMountIndexer_anEditReembedsOnlyTheChunksAroundIt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	h := newHarness(t)
	const vpath = "/workspace/work/big.txt"
	body := numberedLines(400)
	h.write(t, "big.txt", body)
	if _, err := h.idx.IndexPath(ctx, vpath); err != nil {
		t.Fatal(err)
	}
	first := h.emb.Take()
	edited := "inserted-needle line at the top\n" + body
	h.write(t, "big.txt", edited)

	_, err := h.idx.IndexPath(ctx, vpath)
	second := h.emb.Take()
	kids, _ := h.store.GetTree(ctx, h.idx.Scope, h.idx.DocumentID(vpath), 0)
	page, _ := h.eng.Search(ctx, h.idx.Scope, brain.SearchRequest{Query: "inserted-needle"})
	hits := slices.Collect(page.Results.Objects())

	if err != nil || first < 8 {
		t.Fatalf("index = %v, first run embedded %d texts, want one per chunk", err, first)
	}
	// The parent, the chunk with the new line, and at most one neighbor.
	if second > 3 {
		t.Errorf("edit embedded %d texts of %d, want at most 3", second, first)
	}
	if joinStored(kids.Parts) != strings.TrimSuffix(edited, "\n") {
		t.Errorf("chunks no longer cover the file in order")
	}
	if end := kids.Parts[len(kids.Parts)-1].Properties[vfsindex.PropEndLine]; end != float64(401) {
		t.Errorf("last chunk ends at line %v, want 401 after the insert", end)
	}
	if len(hits) == 0 || hits[0].ID != h.idx.DocumentID(vpath) {
		t.Errorf("search for the inserted line = %v", hits)
	}
}

func TestMountIndexer_aReindexThatAnotherIndexerCommitsFirstIsRetried(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	h := newHarness(t)
	const vpath = "/workspace/work/a.txt"
	h.write(t, "a.txt", numberedLines(100))
	latest := "rewritten while it was read\n" + numberedLines(50)
	// While the first index embeds its chunks, the file changes and another
	// index commits.
	h.emb.trigger = "records"
	h.emb.hook = func() {
		h.write(t, "a.txt", latest)
		if _, err := h.idx.IndexPath(ctx, vpath); err != nil {
			t.Errorf("inner index: %v", err)
		}
	}

	_, err := h.idx.IndexPath(ctx, vpath)

	if err != nil {
		t.Fatalf("index after another indexer committed first = %v, want a retry", err)
	}
	if h.stored(vpath) != strings.TrimSuffix(latest, "\n") {
		t.Errorf("chunks after the retry do not hold the latest text")
	}
}

// TestMountIndexer_aCollaboratorErrorFailsTheIndexAndKeepsThePreviousOne:
// an index fails with the error of the mount, the brain, the chunker or the
// host's funcs it called, and an index that fails keeps the chunks of the
// version before while the file is there.
func TestMountIndexer_aCollaboratorErrorFailsTheIndexAndKeepsThePreviousOne(t *testing.T) {
	t.Parallel()
	small := "# Small\n\nshort body\n"
	big := "# Big\n\n" + strings.Repeat("section body words\n", 20)
	failOn := func(op brain.AuditOp) brain.EngineOption {
		return brain.WithAudit(func(_ context.Context, ev brain.AuditEvent) error {
			if ev.Op == op {
				return errors.New("audit sink down")
			}
			return nil
		})
	}
	chmod := func(t *testing.T, h harness, name string) {
		t.Helper()
		if err := os.Chmod(filepath.Join(h.dir, name), 0); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(filepath.Join(h.dir, name), 0o755) })
	}
	unknownKind := func(t *testing.T, _ context.CancelFunc, h harness) {
		if err := h.eng.ApplyKinds(t.Context(), vfsindex.MountIndexKinds()...); err != nil {
			t.Fatal(err)
		}
		h.idx.ChunkKind, h.idx.Chunking = "Unregistered", tinyChunks
	}
	for name, tc := range map[string]struct {
		file, body string
		opts       []brain.EngineOption
		arrange    func(*testing.T, context.CancelFunc, harness)
		op         func(*testing.T, context.Context, harness, string) error
		want       string
	}{
		"a file that cannot be opened":        {file: "a.txt", arrange: func(t *testing.T, _ context.CancelFunc, h harness) { chmod(t, h, "a.txt") }, want: vfs.ErrPermission.Error()},
		"a Markdown file that cannot be read": {file: "guide.md", body: big, arrange: func(t *testing.T, _ context.CancelFunc, h harness) { chmod(t, h, "guide.md") }, want: vfs.ErrPermission.Error()},
		"a directory that cannot be listed":   {file: "d/a.txt", arrange: func(t *testing.T, _ context.CancelFunc, h harness) { chmod(t, h, "d") }, want: vfs.ErrPermission.Error()},
		"a body the server cuts in the middle": {file: "a.txt", op: func(t *testing.T, ctx context.Context, h harness, _ string) error {
			body := strings.Repeat("a line of text to index\n", 1<<15)
			fx := testdrive.Tree()
			fx.Add("root-b", vfs.DriveMeta{ID: "log", Name: "log.txt", MimeType: "text/plain", Size: int64(len(body))}, []byte(body))
			fx.Fail(testdrive.Fault{Call: "files.media", ID: "log", Cut: true})
			ms, err := vfs.Tree(vfs.At("notes", testdrive.Open(t, fx, nil)))(ctx, t.Name(), vfs.Request{Bindings: []mount.Binding{{
				Provider: "notes", Params: map[string]string{mount.ParamFolderID: "root-b"}, Auth: mount.Credential{Token: "t"},
			}}})
			if err != nil {
				t.Fatal(err)
			}
			h.idx.VFS = ms
			_, err = h.idx.IndexPath(ctx, "/workspace/notes/log.txt")
			return err
		}, want: "unexpected EOF"},
		"chunk sizes out of order": {file: "a.txt", arrange: func(_ *testing.T, _ context.CancelFunc, h harness) {
			h.idx.Chunking = vfsindex.ChunkSizes{Min: 64, Avg: 32}
		}, want: "Min < Avg <= Max"},
		"a readers func that fails": {file: "a.txt", arrange: func(_ *testing.T, _ context.CancelFunc, h harness) {
			h.idx.Readers = func(context.Context, string, vfs.FileInfo) ([]string, error) {
				return nil, errors.New("sharing refused")
			}
		}, want: "readers for /workspace/work/a.txt: sharing refused"},
		// The parent embeds first, so the read finds the context ended.
		"the caller cancels before the read": {file: "a.txt", arrange: func(_ *testing.T, cancel context.CancelFunc, h harness) { h.emb.hook = cancel }, want: "context canceled"},
		"the caller cancels while chunks embed": {file: "a.txt", arrange: func(_ *testing.T, cancel context.CancelFunc, h harness) {
			h.emb.trigger, h.emb.hook = "records", cancel
		}, want: "context canceled"},
		"the caller cancels before a big section is read": {file: "guide.md", body: big, arrange: func(_ *testing.T, cancel context.CancelFunc, h harness) {
			h.idx.Chunking, h.emb.hook = tinyChunks, cancel
		}, want: "context canceled"},
		"an unknown chunk kind":                    {file: "a.txt", arrange: unknownKind, want: "Unregistered"},
		"a small section of an unknown chunk kind": {file: "guide.md", body: small, arrange: unknownKind, want: "Unregistered"},
		"a big section of an unknown chunk kind":   {file: "guide.md", body: big, arrange: unknownKind, want: "Unregistered"},
		"a version check the brain refuses":        {file: "a.txt", opts: []brain.EngineOption{failOn(brain.AuditRead)}, want: "audit sink down"},
		"a removal the brain refuses": {file: "a.txt", opts: []brain.EngineOption{failOn(brain.AuditDelete)}, op: func(t *testing.T, ctx context.Context, h harness, vpath string) error {
			if err := h.ms.Route(ctx, vpath).Remove(ctx); err != nil {
				t.Fatal(err)
			}
			_, err := h.idx.IndexPath(ctx, vpath)
			return err
		}, want: "audit sink down"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			h := newHarness(t, tc.opts...)
			vpath := "/workspace/work/" + tc.file
			if err := h.ms.Route(ctx, path.Dir(vpath)).MkdirAll(ctx); err != nil {
				t.Fatal(err)
			}
			h.write(t, tc.file, numberedLines(100))
			if _, err := h.idx.IndexPath(ctx, vpath); err != nil {
				t.Fatal(err)
			}
			before := h.stored(vpath)
			h.write(t, tc.file, cmp.Or(tc.body, numberedLines(3000)))
			if tc.arrange != nil {
				tc.arrange(t, cancel, h)
			}
			op := tc.op
			if op == nil {
				op = func(_ *testing.T, ctx context.Context, h harness, vpath string) error {
					_, err := h.idx.IndexPath(ctx, vpath)
					return err
				}
			}

			err := op(t, ctx, h, vpath)

			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("index = %v, want %q", err, tc.want)
			}
			if _, statErr := os.Stat(filepath.Join(h.dir, tc.file)); statErr == nil && h.stored(vpath) != before {
				t.Errorf("the previous chunks of a file that is still there were replaced")
			}
		})
	}
}

func joinStored(kids []brain.Object) string {
	parts := make([]string, len(kids))
	for i, k := range kids {
		parts[i] = k.Content
	}
	return strings.Join(parts, "\n")
}
