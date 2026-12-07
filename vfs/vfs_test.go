package vfs_test

import (
	"archive/zip"
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/ryanaldo34/tacklr/vfs"
)

// wordDocument is a Word document whose body is the WordprocessingML
// paragraphs of body.
func wordDocument(t *testing.T, body string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	w, err := zw.Create("word/document.xml")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(w, `<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:body>`+body+`</w:body></w:document>`); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// TestMountSession_aSecondSessionReadsWhatTheFirstWrote: two sessions over
// one local directory share its files.
func TestMountSession_aSecondSessionReadsWhatTheFirstWrote(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	tree := vfs.Tree(vfs.At("work", vfs.Local(t.TempDir())))
	first, err := tree(ctx, "sess-1", vfs.Request{})
	if err != nil {
		t.Fatal(err)
	}
	second, err := tree(ctx, "sess-2", vfs.Request{})
	if err != nil {
		t.Fatal(err)
	}

	writeErr := first.Route(ctx, "/workspace/work/hello.go").WriteFile(ctx, []byte("package main\n"))
	got, readErr := second.Route(ctx, "/workspace/work/hello.go").ReadFile(ctx)

	if writeErr != nil || readErr != nil || string(got) != "package main\n" {
		t.Fatalf("write = %v, second session read = %q %v", writeErr, got, readErr)
	}
}

// A route refuses an empty or NUL path. A session with no members lists
// nothing at / and mounts no other path.
func TestMountSession_withNoMembersRejectsBadPaths(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	ms, err := vfs.Tree()(ctx, "s", vfs.Request{})
	if err != nil {
		t.Fatal(err)
	}
	if ents, err := ms.Route(ctx, "/").ReadDir(ctx); err != nil || len(ents) != 0 {
		t.Fatalf("list / of an empty session = %+v err=%v", ents, err)
	}
	if _, err := ms.Route(ctx, "/workspace/x").Stat(ctx); !errors.Is(err, vfs.ErrNotMounted) {
		t.Fatalf("stat in an empty session = %v, want ErrNotMounted", err)
	}
	if _, err := ms.Route(ctx, "").Stat(ctx); !errors.Is(err, vfs.ErrInvalidPath) {
		t.Fatalf("empty path: %v", err)
	}
	if _, err := ms.Route(ctx, "/has\x00x").Stat(ctx); !errors.Is(err, vfs.ErrInvalidPath) {
		t.Fatalf("nul path: %v", err)
	}
}
