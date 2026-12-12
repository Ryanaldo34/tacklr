package vfs_test

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr/vfs"
)

// routeOps calls each Route method and returns its error.
var routeOps = map[string]func(context.Context, vfs.Route) error{
	"stat":   func(ctx context.Context, r vfs.Route) error { _, err := r.Stat(ctx); return err },
	"open":   func(ctx context.Context, r vfs.Route) error { _, err := r.Open(ctx); return err },
	"read":   func(ctx context.Context, r vfs.Route) error { _, err := r.ReadFile(ctx); return err },
	"text":   func(ctx context.Context, r vfs.Route) error { _, err := r.ReadText(ctx); return err },
	"list":   func(ctx context.Context, r vfs.Route) error { _, err := r.ReadDir(ctx); return err },
	"write":  func(ctx context.Context, r vfs.Route) error { return r.WriteFile(ctx, []byte("x")) },
	"remove": func(ctx context.Context, r vfs.Route) error { return r.Remove(ctx) },
	"mkdir":  func(ctx context.Context, r vfs.Route) error { return r.MkdirAll(ctx) },
}

// TestRoute_refusesACallBeforeItReachesTheProvider: a Route refuses a
// call whose context ended, a path that is not absolute or holds a NUL or
// that no mount holds, a change on a read-only mount, a change of or file
// call on the mount root, and a write over the cap.
func TestRoute_refusesACallBeforeItReachesTheProvider(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	base := t.TempDir()
	ms, err := vfs.Tree(
		vfs.At("work", vfs.Local(base)),
		vfs.At("ro", vfs.Local(base)).ReadOnly(),
	)(ctx, t.Name(), vfs.Request{})
	if err != nil {
		t.Fatal(err)
	}
	all := slices.Collect(maps.Keys(routeOps))
	for _, c := range []struct {
		name string
		ctx  context.Context
		path string
		ops  []string
		want error
	}{
		{"an ended context", canceled, "/workspace/work/f.txt", all, context.Canceled},
		{"a relative path", ctx, "workspace/work/f.txt", all, vfs.ErrInvalidPath},
		{"a path with a NUL", ctx, "/workspace/work/f\x00.txt", all, vfs.ErrInvalidPath},
		{"a path no mount holds", ctx, "/elsewhere/f.txt", all, vfs.ErrNotMounted},
		{"a change on a read-only mount", ctx, "/workspace/ro/f.txt", []string{"write", "remove", "mkdir"}, vfs.ErrReadOnly},
		{"a change of the mount root", ctx, "/workspace/work", []string{"write", "remove", "mkdir"}, vfs.ErrPermission},
		{"a file call on the mount root", ctx, "/workspace/work", []string{"open", "read", "text"}, vfs.ErrIsDir},
		{"a write over the cap", ctx, "/workspace/work/big", []string{"write big"}, vfs.ErrTooLarge},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ops := maps.Clone(routeOps)
			ops["write big"] = func(ctx context.Context, r vfs.Route) error {
				return r.WriteFile(ctx, make([]byte, vfs.MaxReadFileBytes+1))
			}
			for _, op := range c.ops {
				err := ops[op](c.ctx, ms.Route(c.ctx, c.path))

				if !errors.Is(err, c.want) {
					t.Errorf("%s = %v, want %v", op, err, c.want)
				}
			}
		})
	}
}

// TestRoute_aWholeReadOverTheCapIsTooLarge: a file larger than
// MaxReadFileBytes does not read whole.
func TestRoute_aWholeReadOverTheCapIsTooLarge(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "big.txt"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(filepath.Join(dir, "big.txt"), vfs.MaxReadFileBytes+1); err != nil {
		t.Fatal(err)
	}
	ms, err := vfs.Tree(vfs.At("w", vfs.Local(dir)))(ctx, t.Name(), vfs.Request{})
	if err != nil {
		t.Fatal(err)
	}

	_, err = ms.Route(ctx, "/workspace/w/big.txt").ReadFile(ctx)

	if !errors.Is(err, vfs.ErrTooLarge) {
		t.Fatalf("read = %v, want ErrTooLarge", err)
	}
}

// contractBackend is one fresh, writable mount for a contract case.
type contractBackend struct {
	Session *vfs.MountSession
	// Root is a virtual directory the case may write under. It holds no
	// files the contract writes.
	Root string
}

// runContract runs the contract every built-in backend meets, asserting
// outcomes through the mount session only: what a caller reading and
// writing files observes. newBackend returns a fresh backend for each case,
// and the cases run in parallel, so newBackend must be safe to call from
// many goroutines.
func runContract(t *testing.T, newBackend func(t *testing.T) contractBackend) {
	t.Run("a missing path is not found", func(t *testing.T) {
		t.Parallel()
		ctx, b := t.Context(), newBackend(t)
		route := b.Session.Route(ctx, path.Join(b.Root, "missing.txt"))

		_, statErr := route.Stat(ctx)
		_, openErr := route.Open(ctx)
		_, listErr := route.ReadDir(ctx)
		removeErr := route.Remove(ctx)

		for name, err := range map[string]error{"stat": statErr, "open": openErr, "list": listErr, "remove": removeErr} {
			if !errors.Is(err, vfs.ErrNotExist) {
				t.Errorf("%s = %v, want ErrNotExist", name, err)
			}
		}
	})

	t.Run("a written file reads back with its size, type, version and listing", func(t *testing.T) {
		t.Parallel()
		ctx, b := t.Context(), newBackend(t)
		name := path.Join(b.Root, "note.txt")
		mustWrite(t, b, name, []byte("hello contract\n"))

		got, readErr := b.Session.Route(ctx, name).ReadFile(ctx)
		st, statErr := b.Session.Route(ctx, name).Stat(ctx)
		ents, listErr := b.Session.Route(ctx, b.Root).ReadDir(ctx)

		if readErr != nil || string(got) != "hello contract\n" {
			t.Fatalf("read = %q %v", got, readErr)
		}
		if statErr != nil || st.IsDir || st.Size != int64(len(got)) || st.MediaType != "text/plain" || st.Version == "" {
			t.Fatalf("stat = %+v %v, want a %d-byte text/plain file with a version", st, statErr, len(got))
		}
		if listErr != nil || !slices.ContainsFunc(ents, func(e vfs.DirEntry) bool { return e.Name == "note.txt" && !e.IsDir }) {
			t.Fatalf("listing = %+v %v, want note.txt", ents, listErr)
		}
	})

	t.Run("an overwrite replaces the content and its version", func(t *testing.T) {
		t.Parallel()
		ctx, b := t.Context(), newBackend(t)
		name := path.Join(b.Root, "v.txt")
		stat := func() vfs.FileInfo {
			t.Helper()
			st, err := b.Session.Route(ctx, name).Stat(ctx)
			if err != nil {
				t.Fatal(err)
			}
			return st
		}
		mustWrite(t, b, name, []byte("first, and longer"))

		before, again := stat(), stat()
		mustWrite(t, b, name, []byte("second"))
		after := stat()
		got, readErr := b.Session.Route(ctx, name).ReadFile(ctx)

		if before.Version == "" || again.Version != before.Version {
			t.Fatalf("version of unchanged content = %q, then %q", before.Version, again.Version)
		}
		if after.Version == "" || after.Version == before.Version {
			t.Fatalf("version after a change = %q, before %q", after.Version, before.Version)
		}
		if readErr != nil || string(got) != "second" || after.Size != int64(len("second")) {
			t.Fatalf("read = %q %v, stat = %+v, want the second write", got, readErr, after)
		}
	})

	t.Run("a large file reads at offsets past the read-ahead window and whole", func(t *testing.T) {
		t.Parallel()
		ctx, b := t.Context(), newBackend(t)
		name := path.Join(b.Root, "big.bin")
		want := pattern(5 << 19)
		mustWrite(t, b, name, want)

		f, err := b.Session.Route(ctx, name).Open(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		at := make([]byte, 64)
		off := len(want) - 100
		n, atErr := f.ReadAt(ctx, at, int64(off))
		whole, readErr := b.Session.Route(ctx, name).ReadFile(ctx)

		if atErr != nil || !bytes.Equal(at[:n], want[off:off+64]) {
			t.Fatalf("ReadAt(%d) = %d bytes, err=%v", off, n, atErr)
		}
		if readErr != nil || !bytes.Equal(whole, want) {
			t.Fatalf("whole read = %d bytes, err=%v", len(whole), readErr)
		}
	})

	t.Run("a directory lists its children, is no file and keeps them from a remove", func(t *testing.T) {
		t.Parallel()
		ctx, b := t.Context(), newBackend(t)
		dir := path.Join(b.Root, "folder")
		mustMkdir(t, b, dir)
		mustWrite(t, b, path.Join(dir, "child.txt"), []byte("child"))

		st, statErr := b.Session.Route(ctx, dir).Stat(ctx)
		_, openErr := b.Session.Route(ctx, dir).Open(ctx)
		ents, listErr := b.Session.Route(ctx, dir).ReadDir(ctx)
		removeErr := b.Session.Route(ctx, dir).Remove(ctx)

		if statErr != nil || !st.IsDir || st.Version != "" {
			t.Fatalf("stat = %+v %v, want a directory without a version", st, statErr)
		}
		if !errors.Is(openErr, vfs.ErrIsDir) {
			t.Fatalf("open = %v, want ErrIsDir", openErr)
		}
		if listErr != nil || len(ents) != 1 || ents[0].Name != "child.txt" || ents[0].IsDir {
			t.Fatalf("listing = %+v %v, want [child.txt]", ents, listErr)
		}
		if !errors.Is(removeErr, vfs.ErrNotEmpty) {
			t.Fatalf("remove of a directory with an entry = %v, want ErrNotEmpty", removeErr)
		}
	})

	t.Run("an empty file reads back empty", func(t *testing.T) {
		t.Parallel()
		ctx, b := t.Context(), newBackend(t)
		name := path.Join(b.Root, "empty.txt")
		mustWrite(t, b, name, nil)

		got, readErr := b.Session.Route(ctx, name).ReadFile(ctx)
		st, statErr := b.Session.Route(ctx, name).Stat(ctx)

		if readErr != nil || len(got) != 0 || statErr != nil || st.IsDir || st.Size != 0 {
			t.Fatalf("read = %q %v, stat = %+v %v, want an empty file", got, readErr, st, statErr)
		}
	})

	t.Run("nested directories make at once, list as directories and make again", func(t *testing.T) {
		t.Parallel()
		ctx, b := t.Context(), newBackend(t)
		outer, inner := path.Join(b.Root, "outer"), path.Join(b.Root, "outer", "inner")
		mustMkdir(t, b, inner)
		mustWrite(t, b, path.Join(inner, "leaf.txt"), []byte("leaf"))

		ents, listErr := b.Session.Route(ctx, outer).ReadDir(ctx)
		st, statErr := b.Session.Route(ctx, inner).Stat(ctx)
		againErr := b.Session.Route(ctx, inner).MkdirAll(ctx)
		leaf, leafErr := b.Session.Route(ctx, path.Join(inner, "leaf.txt")).ReadFile(ctx)

		if listErr != nil || len(ents) != 1 || ents[0].Name != "inner" || !ents[0].IsDir {
			t.Fatalf("listing of outer = %+v %v, want the inner directory", ents, listErr)
		}
		if statErr != nil || !st.IsDir || againErr != nil {
			t.Fatalf("stat of inner = %+v %v, mkdir again = %v, want an existing directory", st, statErr, againErr)
		}
		if leafErr != nil || string(leaf) != "leaf" {
			t.Fatalf("nested read = %q %v", leaf, leafErr)
		}
	})

	t.Run("an empty directory removes", func(t *testing.T) {
		t.Parallel()
		ctx, b := t.Context(), newBackend(t)
		dir := path.Join(b.Root, "bare")
		mustMkdir(t, b, dir)

		removeErr := b.Session.Route(ctx, dir).Remove(ctx)
		_, statErr := b.Session.Route(ctx, dir).Stat(ctx)

		if removeErr != nil || !errors.Is(statErr, vfs.ErrNotExist) {
			t.Fatalf("remove = %v, then stat = %v, want the directory gone", removeErr, statErr)
		}
	})

	t.Run("a file is no directory to list or to make a directory in", func(t *testing.T) {
		t.Parallel()
		ctx, b := t.Context(), newBackend(t)
		name := path.Join(b.Root, "plain.txt")
		mustWrite(t, b, name, []byte("plain"))

		_, listErr := b.Session.Route(ctx, name).ReadDir(ctx)
		mkdirErr := b.Session.Route(ctx, path.Join(name, "sub")).MkdirAll(ctx)

		if !errors.Is(listErr, vfs.ErrNotDir) || !errors.Is(mkdirErr, vfs.ErrNotDir) {
			t.Fatalf("list = %v, mkdir under it = %v, want ErrNotDir", listErr, mkdirErr)
		}
	})

	t.Run("a removed file is not found", func(t *testing.T) {
		t.Parallel()
		ctx, b := t.Context(), newBackend(t)
		name := path.Join(b.Root, "gone.txt")
		mustWrite(t, b, name, []byte("soon gone"))

		removeErr := b.Session.Route(ctx, name).Remove(ctx)
		_, statErr := b.Session.Route(ctx, name).Stat(ctx)

		if removeErr != nil || !errors.Is(statErr, vfs.ErrNotExist) {
			t.Fatalf("remove = %v, then stat = %v, want ErrNotExist", removeErr, statErr)
		}
	})
}

func mustMkdir(t *testing.T, b contractBackend, name string) {
	t.Helper()
	if err := b.Session.Route(t.Context(), name).MkdirAll(t.Context()); err != nil {
		t.Fatalf("mkdir %s: %v", name, err)
	}
}

func mustWrite(t *testing.T, b contractBackend, name string, data []byte) {
	t.Helper()
	if err := b.Session.Route(t.Context(), name).WriteFile(t.Context(), data); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

// pattern is n bytes that differ from one offset to the next, so a read
// from the wrong offset never matches.
func pattern(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i ^ i>>8 ^ i>>16) //nolint:gosec // G115: truncation to a byte is the point
	}
	return b
}
