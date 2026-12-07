package vfs_test

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/testdrive"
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

// TestRoute_refusesACallBeforeItReachesTheProvider: a Route refuses, for
// every provider and before the provider sees it, a call whose context
// ended, a path that is not a clean absolute path or that no mount holds, a
// write, removal or new directory on a read-only mount, a call on the mount
// root that a directory cannot take, and a write over the cap. Making the
// mount root is done.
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
	if err := os.WriteFile(filepath.Join(base, "f.txt"), []byte("kept"), 0o600); err != nil {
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
		{"an empty path", ctx, "", all, vfs.ErrInvalidPath},
		{"a relative path", ctx, "workspace/work/f.txt", all, vfs.ErrInvalidPath},
		{"a path with a NUL", ctx, "/workspace/work/f\x00.txt", all, vfs.ErrInvalidPath},
		{"a path no mount holds", ctx, "/elsewhere/f.txt", all, vfs.ErrNotMounted},
		{"a change on a read-only mount", ctx, "/workspace/ro/f.txt", []string{"write", "remove"}, vfs.ErrReadOnly},
		{"a directory on a read-only mount", ctx, "/workspace/ro/new", []string{"mkdir"}, vfs.ErrReadOnly},
		{"a change of the mount root", ctx, "/workspace/work", []string{"write", "remove", "mkdir"}, vfs.ErrPermission},
		{"a change of the workspace", ctx, "/workspace", []string{"write", "remove", "mkdir"}, vfs.ErrPermission},
		{"a file call on the mount root", ctx, "/workspace/work", []string{"open", "read", "text"}, vfs.ErrIsDir},
		{"a file call on the workspace", ctx, "/workspace", []string{"open"}, vfs.ErrIsDir},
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
	t.Run("nothing on disk changed", func(t *testing.T) {
		got, err := os.ReadFile(filepath.Join(base, "f.txt"))
		entries, _ := os.ReadDir(base)
		if err != nil || string(got) != "kept" || len(entries) != 1 {
			t.Fatalf("f.txt = %q %v, %d entries, want it alone and unchanged", got, err, len(entries))
		}
	})
}

// TestRoute_aWholeReadOverTheCapIsTooLarge: a file larger than
// MaxReadFileBytes does not read as bytes, and a Google Doc whose API JSON
// is does not read as text.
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
	fx := testdrive.Tree()
	fx.Edit(t, "doc1", func(n *testdrive.Node) { n.API = make([]byte, vfs.MaxReadFileBytes+1) })
	driveMS := mountDrive(t, fx, false)

	_, readErr := ms.Route(ctx, "/workspace/w/big.txt").ReadFile(ctx)
	_, docErr := driveMS.Route(ctx, "/workspace/contracts/Spec").ReadText(ctx)

	if !errors.Is(readErr, vfs.ErrTooLarge) || !errors.Is(docErr, vfs.ErrTooLarge) {
		t.Fatalf("read = %v, read of a large Doc = %v, want ErrTooLarge", readErr, docErr)
	}
}
