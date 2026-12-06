package vfs_test

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/google/drive"
	"github.com/ryanaldo34/tacklr/internal/testdrive"
	"github.com/ryanaldo34/tacklr/vfs"
)

// routeOps calls each Route method and returns its error.
var routeOps = map[string]func(context.Context, vfs.Route) error{
	"stat":     func(ctx context.Context, r vfs.Route) error { _, err := r.Stat(ctx); return err },
	"open":     func(ctx context.Context, r vfs.Route) error { _, err := r.Open(ctx); return err },
	"read":     func(ctx context.Context, r vfs.Route) error { _, err := r.ReadFile(ctx); return err },
	"document": func(ctx context.Context, r vfs.Route) error { _, err := r.OpenDocument(ctx); return err },
	"text":     func(ctx context.Context, r vfs.Route) error { _, err := r.ReadText(ctx); return err },
	"list":     func(ctx context.Context, r vfs.Route) error { _, err := r.ReadDir(ctx); return err },
	"write":    func(ctx context.Context, r vfs.Route) error { return r.WriteFile(ctx, []byte("x")) },
	"remove":   func(ctx context.Context, r vfs.Route) error { return r.Remove(ctx) },
	"mkdir":    func(ctx context.Context, r vfs.Route) error { return r.MkdirAll(ctx) },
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
		{"a file call on the mount root", ctx, "/workspace/work", []string{"open", "read", "document", "text"}, vfs.ErrIsDir},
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
// MaxReadFileBytes, or than its source reported, does not read as bytes or
// as a document.
func TestRoute_aWholeReadOverTheCapIsTooLarge(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := t.TempDir()
	f, err := os.Create(filepath.Join(dir, "big.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(f.Truncate(vfs.MaxReadFileBytes+1), f.Close()); err != nil {
		t.Fatal(err)
	}
	ms, err := vfs.Tree(vfs.At("w", vfs.Local(dir)))(ctx, t.Name(), vfs.Request{})
	if err != nil {
		t.Fatal(err)
	}
	route := func(name string) vfs.Route { return ms.Route(ctx, "/workspace/w/"+name) }
	fx := testdrive.Tree()
	fx.Add("root-a", drive.File{ID: "grown", Name: "grown.txt", MimeType: "text/plain", Size: 1}, make([]byte, vfs.MaxReadFileBytes+1))
	driveMS := mountDrive(t, fx, false)

	_, readErr := route("big.txt").ReadFile(ctx)
	_, textErr := route("big.txt").ReadText(ctx)
	_, grownErr := driveMS.Route(ctx, "/workspace/contracts/grown.txt").ReadFile(ctx)

	if !errors.Is(readErr, vfs.ErrTooLarge) || !errors.Is(textErr, vfs.ErrTooLarge) || !errors.Is(grownErr, vfs.ErrTooLarge) {
		t.Fatalf("read = %v, read text = %v, read of a file that grew = %v, want ErrTooLarge", readErr, textErr, grownErr)
	}
}

// imageCodec is a host codec that decodes PNG files to an image document,
// which has no text form.
type imageCodec struct{}

func (imageCodec) MediaTypes() []string { return []string{"image/png"} }
func (imageCodec) Decode(_ context.Context, path, _ string, _ []byte) (vfs.Document, error) {
	return imageDocument{path: path}, nil
}

// imageDocument is a document with no text form, as a host image codec
// returns it.
type imageDocument struct{ path string }

func (d imageDocument) Path() string    { return d.path }
func (imageDocument) MediaType() string { return "image/png" }

// TestRoute_readTextRefusesAFileWithNoCodecOrNoText: a file with no codec
// is no document, and ReadText refuses a document a host codec decodes
// with no text form.
func TestRoute_readTextRefusesAFileWithNoCodecOrNoText(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "pic.png"), []byte("\x89PNG\r\n\x1a\nbody"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "blob.bin"), []byte{0, 1}, 0o600); err != nil {
		t.Fatal(err)
	}
	ms, err := vfs.Tree(vfs.At("w", vfs.Local(dir))).WithCodecs(imageCodec{})(ctx, t.Name(), vfs.Request{})
	if err != nil {
		t.Fatal(err)
	}

	_, textErr := ms.Route(ctx, "/workspace/w/pic.png").ReadText(ctx)
	_, binErr := ms.Route(ctx, "/workspace/w/blob.bin").OpenDocument(ctx)

	if !errors.Is(textErr, vfs.ErrNotTextual) {
		t.Fatalf("ReadText = %v, want ErrNotTextual", textErr)
	}
	if !errors.Is(binErr, vfs.ErrNoCodec) {
		t.Fatalf("document of a binary file = %v, want ErrNoCodec", binErr)
	}
}
