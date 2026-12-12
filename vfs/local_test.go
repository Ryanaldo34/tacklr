package vfs_test

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/ryanaldo34/tacklr/vfs"
)

// A symlink reports the version and size of its target, under its own name.
func TestLocal_aSymlinkReportsItsTargetsVersion(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := t.TempDir()
	ms, err := vfs.Tree(vfs.At("w", vfs.Local(dir)))(ctx, "sess-local-version", vfs.Request{})
	if err != nil {
		t.Fatal(err)
	}
	if err := ms.Route(ctx, "/workspace/w/a.txt").WriteFile(ctx, []byte("target")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("a.txt", filepath.Join(dir, "link.txt")); err != nil {
		t.Fatal(err)
	}

	target, err := ms.Route(ctx, "/workspace/w/a.txt").Stat(ctx)
	if err != nil {
		t.Fatal(err)
	}
	link, err := ms.Route(ctx, "/workspace/w/link.txt").Stat(ctx)

	if err != nil || link.Name != "link.txt" || link.Version != target.Version || link.Size != target.Size {
		t.Fatalf("symlink stat = %+v, target %+v, err=%v", link, target, err)
	}
}

// TestLocal_diskFailuresBecomeVFSErrors: each failure of the disk under a
// local mount becomes the vfs error the agent can act on, and an error with
// no vfs match keeps its cause but not the host path. The failures are real:
// a file where a directory must be, a directory where a file must be, a
// file the user cannot read and a name too long.
func TestLocal_diskFailuresBecomeVFSErrors(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	for name, body := range map[string]string{"f.txt": "x", "locked.txt": "x"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(filepath.Join(dir, "locked.txt"), 0); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "sub"), 0o750); err != nil {
		t.Fatal(err)
	}
	ms, err := vfs.Tree(vfs.At("w", vfs.Local(dir)))(t.Context(), t.Name(), vfs.Request{})
	if err != nil {
		t.Fatal(err)
	}
	route := func(name string) vfs.Route { return ms.Route(t.Context(), "/workspace/w/"+name) }
	stat := func(name string) func(context.Context) error {
		return func(ctx context.Context) error { _, err := route(name).Stat(ctx); return err }
	}
	open := func(name string) func(context.Context) error {
		return func(ctx context.Context) error { _, err := route(name).Open(ctx); return err }
	}
	longName := strings.Repeat("n", 300)

	for name, tc := range map[string]struct {
		call func(context.Context) error
		want func(error) bool
	}{
		"a path through a file is not a directory": {stat("f.txt/x"), is(vfs.ErrNotDir)},
		"a directory over a file already exists": {
			func(ctx context.Context) error { return route("f.txt").MkdirAll(ctx) }, is(vfs.ErrExist),
		},
		"a write to a directory is a directory": {
			func(ctx context.Context) error { return route("sub").WriteFile(ctx, []byte("x")) }, is(vfs.ErrIsDir),
		},
		"a file the user cannot read is refused": {open("locked.txt"), is(vfs.ErrPermission)},
		"a name too long keeps its cause without the host path": {
			stat(longName), hidesHost(dir, syscall.ENAMETOOLONG),
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			err := tc.call(t.Context())

			if !tc.want(err) {
				t.Fatalf("err = %v", err)
			}
		})
	}
}

// TestLocal_refusesABaseThatIsNoDirectory: a local open refuses a base
// that is missing or a file.
func TestLocal_refusesABaseThatIsNoDirectory(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	file := filepath.Join(dir, "notdir")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	_, missing := vfs.Local(filepath.Join(dir, "missing"))(t.Context(), vfs.Slot{})
	_, notDir := vfs.Local(file)(t.Context(), vfs.Slot{})

	if !errors.Is(missing, fs.ErrNotExist) || notDir == nil {
		t.Errorf("missing base = %v, file as the base = %v, want both refused", missing, notDir)
	}
}

// is reports whether an error is target.
func is(target error) func(error) bool {
	return func(err error) bool { return errors.Is(err, target) }
}

// hidesHost reports whether an error is cause and does not show the host
// directory dir.
func hidesHost(dir string, cause error) func(error) bool {
	return func(err error) bool {
		return errors.Is(err, cause) && !strings.Contains(err.Error(), dir)
	}
}

// TestLocal_noPathOrSymlinkReachesOutsideItsRoot: a symlink under a local
// root that points outside it (as the agent's shell can make, by an
// absolute or a relative target, to a file or to a directory) is refused
// for reads and writes.
func TestLocal_noPathOrSymlinkReachesOutsideItsRoot(t *testing.T) {
	t.Parallel()
	outside, dir := t.TempDir(), t.TempDir()
	secret := filepath.Join(outside, "secret")
	if err := os.WriteFile(secret, []byte("host"), 0o600); err != nil {
		t.Fatal(err)
	}
	rel, err := filepath.Rel(dir, secret)
	if err != nil {
		t.Fatal(err)
	}
	for link, target := range map[string]string{"abs": secret, "rel": rel, "dir": outside} {
		if err := os.Symlink(target, filepath.Join(dir, link)); err != nil {
			t.Fatal(err)
		}
	}
	ms, err := vfs.Tree(vfs.At("w", vfs.Local(dir)))(t.Context(), t.Name(), vfs.Request{})
	if err != nil {
		t.Fatal(err)
	}
	route := func(name string) vfs.Route { return ms.Route(t.Context(), "/workspace/w/"+name) }

	refused := map[string]error{
		"a write through an absolute link": route("abs").WriteFile(t.Context(), []byte("x")),
		"a new file in a linked directory": route("dir/new").WriteFile(t.Context(), []byte("x")),
	}
	_, refused["a read through a relative link"] = route("rel").ReadFile(t.Context())

	for name, err := range refused {
		if !errors.Is(err, vfs.ErrInvalidPath) {
			t.Errorf("%s: %v; want it refused as an invalid path", name, err)
		}
	}
}

// TestLocal_contract: a local directory meets the backend contract.
func TestLocal_contract(t *testing.T) {
	t.Parallel()
	runContract(t, func(t *testing.T) contractBackend {
		ms, err := vfs.Tree(vfs.At("data", vfs.Local(t.TempDir())))(t.Context(), "sess-local", vfs.Request{})
		if err != nil {
			t.Fatal(err)
		}
		return contractBackend{Session: ms, Root: "/workspace/data"}
	})
}
