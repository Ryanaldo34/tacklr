package vfs_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/credstest"
	"github.com/ryanaldo34/tacklr/internal/drivetest"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// TestTree_aMemberNeedsOneSegmentAndAnEmptyOneIsSkipped: a member whose
// name is not one path segment fails the tree, two members with one name
// are ambiguous, and a member whose Open returns no provider is left out
// of the tree. A binding found by its name mounts the member read-only
// unless it is writable.
func TestTree_aMemberNeedsOneSegmentAndAnEmptyOneIsSkipped(t *testing.T) {
	t.Parallel()
	skip := vfs.Open(func(context.Context, vfs.Slot) (vfs.Provider, error) { return nil, nil })

	_, twoSegments := vfs.Tree(vfs.At("a/b", vfs.Local(t.TempDir())))(t.Context(), t.Name(), vfs.Request{})
	_, twice := vfs.Tree(vfs.At("legal", vfs.Local(t.TempDir())), vfs.At("legal", vfs.Local(t.TempDir())))(t.Context(), t.Name(), vfs.Request{})
	ms, err := vfs.Tree(vfs.At("gone", skip), vfs.At("work", vfs.Local(t.TempDir())))(t.Context(), t.Name(), vfs.Request{
		Bindings: []mount.Binding{{Params: map[string]string{mount.ParamName: "work"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	writeErr := ms.Route(t.Context(), "/workspace/work/x").WriteFile(t.Context(), nil)
	ents, readErr := ms.Route(t.Context(), mount.WorkspacePoint).ReadDir(t.Context())

	if !errors.Is(twoSegments, vfs.ErrInvalidPath) {
		t.Fatalf("a name of two segments = %v; want ErrInvalidPath", twoSegments)
	}
	if !errors.Is(writeErr, vfs.ErrReadOnly) {
		t.Fatalf("write to a member bound read-only = %v, want ErrReadOnly", writeErr)
	}
	if !errors.Is(twice, vfs.ErrAmbiguous) {
		t.Fatalf("one name twice = %v, want ErrAmbiguous", twice)
	}
	if readErr != nil || len(ents) != 1 || ents[0].Name != "work" {
		t.Fatalf("ReadDir = %+v err=%v, want only the member that opened", ents, readErr)
	}
}

// typesCodec is a host codec that claims the media types it lists.
type typesCodec []string

func (c typesCodec) MediaTypes() []string { return c }
func (typesCodec) Decode(context.Context, []byte) (string, error) {
	return "", errors.New("typesCodec decodes nothing")
}

// TestWithCodecs_failsTheOpen: WithCodecs fails the open when the tree
// fails, and when a codec is for a type the session already has.
func TestWithCodecs_failsTheOpen(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	open := func(o vfs.OpenVFS) error {
		_, err := o(ctx, "s", vfs.Request{})
		return err
	}

	badTree := open(vfs.Tree(vfs.At("", nil)).WithCodecs())
	dup := open(vfs.Tree().WithCodecs(typesCodec{"text/csv"}).WithCodecs(typesCodec{"text/csv"}))

	if badTree == nil {
		t.Fatal("a tree that fails to open must fail WithCodecs")
	}
	if !errors.Is(dup, vfs.ErrAlreadyRegistered) {
		t.Fatalf("second codec of a type = %v, want ErrAlreadyRegistered", dup)
	}
}

// TestWorkspace_listsAndReadsEachDriveFolderAtItsName: two bound Drive
// folders mount under /workspace by their names, an unbound one does not,
// their files read there, and a shortcut to a folder walks by the
// shortcut's name.
func TestWorkspace_listsAndReadsEachDriveFolderAtItsName(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	open := drivetest.Open(t, drivetest.Tree())
	ms, err := vfs.Tree(
		vfs.At("contracts", open),
		vfs.At("notes", open),
		vfs.At("unbound", open),
	)(ctx, "sess-ws", vfs.Request{Bindings: []mount.Binding{
		{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "contracts", mount.ParamFolderID: "root-a"}},
		{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "notes", mount.ParamFolderID: "root-b"}},
	}, Credentials: credstest.New(credential.Credential{Name: "contracts", Token: "a"}, credential.Credential{Name: "notes", Token: "b"})})
	if err != nil {
		t.Fatal(err)
	}

	ents, listErr := ms.Route(ctx, mount.WorkspacePoint).ReadDir(ctx)
	nda, ndaErr := ms.Route(ctx, "/workspace/contracts/nda.pdf").ReadFile(ctx)
	note, noteErr := ms.Route(ctx, "/workspace/notes/alias/note.md").ReadFile(ctx)

	if listErr != nil || len(ents) != 2 || ents[0].Name != "contracts" || ents[1].Name != "notes" || !ents[0].IsDir {
		t.Fatalf("ReadDir /workspace = %+v %v", ents, listErr)
	}
	if ndaErr != nil || string(nda) != "%PDF" {
		t.Fatalf("nda.pdf = %q %v", nda, ndaErr)
	}
	if noteErr != nil || string(note) != "# hi\n\n" {
		t.Fatalf("read through the shortcut = %q %v", note, noteErr)
	}
}

// TestWorkspace_aMemberThatIsNotMountedIsNotFoundAndTheRootListsTheWorkspace:
// every call on a path of a member that is not mounted fails, a read as
// not found and a change as denied, / lists the workspace, and /workspace
// is a directory.
func TestWorkspace_aMemberThatIsNotMountedIsNotFoundAndTheRootListsTheWorkspace(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	ms, err := vfs.Tree(vfs.At("legal", vfs.Local(t.TempDir())))(ctx, t.Name(), vfs.Request{})
	if err != nil {
		t.Fatal(err)
	}

	root, rootErr := ms.Route(ctx, "/").ReadDir(ctx)
	workspace, workspaceErr := ms.Route(ctx, "/workspace").Stat(ctx)
	failed := map[string]error{}
	for name, op := range routeOps {
		failed[name] = op(ctx, ms.Route(ctx, "/workspace/missing/x"))
	}

	if rootErr != nil || len(root) != 1 || root[0].Name != "workspace" || !root[0].IsDir {
		t.Fatalf("list / = %+v %v, want [workspace]", root, rootErr)
	}
	if workspaceErr != nil || !workspace.IsDir {
		t.Fatalf("stat /workspace = %+v %v, want a directory", workspace, workspaceErr)
	}
	for name, err := range failed {
		want := vfs.ErrNotExist
		if name == "mkdir" || name == "write" || name == "remove" {
			want = vfs.ErrPermission
		}
		if !errors.Is(err, want) {
			t.Errorf("%s = %v, want %v", name, err, want)
		}
	}
}
