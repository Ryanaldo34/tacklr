package vfs_test

import (
	"errors"
	"testing"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/testcreds"
	"github.com/ryanaldo34/tacklr/internal/testdrive"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// TestWorkspace_listsAndReadsEachDriveFolderAtItsName: two bound Drive
// folders mount under /workspace by their names, an unbound one does not,
// their files read there, and a shortcut to a folder walks by the
// shortcut's name.
func TestWorkspace_listsAndReadsEachDriveFolderAtItsName(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	open := testdrive.Open(t, testdrive.Tree())
	ms, err := vfs.Tree(
		vfs.At("contracts", open),
		vfs.At("notes", open),
		vfs.At("unbound", open),
	)(ctx, "sess-ws", vfs.Request{Bindings: []mount.Binding{
		{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "contracts", mount.ParamFolderID: "root-a"}},
		{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "notes", mount.ParamFolderID: "root-b"}},
	}, Credentials: testcreds.New(credential.Credential{Name: "contracts", Token: "a"}, credential.Credential{Name: "notes", Token: "b"})})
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
