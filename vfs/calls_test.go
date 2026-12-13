package vfs_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/credential"
	gw "github.com/ryanaldo34/tacklr/internal/wire/gateway"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// notes is the binding of the folder the agent host serves in hostTree.
var notes = mount.Binding{Provider: mount.ProviderHost, Params: map[string]string{mount.ParamName: "notes", mount.ParamFilesystem: "notes"}, Writable: true}

// hostTree is a tree with one folder the agent host serves, notes, whose
// calls the agent host answers from open, as its SDK does.
func hostTree(t *testing.T, open vfs.Open) *vfs.MountSession {
	t.Helper()
	ask := func(ctx context.Context, c gw.FileCall, data []byte) (gw.FileResult, []byte, error) {
		r, out := vfs.Serve(ctx, open, vfs.Slot{Name: c.Mount, Binding: *c.Binding}, c, data)
		return r, out, nil
	}
	tree, err := vfs.Tree(vfs.At("notes", vfs.Host(ask)))(t.Context(), "s", vfs.Request{Bindings: []mount.Binding{notes}})
	require.NoError(t, err)
	return tree
}

func TestAHostFolderReadsAndChangesTheFilesItsAgentHostServes(t *testing.T) {
	dir := t.TempDir()
	large := bytes.Repeat([]byte("0123456789"), 300_000)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "large.bin"), large, 0o600))
	tree := hostTree(t, vfs.Local(dir))
	ctx := t.Context()

	mkdirErr := tree.Route(ctx, "/workspace/notes/out").MkdirAll(ctx)
	writeErr := tree.Route(ctx, "/workspace/notes/out/a.txt").WriteFile(ctx, []byte("note"))
	st, statErr := tree.Route(ctx, "/workspace/notes/out/a.txt").Stat(ctx)
	ents, listErr := tree.Route(ctx, "/workspace/notes/out").ReadDir(ctx)
	read, readErr := tree.Route(ctx, "/workspace/notes/large.bin").ReadFile(ctx)
	_, dirErr := tree.Route(ctx, "/workspace/notes/out").ReadFile(ctx)
	removeErr := tree.Route(ctx, "/workspace/notes/out/a.txt").Remove(ctx)

	require.NoError(t, mkdirErr)
	require.NoError(t, writeErr)
	require.NoError(t, statErr)
	require.Equal(t, int64(4), st.Size)
	require.NoError(t, listErr)
	require.Equal(t, []vfs.DirEntry{{Name: "a.txt"}}, ents)
	require.NoError(t, readErr)
	require.Equal(t, large, read)
	require.ErrorIs(t, dirErr, vfs.ErrIsDir)
	require.NoError(t, removeErr)
	require.NoFileExists(t, filepath.Join(dir, "out", "a.txt"))
}

func TestAHostFolderGetsItsAgentHostsErrorsBack(t *testing.T) {
	failing := func(err error) vfs.Open {
		return func(context.Context, vfs.Slot) (vfs.Provider, error) { return nil, err }
	}
	cases := []struct {
		name string
		open vfs.Open
		want func(t *testing.T, err error)
	}{
		{"a file it does not have", vfs.Local(t.TempDir()), func(t *testing.T, err error) { require.ErrorIs(t, err, vfs.ErrNotExist) }},
		{"a credential that lapsed", failing(&credential.Expired{Credentials: []string{"notes"}}), func(t *testing.T, err error) {
			require.Equal(t, &credential.Expired{Credentials: []string{"notes"}}, err)
		}},
		{"a filesystem it does not serve", nil, func(t *testing.T, err error) { require.ErrorIs(t, err, vfs.ErrNotMounted) }},
		{"a filesystem that opens nothing", failing(nil), func(t *testing.T, err error) { require.ErrorIs(t, err, vfs.ErrNotMounted) }},
		{"any other failure", failing(errors.New("the disk is gone")), func(t *testing.T, err error) { require.EqualError(t, err, "the disk is gone") }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tree := hostTree(t, c.open)

			_, err := tree.Route(t.Context(), "/workspace/notes/a.txt").Stat(t.Context())

			c.want(t, err)
		})
	}
}

func TestServeAnswersAnOperationItDoesNotHaveNotSupported(t *testing.T) {
	r, out := vfs.Serve(t.Context(), vfs.Local(t.TempDir()), vfs.Slot{Name: "notes"}, gw.FileCall{Op: "chmod", Path: "a.txt"}, nil)

	require.Equal(t, gw.FileResult{Error: &gw.Error{Code: "not supported", Message: `not supported: no file operation "chmod"`}}, r)
	require.Nil(t, out)
}
