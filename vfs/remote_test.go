package vfs_test

import (
	"bytes"
	"context"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/credstest"
	"github.com/ryanaldo34/tacklr/internal/drivetest"
	"github.com/ryanaldo34/tacklr/internal/tlstest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/sandbox/gateway"
	"github.com/ryanaldo34/tacklr/sandbox/sandboxtest"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// gatewayTree is the tree that a gateway with one mount of its own, work,
// the directory dir, serves for a grant that binds the Drive folder root-a
// of api as drive, whose token creds give.
func gatewayTree(t *testing.T, dir string, api *drivetest.FX, creds credential.Credentials) *vfs.MountSession {
	t.Helper()
	ca := tlstest.NewAuthority(t)
	address := sandboxtest.Gateway(t, ca, gateway.Config{
		Mounts: []gateway.Mount{{Name: "work", Open: vfs.Local(dir)}},
		Kinds:  map[string]vfs.Open{mount.ProviderGoogleDrive: drivetest.Open(t, api)},
	})
	drive := mount.Binding{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "drive", mount.ParamFolderID: "root-a"}}
	grant, bound, _ := sandboxtest.Grant(t, ca, address, "127.0.0.1", []mount.Binding{drive}, creds, nil)
	<-bound
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: tlstest.ClientConfig(t, ca, ca), Protocols: protocols}}
	tree, err := vfs.OpenGateway(t.Context(), "https://"+address+"/", grant, client)
	require.NoError(t, err)
	return tree
}

// driveToken is the credential of the Drive folder of gatewayTree.
var driveToken = agenthost.Credential{Name: "drive", Token: "t"}

func TestAGatewayTreeReadsAndChangesTheFilesOfItsMounts(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a.txt"), []byte("work"), 0o600))
	api := drivetest.Tree()
	docs, err := os.ReadFile("testdata/docs_get_tabs.json")
	require.NoError(t, err)
	api.Edit(t, "doc1", func(n *drivetest.Node) { n.API = docs })
	files := vfs.NewFiles(gatewayTree(t, dir, api, credstest.New(driveToken)))
	ctx := t.Context()

	st, statErr := files.Stat(ctx, "/workspace/work/a.txt")
	spec, specErr := files.Stat(ctx, "/workspace/drive/Spec")
	mkdirErr := files.Mkdir(ctx, "/workspace/work/out/sub")
	renameErr := files.Rename(ctx, "/workspace/work/a.txt", "/workspace/work/out/a.txt")
	removeErr := files.Remove(ctx, "/workspace/work/out/sub")
	ents, listErr := files.ReadDir(ctx, "/workspace/work/out")

	require.NoError(t, statErr)
	require.Equal(t, int64(4), st.Size)
	require.NoError(t, specErr)
	require.Equal(t, int64(len(docsText)), spec.Size)
	require.NoError(t, mkdirErr)
	require.NoError(t, renameErr)
	require.NoError(t, removeErr)
	require.NoError(t, listErr)
	require.Equal(t, []vfs.DirEntry{{Name: "a.txt"}}, ents)
	moved, err := os.ReadFile(filepath.Join(dir, "out", "a.txt"))
	require.NoError(t, err)
	require.Equal(t, "work", string(moved))
}

// TestAGatewayTreeKeepsWhatItReadUntilItChangesAFile: a stat and a listing
// are what the tree read first, until a change made through it.
func TestAGatewayTreeKeepsWhatItReadUntilItChangesAFile(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a.txt"), []byte("work"), 0o600))
	tree := gatewayTree(t, dir, drivetest.Tree(), credstest.New(driveToken))
	ctx := t.Context()
	a, work := tree.Route(ctx, "/workspace/work/a.txt"), tree.Route(ctx, "/workspace/work")
	_, _ = a.Stat(ctx)
	_, _ = work.ReadDir(ctx)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a.txt"), []byte("changed elsewhere"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "c.txt"), nil, 0o600))

	kept, _ := a.Stat(ctx)
	keptList, _ := work.ReadDir(ctx)
	require.NoError(t, tree.Route(ctx, "/workspace/work/b.txt").WriteFile(ctx, []byte("b")))
	fresh, _ := a.Stat(ctx)
	freshList, _ := work.ReadDir(ctx)

	require.Equal(t, int64(4), kept.Size)
	require.Equal(t, []vfs.DirEntry{{Name: "a.txt"}}, keptList)
	require.Equal(t, int64(len("changed elsewhere")), fresh.Size)
	require.ElementsMatch(t, []vfs.DirEntry{{Name: "a.txt"}, {Name: "b.txt"}, {Name: "c.txt"}}, freshList)
}

// TestAGatewayTreeReadsALargeFileInWindows: a file larger than one read's
// window reads whole.
func TestAGatewayTreeReadsALargeFileInWindows(t *testing.T) {
	dir := t.TempDir()
	large := bytes.Repeat([]byte("0123456789"), 300_000)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "large"), large, 0o600))
	tree := gatewayTree(t, dir, drivetest.Tree(), credstest.New(driveToken))

	got, err := tree.Route(t.Context(), "/workspace/work/large").ReadFile(t.Context())

	require.NoError(t, err)
	require.Equal(t, large, got)
}

func TestAGatewayTreeGetsTheGatewaysErrorsBack(t *testing.T) {
	readFile := func(ctx context.Context, rt vfs.Route) (any, error) { return rt.ReadFile(ctx) }
	readDir := func(ctx context.Context, rt vfs.Route) (any, error) { return rt.ReadDir(ctx) }
	cases := []struct {
		name  string
		fault *drivetest.Fault
		read  func(context.Context, vfs.Route) (any, error)
		path  string
		check func(t *testing.T, err error)
	}{
		{"a file that is not there", nil, readFile, "/workspace/drive/missing", func(t *testing.T, err error) {
			require.ErrorIs(t, err, vfs.ErrNotExist)
		}},
		{"a folder, which is no file", nil, readFile, "/workspace/drive/acme", func(t *testing.T, err error) {
			require.ErrorIs(t, err, vfs.ErrIsDir)
		}},
		{"a folder its user may not see, with why", &drivetest.Fault{Call: "files.list", Status: http.StatusForbidden, Message: "DLP"}, readDir, "/workspace/drive/acme", func(t *testing.T, err error) {
			require.ErrorIs(t, err, vfs.ErrPermission)
			require.EqualError(t, err, "permission denied: HTTP 403: DLP")
		}},
		{"a folder whose credential lapsed", &drivetest.Fault{Call: "files.list", Status: http.StatusUnauthorized}, readFile, "/workspace/drive/acme", func(t *testing.T, err error) {
			require.Equal(t, &credential.Expired{Credentials: []string{"drive"}}, err)
		}},
		{"a backend that failed", &drivetest.Fault{Call: "files.list", Status: http.StatusInternalServerError, Message: "down"}, readFile, "/workspace/drive/acme", func(t *testing.T, err error) {
			require.EqualError(t, err, "HTTP 500: down")
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			api := drivetest.Tree()
			tree := gatewayTree(t, t.TempDir(), api, credstest.New(driveToken))
			if c.fault != nil {
				api.Fail(*c.fault)
			}

			_, err := c.read(t.Context(), tree.Route(t.Context(), c.path))

			c.check(t, err)
		})
	}
}
