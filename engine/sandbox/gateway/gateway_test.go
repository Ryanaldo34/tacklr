package gateway_test

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/engine/sandbox/gateway"
	"github.com/ryanaldo34/tacklr/engine/sandbox/sandboxtest"
	"github.com/ryanaldo34/tacklr/internal/credstest"
	"github.com/ryanaldo34/tacklr/internal/drivetest"
	"github.com/ryanaldo34/tacklr/internal/tlstest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	gw "github.com/ryanaldo34/tacklr/internal/wire/gateway"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// supervisor is the name the test clients' certificates are valid for.
const supervisor = "127.0.0.1"

// served is a gateway with two mounts of its own, work and a read-only
// shared, both directories, which serves Drive folders from api.
func served(t *testing.T, api *drivetest.FX) (ca *tlstest.Authority, address, work string) {
	t.Helper()
	ca = tlstest.NewAuthority(t)
	work = t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(work, "a.txt"), []byte("work"), 0o600))
	address = sandboxtest.Gateway(t, ca, gateway.Config{
		Mounts: []gateway.Mount{{Name: "work", Open: vfs.Local(work)}, {Name: "shared", Open: vfs.Local(t.TempDir()), ReadOnly: true}},
		Kinds:  map[string]vfs.Open{mount.ProviderGoogleDrive: drivetest.Open(t, api)},
	})
	return ca, address, work
}

// client is an HTTP/2 client with a certificate of ca.
func client(t *testing.T, ca *tlstest.Authority) *http.Client {
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	return &http.Client{Transport: &http.Transport{TLSClientConfig: tlstest.ClientConfig(t, ca, ca), Protocols: protocols}}
}

// driveBinding binds the Drive folder root-a as drive.
var driveBinding = mount.Binding{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "drive", mount.ParamFolderID: "root-a"}}

// TestABindsTreeHasTheGatewaysMountsAndTheBoundFolders: a bind's tree is
// the gateway's own mounts, the folders it serves, and the folders the
// agent host serves, whose calls it asks the session runtime; a folder
// with no name, of a kind it does not serve, or named as one of its own
// mounts is left out.
func TestABindsTreeHasTheGatewaysMountsAndTheBoundFolders(t *testing.T) {
	ca, address, work := served(t, drivetest.Tree())
	creds := credstest.New(agenthost.Credential{Name: "drive", Token: "t"})
	notesDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(notesDir, "a.txt"), []byte("notes"), 0o600))
	notes := mount.Binding{Provider: mount.ProviderHost, Params: map[string]string{mount.ParamName: "notes", mount.ParamFilesystem: "notes"}, Writable: true}
	unserved := []mount.Binding{
		{Provider: mount.ProviderGoogleDrive},
		{Provider: "dropbox", Params: map[string]string{mount.ParamName: "box"}},
		{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "work", mount.ParamFolderID: "root-a"}},
		{Provider: mount.ProviderHost, Params: map[string]string{mount.ParamName: "work", mount.ParamFilesystem: "notes"}, Writable: true},
	}
	grant, bound, _ := sandboxtest.Grant(t, ca, address, supervisor, append([]mount.Binding{driveBinding, notes}, unserved...), creds, vfs.Local(notesDir))
	require.Equal(t, gw.Message{Type: gw.TypeBound, Re: 1}, <-bound)
	ctx := t.Context()
	tree, err := vfs.OpenGateway(ctx, "https://"+address+"/", grant, client(t, ca))
	require.NoError(t, err)

	mounts, listErr := vfs.NewFiles(tree).ReadDir(ctx, "/workspace")
	nda, readErr := tree.Route(ctx, "/workspace/drive/nda.pdf").ReadFile(ctx)
	writeErr := tree.Route(ctx, "/workspace/work/b.txt").WriteFile(ctx, []byte("new"))
	driveWriteErr := tree.Route(ctx, "/workspace/drive/b.txt").WriteFile(ctx, []byte("new"))
	note, noteErr := tree.Route(ctx, "/workspace/notes/a.txt").ReadFile(ctx)
	noteWriteErr := tree.Route(ctx, "/workspace/notes/c.txt").WriteFile(ctx, []byte("new note"))

	require.NoError(t, listErr)
	require.Equal(t, []vfs.DirEntry{{Name: "drive", IsDir: true}, {Name: "notes", IsDir: true}, {Name: "shared", IsDir: true}, {Name: "work", IsDir: true}}, mounts)
	require.NoError(t, readErr)
	require.Equal(t, "%PDF", string(nda))
	require.NoError(t, writeErr)
	written, err := os.ReadFile(filepath.Join(work, "b.txt"))
	require.NoError(t, err)
	require.Equal(t, "new", string(written))
	require.ErrorIs(t, driveWriteErr, vfs.ErrReadOnly)
	require.NoError(t, noteErr)
	require.Equal(t, "notes", string(note))
	require.NoError(t, noteWriteErr)
	written, err = os.ReadFile(filepath.Join(notesDir, "c.txt"))
	require.NoError(t, err)
	require.Equal(t, "new note", string(written))
	require.Equal(t, []credstest.Call{{Op: "get", Session: "root", Name: "drive"}}, creds.Calls())
}

func TestABindOfAFolderWhoseUserHasNoCredentialAnswersItExpired(t *testing.T) {
	ca, address, _ := served(t, drivetest.Tree())

	_, bound, _ := sandboxtest.Grant(t, ca, address, supervisor, []mount.Binding{driveBinding}, credstest.New(), nil)

	require.Equal(t, gw.Message{Type: gw.TypeBound, Re: 1, Expired: []string{"drive"}}, <-bound)
}

func TestFileCallsTheGatewayRefuses(t *testing.T) {
	api := drivetest.Tree()
	api.Fail(drivetest.Fault{Call: "files.media", ID: "nda", Status: http.StatusInternalServerError, Message: "down"})
	ca, address, _ := served(t, api)
	grant, bound, _ := sandboxtest.Grant(t, ca, address, supervisor, []mount.Binding{driveBinding}, credstest.New(agenthost.Credential{Name: "drive", Token: "t"}), nil)
	elsewhere, _, _ := sandboxtest.Grant(t, ca, address, "other.test", nil, credstest.New(), nil)
	ended, _, end := sandboxtest.Grant(t, ca, address, supervisor, nil, credstest.New(), nil)
	<-bound
	end()
	cases := []struct {
		name         string
		method, path string
		grant, rng   string
		body         []byte
		status       int
		reply        gw.Error
	}{
		{"a grant it does not know", http.MethodGet, gw.MountsPath, "nope", "", nil, http.StatusForbidden, gw.Error{Message: "the grant is unknown or has ended"}},
		{"a grant whose stream ended", http.MethodGet, gw.MountsPath, ended, "", nil, http.StatusForbidden, gw.Error{Message: "the grant is unknown or has ended"}},
		{"a grant of another supervisor", http.MethodGet, gw.MountsPath, elsewhere, "", nil, http.StatusForbidden, gw.Error{Message: "the client is not the grant's supervisor"}},
		{"a write to a read-only mount", http.MethodPut, gw.WritePath + "?mount=shared&path=x", grant, "", []byte("x"), http.StatusBadRequest, gw.Error{Code: "read-only mount", Message: "read-only mount"}},
		{"a write larger than a file may be", http.MethodPut, gw.WritePath + "?mount=work&path=x", grant, "", bytes.Repeat([]byte("x"), vfs.MaxReadFileBytes+1), http.StatusBadRequest, gw.Error{Code: "file too large", Message: "file too large (max 33554432 bytes)"}},
		{"a listing of no directory", http.MethodGet, gw.ListPath + "?mount=work&path=none", grant, "", nil, http.StatusBadRequest, gw.Error{Code: "not found", Message: "not found"}},
		{"a directory made in a read-only mount", http.MethodPost, gw.MkdirPath + "?mount=shared&path=x", grant, "", nil, http.StatusBadRequest, gw.Error{Code: "read-only mount", Message: "read-only mount"}},
		{"a removal from a read-only mount", http.MethodPost, gw.RemovePath + "?mount=shared&path=x", grant, "", nil, http.StatusBadRequest, gw.Error{Code: "read-only mount", Message: "read-only mount"}},
		{"a read of no file", http.MethodGet, gw.ReadPath + "?mount=work&path=none", grant, "", nil, http.StatusBadRequest, gw.Error{Code: "not found", Message: "not found"}},
		{"a read its backend fails", http.MethodGet, gw.ReadPath + "?mount=drive&path=nda.pdf", grant, "", nil, http.StatusBadGateway, gw.Error{Message: "HTTP 500: down"}},
		{"a path out of its mount", http.MethodGet, gw.StatPath + "?mount=work&path=../shared", grant, "", nil, http.StatusBadRequest, gw.Error{Code: "invalid path", Message: "invalid path"}},
		{"a read of a range that is not bytes=a-b", http.MethodGet, gw.ReadPath + "?mount=work&path=a.txt", grant, "bytes=9-0", nil, http.StatusBadRequest, gw.Error{Code: "invalid path", Message: "invalid path: the Range header is not one range bytes=a-b"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r, err := http.NewRequestWithContext(t.Context(), c.method, "https://"+address+c.path, bytes.NewReader(c.body))
			require.NoError(t, err)
			r.Header.Set(gw.GrantHeader, c.grant)
			r.Header.Set("Range", cmp.Or(c.rng, "bytes=0-9"))

			response, err := client(t, ca).Do(r)

			require.NoError(t, err)
			defer response.Body.Close()
			var reply gw.Error
			require.NoError(t, json.NewDecoder(response.Body).Decode(&reply))
			require.Equal(t, c.status, response.StatusCode)
			require.Equal(t, c.reply, reply)
		})
	}
}

func TestAGrantStreamEndsWhenItBreaksTheProtocol(t *testing.T) {
	ca, address, _ := served(t, drivetest.New())
	cases := []struct {
		name     string
		messages []gw.Message
		status   int
	}{
		{"one that does not start with open", []gw.Message{{Type: gw.TypeBind}}, http.StatusBadRequest},
		{"one that sends what the gateway sends, and more", []gw.Message{{Type: gw.TypeOpen, Supervisor: supervisor}, {Type: gw.TypeBound}, {Type: gw.TypeBind}}, http.StatusOK},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var body bytes.Buffer
			for _, m := range c.messages {
				require.NoError(t, gw.Write(gw.NewWriter(&body), m))
			}

			response, err := client(t, ca).Post("https://"+address+gw.GrantPath, "", &body)

			require.NoError(t, err)
			defer response.Body.Close()
			_, err = io.ReadAll(response.Body)
			require.NoError(t, err)
			require.Equal(t, c.status, response.StatusCode)
		})
	}
}

// TestAGrantWhoseStreamEndsWhileItBindsEnds: a grant ends with its
// stream, even while its bind waits for a credential the runtime has not
// answered.
func TestAGrantWhoseStreamEndsWhileItBindsEnds(t *testing.T) {
	ca, address, _ := served(t, drivetest.Tree())
	asked := make(unanswered, 1)
	grant, _, end := sandboxtest.Grant(t, ca, address, supervisor, []mount.Binding{driveBinding}, asked, nil)
	<-asked
	r, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+address+gw.MountsPath, nil)
	require.NoError(t, err)
	r.Header.Set(gw.GrantHeader, grant)

	end()
	response, err := client(t, ca).Do(r)

	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusForbidden, response.StatusCode)
}

func TestAReadWhoseBackendFailsPartwayCutsItsStream(t *testing.T) {
	api := drivetest.Tree()
	big := bytes.Repeat([]byte("x"), 2<<20)
	api.Add("root-a", drivetest.File{ID: "big", Name: "big.bin", MimeType: "application/octet-stream", Size: int64(len(big))}, big)
	api.Fail(drivetest.Fault{Call: "files.media", ID: "big", After: 1, Status: http.StatusInternalServerError, Message: "down"})
	ca, address, _ := served(t, api)
	grant, bound, _ := sandboxtest.Grant(t, ca, address, supervisor, []mount.Binding{driveBinding}, credstest.New(agenthost.Credential{Name: "drive", Token: "t"}), nil)
	<-bound
	r, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+address+gw.ReadPath+"?mount=drive&path=big.bin", nil)
	require.NoError(t, err)
	r.Header.Set(gw.GrantHeader, grant)
	r.Header.Set("Range", fmt.Sprintf("bytes=0-%d", len(big)-1))

	response, err := client(t, ca).Do(r)
	require.NoError(t, err)
	defer response.Body.Close()
	_, readErr := io.ReadAll(response.Body)

	require.Equal(t, http.StatusPartialContent, response.StatusCode)
	require.Error(t, readErr)
}

// unanswered is credentials the runtime never answers: each ask waits for
// its context to end, after a send on the channel, when it has room.
type unanswered chan struct{}

func (u unanswered) Get(ctx context.Context, _, _ string) (credential.Credential, error) {
	select {
	case u <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return credential.Credential{}, ctx.Err()
}

func (u unanswered) Refresh(ctx context.Context, _ string, _ credential.Credential) (credential.Credential, error) {
	return u.Get(ctx, "", "")
}

func TestServeReturnsTheErrorOfItsListener(t *testing.T) {
	ca := tlstest.NewAuthority(t)
	g, err := gateway.New(gateway.Config{TLS: ca.ServerConfig(t)})
	require.NoError(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, listener.Close())

	err = g.Serve(t.Context(), listener)

	require.ErrorIs(t, err, net.ErrClosed)
}

func TestNewRefusesAConfigItCannotRunSafely(t *testing.T) {
	ca := tlstest.NewAuthority(t)
	cases := []struct {
		name   string
		change func(*gateway.Config)
		err    string
	}{
		{"no TLS", func(c *gateway.Config) { c.TLS = nil }, "gateway: TLS is required"},
		{"no client roots", func(c *gateway.Config) { c.TLS.ClientCAs = nil }, "gateway: TLS.ClientCAs or GetConfigForClient is required to verify clients"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			config := gateway.Config{TLS: ca.ServerConfig(t)}
			c.change(&config)

			_, err := gateway.New(config)

			require.EqualError(t, err, c.err)
		})
	}
}

// TestReadsAnswerTheRangeTheyAsk: a read is the bytes of its range that
// the file has.
func TestReadsAnswerTheRangeTheyAsk(t *testing.T) {
	ca, address, work := served(t, drivetest.New())
	large := bytes.Repeat([]byte("0123456789"), 300_000)
	require.NoError(t, os.WriteFile(filepath.Join(work, "large"), large, 0o600))
	grant, bound, _ := sandboxtest.Grant(t, ca, address, supervisor, nil, credstest.New(), nil)
	<-bound
	for name, c := range map[string]struct{ path, rng, body, contentRange string }{
		"a range within the file":    {"a.txt", "bytes=1-2", "or", "bytes 1-2/4"},
		"a range past the end of it": {"a.txt", "bytes=2-9", "rk", "bytes 2-3/4"},
		"a range of many buffers":    {"large", "bytes=0-99999999", string(large), fmt.Sprintf("bytes 0-%d/%d", len(large)-1, len(large))},
	} {
		t.Run(name, func(t *testing.T) {
			r, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+address+gw.ReadPath+"?mount=work&path="+c.path, nil)
			require.NoError(t, err)
			r.Header.Set(gw.GrantHeader, grant)
			r.Header.Set("Range", c.rng)

			response, err := client(t, ca).Do(r)

			require.NoError(t, err)
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			require.Equal(t, http.StatusPartialContent, response.StatusCode)
			require.Equal(t, c.body, string(body))
			require.Equal(t, c.contentRange, response.Header.Get("Content-Range"))
		})
	}
}
