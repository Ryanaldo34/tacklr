package sandbox

import (
	"context"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/credstest"
	"github.com/ryanaldo34/tacklr/internal/drivetest"
	"github.com/ryanaldo34/tacklr/internal/tlstest"
	wire "github.com/ryanaldo34/tacklr/internal/wire/sandbox"
	"github.com/ryanaldo34/tacklr/sandbox/sandboxtest"
	"github.com/ryanaldo34/tacklr/sandbox/supervisor"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

func TestMain(m *testing.M) { sandboxtest.Main(m) }

// newClient is a client of a supervisor of config, whose workers' folders
// get their credentials from creds.
func newClient(t *testing.T, config supervisor.Config, creds credential.Credentials) *Client {
	t.Helper()
	ca := tlstest.NewAuthority(t)
	return NewClient(sandboxtest.Start(t, ca, config), tlstest.ClientConfig(t, ca, ca), creds)
}

// start starts a worker on a supervisor of config.
func start(t *testing.T, config supervisor.Config) *Worker {
	t.Helper()
	worker, err := newClient(t, config, nil).Start(t.Context(), "s", "root")
	require.NoError(t, err)
	t.Cleanup(worker.Close)
	return worker
}

func TestRunIsTheVMsExitWhenItEndsAndErrExitedAfter(t *testing.T) {
	worker := start(t, supervisor.Config{})

	_, endErr := worker.Run(t.Context(), "kill 1; sleep 30", nil, io.Discard, io.Discard)
	_, endedErr := worker.Run(t.Context(), "true", nil, io.Discard, io.Discard)

	require.Equal(t, &ExitError{Exit: Exit{Code: 0}}, endErr)
	require.ErrorIs(t, endedErr, ErrExited)
}

func TestRunRefusesBindingsLargerThanAFrame(t *testing.T) {
	worker := start(t, supervisor.Config{})
	huge := []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: strings.Repeat("x", wire.MaxBody)}}}

	_, err := worker.Run(t.Context(), "true", huge, io.Discard, io.Discard)

	require.ErrorContains(t, err, "is larger than 1048576")
}

func TestRunEndsWithItsContext(t *testing.T) {
	worker := start(t, supervisor.Config{})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := worker.Run(ctx, "sleep 30", nil, io.Discard, io.Discard)

	require.ErrorIs(t, err, context.Canceled)
}

func TestWarmKeepsItsWorkerUntilItEnds(t *testing.T) {
	api := drivetest.Tree()
	api.Fail(drivetest.Fault{Call: "files.list", Status: http.StatusUnauthorized})
	tree := vfs.Tree(vfs.At("drive", drivetest.Open(t, api)))
	warm := NewWarm(newClient(t, supervisor.Config{
		Workspace: func(ctx context.Context, session string, req vfs.Request) (*vfs.MountSession, error) {
			if len(req.Bindings) > 0 && req.Bindings[0].Provider == "broken" {
				return nil, errors.New("no folder")
			}
			return tree(ctx, session, req)
		},
	}, credstest.New(credential.Credential{Name: "drive", Token: "t"})), "s", "root")
	defer warm.Close()
	broken := []mount.Binding{{Provider: "broken"}}
	drive := []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "drive", mount.ParamFolderID: "root-a"}}}

	_, keptErr := warm.Run(t.Context(), "touch kept", nil)
	_, failErr := warm.Run(t.Context(), "true", broken)
	_, lapsedErr := warm.Run(t.Context(), "echo drive/a > ../walk; sleep 30", drive)
	kept, _ := warm.Run(t.Context(), "ls", nil)
	_, endErr := warm.Run(t.Context(), "kill 1; sleep 30", nil)
	next, _ := warm.Run(t.Context(), "ls", nil)

	require.NoError(t, keptErr)
	require.Equal(t, &RunError{Message: "the workspace could not open: no folder"}, failErr)
	require.Equal(t, &credential.Expired{Credentials: []string{"drive"}}, lapsedErr)
	require.Equal(t, Output{Stdout: "kept\n"}, kept)
	require.ErrorIs(t, endErr, ErrExited)
	require.Equal(t, Output{}, next)
}

func TestWarmReportsAWorkerThatCannotStart(t *testing.T) {
	warm := NewWarm(newClient(t, supervisor.Config{Authorize: func(*x509.Certificate) error { return errors.New("no") }}, nil), "s", "root")

	_, err := warm.Run(t.Context(), "true", nil)

	require.Equal(t, &RefusedError{StatusCode: http.StatusForbidden, Message: "no"}, err)
}

func TestWarmOutputIsTheExitAndTheValidOutputWithinTheCap(t *testing.T) {
	cases := []struct {
		name   string
		script string
		output Output
	}{
		{"output and an exit", "printf done; printf '\\377' >&2; exit 3", Output{Exit: 3, Stdout: "done", Stderr: "\uFFFD"}},
		{"output over the cap", "head -c 1048577 /dev/zero | tr '\\0' x", Output{Truncated: true, Stdout: strings.Repeat("x", OutputCap)}},
	}
	warm := NewWarm(newClient(t, supervisor.Config{}, nil), "s", "root")
	defer warm.Close()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			output, err := warm.Run(t.Context(), c.script, nil)

			require.NoError(t, err)
			require.Equal(t, c.output, output)
		})
	}
}

func TestAFolderWhoseCredentialTheClientCannotGetDoesNotOpen(t *testing.T) {
	creds := credstest.New()
	creds.Fail(errors.New("the vault is down"))
	worker, err := newClient(t, supervisor.Config{Workspace: vfs.Tree(vfs.At("drive", drivetest.Open(t, drivetest.Tree())))}, creds).Start(t.Context(), "s", "root")
	require.NoError(t, err)
	t.Cleanup(worker.Close)
	drive := []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "drive", mount.ParamFolderID: "root-a"}}}

	_, runErr := worker.Run(t.Context(), "true", drive, io.Discard, io.Discard)

	require.ErrorContains(t, runErr, "the workspace could not open: ")
	require.ErrorContains(t, runErr, "the vault is down")
}
