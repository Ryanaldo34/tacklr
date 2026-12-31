package sandbox

import (
	"context"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/credential"
	wire "github.com/ryanaldo34/tacklr/engine/internal/wire/sandbox"
	"github.com/ryanaldo34/tacklr/engine/sandbox/gateway"
	"github.com/ryanaldo34/tacklr/engine/sandbox/sandboxtest"
	"github.com/ryanaldo34/tacklr/engine/sandbox/supervisor"
	"github.com/ryanaldo34/tacklr/internal/credstest"
	"github.com/ryanaldo34/tacklr/internal/drivetest"
	"github.com/ryanaldo34/tacklr/internal/tlstest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/internal/wire/frame"
	gw "github.com/ryanaldo34/tacklr/internal/wire/gateway"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// newClient is a client of a supervisor of config, whose workers' files
// a gateway of files serves, whose folders get their credentials from
// creds, and whose folders the agent host serves answer from host.
func newClient(t *testing.T, config supervisor.Config, files gateway.Config, creds Credentials, host Files) *Client {
	t.Helper()
	ca := tlstest.NewAuthority(t)
	return NewClient(
		Endpoint{Address: sandboxtest.Start(t, ca, config), TLS: tlstest.ClientConfig(t, ca, ca)},
		Endpoint{Address: sandboxtest.Gateway(t, ca, files), TLS: tlstest.ClientConfig(t, ca, ca)},
		creds, host,
	)
}

// drive is a gateway that serves Drive folders from api.
func drive(t *testing.T, api *drivetest.FX) gateway.Config {
	return gateway.Config{Kinds: map[string]vfs.Open{mount.ProviderGoogleDrive: drivetest.Open(t, api)}}
}

// start starts a worker on a supervisor of config.
func start(t *testing.T, config supervisor.Config) *Worker {
	t.Helper()
	worker, err := newClient(t, config, gateway.Config{}, nil, nil).Start(t.Context(), "s", "root")
	require.NoError(t, err)
	t.Cleanup(worker.Close)
	return worker
}

// TestRunIsTheVMsExitWhenItEndsAndErrExitedAfter: once the VM exits, a
// run on the tree it had, and one that binds another, are ErrExited.
func TestRunIsTheVMsExitWhenItEndsAndErrExitedAfter(t *testing.T) {
	worker := start(t, supervisor.Config{})
	other := []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "drive"}}}

	_, endErr := worker.Run(t.Context(), "echo poweroff > ../vm; sleep 30", nil, io.Discard, io.Discard)
	_, endedErr := worker.Run(t.Context(), "true", nil, io.Discard, io.Discard)
	_, rebindErr := worker.Run(t.Context(), "true", other, io.Discard, io.Discard)

	require.Equal(t, &ExitError{Exit: Exit{Code: 0}}, endErr)
	require.ErrorIs(t, endedErr, ErrExited)
	require.ErrorIs(t, rebindErr, ErrExited)
}

func TestRunRefusesWhatIsLargerThanAMessage(t *testing.T) {
	huge := []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: strings.Repeat("x", gw.MaxMessage)}}}
	cases := []struct {
		name     string
		script   string
		bindings []mount.Binding
	}{
		{"its bindings", "true", huge},
		{"its script", strings.Repeat("x", wire.MaxMessage), nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			worker := start(t, supervisor.Config{})

			_, err := worker.Run(t.Context(), c.script, c.bindings, io.Discard, io.Discard)

			require.ErrorIs(t, err, frame.ErrTooLarge)
		})
	}
}

// TestRunEndsWithItsContext: a run whose context ends ends, whether it
// waits for its tree or for its script.
func TestRunEndsWithItsContext(t *testing.T) {
	cases := []struct {
		name  string
		bound bool
	}{
		{"opening its tree", false},
		{"running its script", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			worker := start(t, supervisor.Config{})
			if c.bound {
				_, err := worker.Run(t.Context(), "true", nil, io.Discard, io.Discard)
				require.NoError(t, err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()

			_, err := worker.Run(ctx, "sleep 30", nil, io.Discard, io.Discard)

			require.ErrorIs(t, err, context.Canceled)
		})
	}
}

func TestWarmKeepsItsWorkerUntilItEnds(t *testing.T) {
	api := drivetest.Tree()
	api.Fail(drivetest.Fault{Call: "files.list", Status: http.StatusUnauthorized})
	warm := NewWarm(newClient(t, supervisor.Config{}, drive(t, api), credstest.New(agenthost.Credential{Name: "drive", Token: "t"}), nil), "s", "root")
	defer warm.Close()
	drive := []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "drive", mount.ParamFolderID: "root-a"}}}

	_, keptErr := warm.Run(t.Context(), "touch kept", nil)
	_, lapsedErr := warm.Run(t.Context(), "echo walk drive/a > ../vm; sleep 30", drive)
	kept, _ := warm.Run(t.Context(), "ls", nil)
	_, endErr := warm.Run(t.Context(), "echo poweroff > ../vm; sleep 30", nil)
	next, _ := warm.Run(t.Context(), "ls", nil)

	require.NoError(t, keptErr)
	require.Equal(t, &fault.Expired{Credentials: []string{"drive"}}, lapsedErr)
	require.Equal(t, Output{Stdout: "kept\n"}, kept)
	require.ErrorIs(t, endErr, ErrExited)
	require.Equal(t, Output{}, next)
}

func TestWarmReportsAWorkerThatCannotStart(t *testing.T) {
	no := func(*x509.Certificate) error { return errors.New("no") }
	cases := []struct {
		name    string
		config  supervisor.Config
		files   gateway.Config
		refusal *RefusedError
	}{
		{"a supervisor that refuses it", supervisor.Config{Authorize: no}, gateway.Config{}, &RefusedError{By: "supervisor", StatusCode: http.StatusForbidden, Message: "no"}},
		{"a gateway that refuses its grant", supervisor.Config{}, gateway.Config{Engines: no}, &RefusedError{By: "gateway", StatusCode: http.StatusForbidden, Message: "no"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			warm := NewWarm(newClient(t, c.config, c.files, nil, nil), "s", "root")

			_, err := warm.Run(t.Context(), "true", nil)

			require.Equal(t, c.refusal, err)
		})
	}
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
	warm := NewWarm(newClient(t, supervisor.Config{}, gateway.Config{}, nil, nil), "s", "root")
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
	down := credstest.New()
	down.Fail(errors.New("the vault is down"))
	cases := []struct {
		name  string
		creds *credstest.Store
		check func(t *testing.T, err error)
	}{
		{"a source that is down", down, func(t *testing.T, err error) {
			require.ErrorContains(t, err, "the workspace could not open: ")
			require.ErrorContains(t, err, "the vault is down")
		}},
		{"a user who has none", credstest.New(), func(t *testing.T, err error) {
			require.Equal(t, &fault.Expired{Credentials: []string{"drive"}}, err)
		}},
	}
	folder := []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "drive", mount.ParamFolderID: "root-a"}}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			worker, err := newClient(t, supervisor.Config{}, drive(t, drivetest.Tree()), c.creds, nil).Start(t.Context(), "s", "root")
			require.NoError(t, err)
			t.Cleanup(worker.Close)

			_, runErr := worker.Run(t.Context(), "true", folder, io.Discard, io.Discard)

			c.check(t, runErr)
		})
	}
}

// TestARunWhoseHostFolderLapsesEndsNamingIt: the calls of a folder the
// agent host serves reach its Files with the worker's session and the
// root of its tree, and a folder whose credential lapses there ends the
// run naming it.
func TestARunWhoseHostFolderLapsesEndsNamingIt(t *testing.T) {
	var asked []gw.FileCall
	var mu sync.Mutex
	lapsed := func(context.Context, vfs.Slot) (vfs.Provider, error) {
		return nil, &credential.Expired{Credentials: []string{"notes"}}
	}
	files := func(ctx context.Context, c gw.FileCall, data []byte) (gw.FileResult, []byte) {
		mu.Lock()
		asked = append(asked, c)
		mu.Unlock()
		return vfs.Serve(ctx, lapsed, vfs.Slot{Name: c.Mount, Binding: *c.Binding}, c, data)
	}
	notes := mount.Binding{Provider: mount.ProviderHost, Params: map[string]string{mount.ParamName: "notes", mount.ParamFilesystem: "notes"}}
	worker, err := newClient(t, supervisor.Config{}, gateway.Config{}, nil, files).Start(t.Context(), "s", "root")
	require.NoError(t, err)
	defer worker.Close()

	_, runErr := worker.Run(t.Context(), "echo walk notes/a.txt > ../vm; sleep 30", []mount.Binding{notes}, io.Discard, io.Discard)

	require.Equal(t, &fault.Expired{Credentials: []string{"notes"}}, runErr)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, gw.FileCall{Op: gw.OpStat, Mount: "notes", Path: "a.txt", Binding: &notes, Session: "s", Root: "root"}, asked[0])
}
