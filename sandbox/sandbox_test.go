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

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/testcreds"
	"github.com/ryanaldo34/tacklr/internal/testdrive"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/sandbox/internal/wire"
	"github.com/ryanaldo34/tacklr/sandbox/sandboxtest"
	"github.com/ryanaldo34/tacklr/sandbox/supervisor"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

func TestMain(m *testing.M) { sandboxtest.Main(m) }

// newClient is a client of a supervisor of config.
func newClient(t *testing.T, config supervisor.Config) *Client {
	t.Helper()
	ca := sandboxtest.NewAuthority(t)
	return NewClient(sandboxtest.Start(t, ca, config), sandboxtest.ClientConfig(t, ca, ca))
}

// start starts a worker on a supervisor of config.
func start(t *testing.T, config supervisor.Config) *Worker {
	t.Helper()
	worker, err := newClient(t, config).Start(t.Context(), "s", "root")
	require.NoError(t, err)
	t.Cleanup(worker.Close)
	return worker
}

func TestRunReturnsTheScriptsExitOrWhyItHasNone(t *testing.T) {
	worker := start(t, supervisor.Config{})
	var stdout, stderr strings.Builder

	code, runErr := worker.Run(t.Context(), "printf out; echo warn >&2; exit 3", nil, &stdout, &stderr)
	_, endErr := worker.Run(t.Context(), "kill 1; sleep 30", nil, io.Discard, io.Discard)
	_, endedErr := worker.Run(t.Context(), "true", nil, io.Discard, io.Discard)

	require.NoError(t, runErr)
	require.Equal(t, 3, code)
	require.Equal(t, "out", stdout.String())
	require.Equal(t, "warn\n", stderr.String())
	require.Equal(t, &ExitError{Exit: Exit{Code: 0}}, endErr)
	require.ErrorIs(t, endedErr, ErrExited)
	require.ErrorContains(t, endedErr, "the stream ended before the worker's exit")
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

func TestWarmWorkerKeepsItsWorkerUntilItEnds(t *testing.T) {
	api := testdrive.Tree()
	api.Fail(testdrive.Fault{Call: "files.list", Status: http.StatusUnauthorized})
	tree := vfs.Tree(vfs.At("drive", testdrive.Open(t, api)))
	warm := &warmWorker{client: newClient(t, supervisor.Config{
		Credentials: testcreds.New(mount.Credential{Name: "drive", Token: "t"}),
		Workspace: func(ctx context.Context, session string, req vfs.Request) (*vfs.MountSession, error) {
			if len(req.Bindings) > 0 && req.Bindings[0].Provider == "broken" {
				return nil, errors.New("no folder")
			}
			return tree(ctx, session, req)
		},
	}), session: "s", root: "root"}
	defer warm.Close()
	broken := []mount.Binding{{Provider: "broken"}}
	drive := []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "drive", mount.ParamFolderID: "root-a"}}}

	_, keptErr := warm.run(t.Context(), "touch kept", nil)
	_, failErr := warm.run(t.Context(), "true", broken)
	_, lapsedErr := warm.run(t.Context(), "echo drive/a > ../walk; sleep 30", drive)
	kept, _ := warm.run(t.Context(), "ls", nil)
	_, endErr := warm.run(t.Context(), "kill 1; sleep 30", nil)
	next, _ := warm.run(t.Context(), "ls", nil)

	require.NoError(t, keptErr)
	require.EqualError(t, failErr, "sandbox: the worker could not run the script: the workspace could not open: no folder")
	require.Equal(t, &mount.Expired{Credentials: []string{"drive"}}, lapsedErr)
	require.Equal(t, "exit=0 truncated=false\n--- stdout ---\nkept\n--- stderr ---\n", kept)
	require.ErrorIs(t, endErr, ErrExited)
	require.Equal(t, "exit=0 truncated=false\n--- stdout ---\n--- stderr ---\n", next)
}

func TestWarmWorkerReportsAWorkerThatCannotStart(t *testing.T) {
	warm := &warmWorker{client: newClient(t, supervisor.Config{Authorize: func(*x509.Certificate) error { return errors.New("no") }}), session: "s", root: "root"}

	_, err := warm.run(t.Context(), "true", nil)

	require.EqualError(t, err, "sandbox: the supervisor refused the worker: 403 no")
}

func TestWarmWorkerResultIsTheExitAndTheOutputWithinTheCap(t *testing.T) {
	cases := []struct {
		name   string
		script string
		result string
	}{
		{"output without a last newline", "printf done; echo warn >&2; exit 3", "exit=3 truncated=false\n--- stdout ---\ndone\n--- stderr ---\nwarn\n"},
		{"output over the cap", "head -c 1048577 /dev/zero | tr '\\0' x", "exit=0 truncated=true\n--- stdout ---\n" + strings.Repeat("x", outputCap) + "\n--- stderr ---\n"},
	}
	warm := &warmWorker{client: newClient(t, supervisor.Config{}), session: "s", root: "root"}
	defer warm.Close()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			result, err := warm.run(t.Context(), c.script, nil)

			require.NoError(t, err)
			require.Equal(t, c.result, result)
		})
	}
}

func TestRunCommandRunsTheModelsScriptOnTheSessionsWorker(t *testing.T) {
	tool := RunCommand(newClient(t, supervisor.Config{}))
	runner := tacklr.NewToolRunner(tacklr.Turn{ID: "s"}, "agent", []*tacklr.Tool{tool})
	defer runner.Close()
	call := func(arguments string) (string, error) {
		out, _, err := runner.RunCall(t.Context(), tacklr.State{}, nil, tacklr.CallIn{Tool: message.ToolCall{ID: "c1", Name: tool.Name(), Arguments: arguments}}, tacklr.Effects{Record: func(context.Context, tacklr.Effect) error { return nil }}, func(session.Event) {})
		if err != nil {
			return "", err
		}
		return out.Result.Content, nil
	}

	note, noteErr := call(`{"command":"echo note\n"}`)
	empty, emptyErr := call(`{"command":" "}`)

	require.NoError(t, errors.Join(noteErr, emptyErr))
	require.Equal(t, "exit=0 truncated=false\n--- stdout ---\nnote\n--- stderr ---\n", note)
	require.Contains(t, empty, "command is required")
}
