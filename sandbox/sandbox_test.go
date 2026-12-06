package sandbox

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/sandbox/internal/wire"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// flushed writes each frame to the stream as it comes.
type flushed struct{ w http.ResponseWriter }

func (f flushed) Write(p []byte) (int, error) {
	n, err := f.w.Write(p)
	f.w.(http.Flusher).Flush()
	return n, err
}

// supervisor serves handler as a supervisor over HTTP/2 and TLS, and
// returns a client of it.
func supervisor(t *testing.T, handler http.HandlerFunc) *Client {
	t.Helper()
	srv := httptest.NewUnstartedServer(handler)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	return NewClient(srv.Listener.Addr().String(), &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13})
}

// stream is a supervisor handler that sends ready, then answers each run
// with reply until reply returns false or the client ends the stream. It
// counts the streams it started, and closes ended when one ends.
func stream(started *atomic.Int32, ended chan<- struct{}, reply func(run wire.ClientMessage, w io.Writer) bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		started.Add(1)
		if _, err := wire.Read[wire.ClientMessage](r.Body); err != nil {
			return
		}
		out := flushed{w}
		_ = wire.Write(out, wire.ClientMessage{Type: wire.TypeReady})
		for {
			f, err := wire.Read[wire.ClientMessage](r.Body)
			if err != nil {
				if ended != nil {
					close(ended)
				}
				return
			}
			if !reply(f.Message, out) {
				return
			}
		}
	}
}

// script answers runs by their script: "fail" is done with an error,
// "end" ends the VM, "expire" lapses the drive credential, "flood" prints
// a frame of x to stdout and warn to stderr, and any other
// script prints itself to stdout, warn to stderr, and exits 3.
func script(run wire.ClientMessage, w io.Writer) bool {
	switch run.Script {
	case "fail":
		_ = wire.Write(w, wire.ClientMessage{Type: wire.TypeDone, Code: -1, Error: "bash could not start"})
	case "end":
		_ = wire.Write(w, wire.ClientMessage{Type: wire.TypeExit, Exit: &wire.Exit{Code: -1, Signal: "SIGKILL"}})
		return false
	case "flood":
		_ = wire.WriteData(w, wire.KindStdout, []byte(strings.Repeat("x", wire.MaxBody)))
		_ = wire.WriteData(w, wire.KindStderr, []byte("warn\n"))
		_ = wire.Write(w, wire.ClientMessage{Type: wire.TypeDone, Code: 3})
	case "expire":
		_ = wire.Write(w, wire.ClientMessage{Type: wire.TypeDone, Code: 137, Expired: []string{"drive"}})
	default:
		_ = wire.WriteData(w, wire.KindStdout, []byte(run.Script))
		_ = wire.WriteData(w, wire.KindStderr, []byte("warn\n"))
		_ = wire.Write(w, wire.ClientMessage{Type: wire.TypeDone, Code: 3})
	}
	return true
}

func TestStartReturnsAReadyWorkerOrWhyItHasNone(t *testing.T) {
	cases := []struct {
		name    string
		handler http.HandlerFunc
		err     string
	}{
		{"ready", stream(new(atomic.Int32), nil, script), ""},
		{"a refusal before the stream", func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "spiffe://tacklr.test/runtime may not start workers", http.StatusForbidden)
		}, "sandbox: the supervisor refused the worker: 403 spiffe://tacklr.test/runtime may not start workers"},
		{"a refusal on the stream", func(w http.ResponseWriter, _ *http.Request) {
			_ = wire.Write(flushed{w}, wire.ClientMessage{Type: wire.TypeRefused, Status: http.StatusInternalServerError, Error: "the worker could not start"})
		}, "sandbox: the supervisor refused the worker: 500 the worker could not start"},
		{"a VM that ends first", func(w http.ResponseWriter, _ *http.Request) {
			_ = wire.Write(flushed{w}, wire.ClientMessage{Type: wire.TypeExit, Exit: &wire.Exit{Code: 3}})
		}, "sandbox: the worker ended: code 3"},
		{"a stream that ends first", func(http.ResponseWriter, *http.Request) {}, "sandbox: the worker has ended: the stream ended before the worker's exit: EOF"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			worker, err := supervisor(t, c.handler).Start(t.Context(), "s", "root")

			if c.err == "" {
				require.NoError(t, err)
				worker.Close()
				return
			}
			require.EqualError(t, err, c.err)
		})
	}
}

func TestRunReturnsTheScriptsExitOrWhyItHasNone(t *testing.T) {
	worker, err := supervisor(t, stream(new(atomic.Int32), nil, script)).Start(t.Context(), "s", "root")
	require.NoError(t, err)
	defer worker.Close()
	var stdout, stderr strings.Builder

	code, runErr := worker.Run(t.Context(), "out", nil, &stdout, &stderr)
	_, failErr := worker.Run(t.Context(), "fail", nil, io.Discard, io.Discard)
	_, expireErr := worker.Run(t.Context(), "expire", nil, io.Discard, io.Discard)
	_, endErr := worker.Run(t.Context(), "end", nil, io.Discard, io.Discard)
	_, endedErr := worker.Run(t.Context(), "out", nil, io.Discard, io.Discard)

	require.NoError(t, runErr)
	require.Equal(t, 3, code)
	require.Equal(t, "out", stdout.String())
	require.Equal(t, "warn\n", stderr.String())
	require.EqualError(t, failErr, "sandbox: the worker could not run the script: bash could not start")
	require.Equal(t, &mount.Expired{Credentials: []string{"drive"}}, expireErr)
	require.Equal(t, &ExitError{Exit: Exit{Code: -1, Signal: "SIGKILL"}}, endErr)
	require.ErrorIs(t, endedErr, ErrExited)
}

func TestRunRefusesBindingsLargerThanAFrame(t *testing.T) {
	worker, err := supervisor(t, stream(new(atomic.Int32), nil, script)).Start(t.Context(), "s", "root")
	require.NoError(t, err)
	defer worker.Close()
	huge := []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: strings.Repeat("x", wire.MaxBody)}}}

	_, err = worker.Run(t.Context(), "true", huge, io.Discard, io.Discard)

	require.ErrorContains(t, err, "is larger than 1048576")
}

func TestRunEndsWithItsContextAndEndsTheStream(t *testing.T) {
	ended := make(chan struct{})
	worker, err := supervisor(t, stream(new(atomic.Int32), ended, func(wire.ClientMessage, io.Writer) bool { return true })).Start(t.Context(), "s", "root")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err = worker.Run(ctx, "sleep 30", nil, io.Discard, io.Discard)

	require.ErrorIs(t, err, context.Canceled)
	<-ended
}

func TestWarmWorkerKeepsItsWorkerUntilItEnds(t *testing.T) {
	var started atomic.Int32
	ended := make(chan struct{})
	client := supervisor(t, stream(&started, ended, script))
	warm := &warmWorker{start: func(ctx context.Context) (*Worker, error) { return client.Start(ctx, "s", "root") }}
	var streams []int32
	run := func(script string) error {
		_, err := warm.run(t.Context(), script, nil)
		streams = append(streams, started.Load())
		return err
	}

	okErr := run("ok")
	failErr := run("fail")
	endErr := run("end")
	nextErr := run("ok")
	require.NoError(t, warm.Close())

	require.NoError(t, okErr)
	require.Error(t, failErr)
	require.ErrorIs(t, endErr, ErrExited)
	require.NoError(t, nextErr)
	require.Equal(t, []int32{1, 1, 1, 2}, streams)
	<-ended
}

func TestWarmWorkerReportsAWorkerThatCannotStart(t *testing.T) {
	client := supervisor(t, func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "no", http.StatusForbidden) })
	warm := &warmWorker{start: func(ctx context.Context) (*Worker, error) { return client.Start(ctx, "s", "root") }}

	_, err := warm.run(t.Context(), "true", nil)

	require.EqualError(t, err, "sandbox: the supervisor refused the worker: 403 no")
}

func TestWarmWorkerResultIsTheExitAndTheOutputWithinTheCap(t *testing.T) {
	cases := []struct {
		name   string
		script string
		result string
	}{
		{"output without a last newline", "done", "exit=3 truncated=false\n--- stdout ---\ndone\n--- stderr ---\nwarn\n"},
		{"output over the cap", "flood", "exit=3 truncated=true\n--- stdout ---\n" + strings.Repeat("x", outputCap) + "\n--- stderr ---\n"},
	}
	client := supervisor(t, stream(new(atomic.Int32), nil, script))
	warm := &warmWorker{start: func(ctx context.Context) (*Worker, error) { return client.Start(ctx, "s", "root") }}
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
	tool := RunCommand(supervisor(t, stream(new(atomic.Int32), nil, script)))
	runner := tacklr.NewToolRunner(tacklr.Turn{ID: "s"}, "agent", []*tacklr.Tool{tool})
	defer runner.Close()
	call := func(arguments string) (string, error) {
		out, _, err := runner.RunCall(t.Context(), tacklr.State{}, nil, tacklr.CallIn{Tool: message.ToolCall{ID: "c1", Name: tool.Name(), Arguments: arguments}}, tacklr.Effects{}, func(session.Event) {})
		if err != nil {
			return "", err
		}
		return out.Result.Content, nil
	}

	note, noteErr := call(`{"command":"note\n"}`)
	empty, emptyErr := call(`{"command":" "}`)

	require.NoError(t, errors.Join(noteErr, emptyErr))
	require.Equal(t, "exit=3 truncated=false\n--- stdout ---\nnote\n--- stderr ---\nwarn\n", note)
	require.Contains(t, empty, "command is required")
}
