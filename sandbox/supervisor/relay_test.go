package supervisor

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/sandbox/internal/wire"
	"github.com/ryanaldo34/tacklr/telemetry"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// vm is a VM bound to ctx, as Firecracker is: when ctx ends, it ends with
// SIGKILL and closes conns, the guest's ends of its connections.
func vm(ctx context.Context, conns ...net.Conn) *process {
	ended, end := context.WithCancel(context.Background())
	p := &process{ended: ended, cleanup: func() {}}
	context.AfterFunc(ctx, func() {
		for _, c := range conns {
			_ = c.Close()
		}
		p.status = &wire.Exit{Code: -1, Signal: "SIGKILL"}
		end()
	})
	return p
}

// relayed is a relay that runs: the client's end of its stream and what
// the relay sent on it, the guest's end of its control connection, its VM
// and workspace, and ended, which closes when the relay returns.
type relayed struct {
	client *io.PipeWriter
	sent   chan wire.Frame[wire.ClientMessage]
	guest  net.Conn
	vm     *process
	ws     *workspace
	ended  chan struct{}
}

// startRelay runs a relay in ctx whose tree opens with open.
func startRelay(ctx context.Context, t *testing.T, open func(context.Context, []mount.Binding) (*vfs.MountSession, error)) *relayed {
	t.Helper()
	stream, client := io.Pipe()
	guest, host := net.Pipe()
	alive, kill := context.WithCancel(t.Context())
	r := &relayed{
		client: client,
		sent:   make(chan wire.Frame[wire.ClientMessage], 16),
		guest:  guest,
		vm:     vm(alive, guest),
		ws:     newWorkspace(ctx, vfs.Files{}),
		ended:  make(chan struct{}),
	}
	go func() {
		defer close(r.ended)
		relay{
			client:      stream,
			send:        func(f wire.Frame[wire.ClientMessage]) { r.sent <- f },
			guest:       host,
			vm:          r.vm,
			kill:        kill,
			ws:          r.ws,
			open:        open,
			stopTimeout: time.Millisecond,
		}.run(ctx)
	}()
	t.Cleanup(func() {
		_ = client.Close()
		kill()
		<-r.ended
	})
	return r
}

// emptyTree opens an empty tree.
func emptyTree(ctx context.Context, _ []mount.Binding) (*vfs.MountSession, error) {
	return vfs.Tree()(ctx, "s", vfs.Request{})
}

func (r *relayed) run(t *testing.T, run wire.ClientMessage) {
	t.Helper()
	run.Type = wire.TypeRun
	require.NoError(t, wire.Write(r.client, run))
}

func (r *relayed) guestSends(t *testing.T, m wire.GuestMessage) {
	t.Helper()
	require.NoError(t, wire.Write(r.guest, m))
}

func (r *relayed) guestReads(t *testing.T) wire.Frame[wire.GuestMessage] {
	t.Helper()
	f, err := wire.Read[wire.GuestMessage](r.guest)
	require.NoError(t, err)
	return f
}

func controlOf(m wire.ClientMessage) wire.Frame[wire.ClientMessage] {
	return wire.Frame[wire.ClientMessage]{Kind: wire.KindControl, Message: m}
}

func TestRelaySendsOnARunAndTheGuestsReadyOutputAndDone(t *testing.T) {
	r := startRelay(t.Context(), t, emptyTree)

	r.guestSends(t, wire.GuestMessage{Type: wire.TypeReady})
	ready := <-r.sent
	r.run(t, wire.ClientMessage{Script: "ls", Bindings: []mount.Binding{{Provider: mount.ProviderGoogleDrive}}})
	run := r.guestReads(t)
	require.NoError(t, wire.WriteData(r.guest, wire.KindStdout, []byte("a\n")))
	r.guestSends(t, wire.GuestMessage{Type: wire.TypeDone, Code: 3, Error: "x"})
	output, done := <-r.sent, <-r.sent

	require.Equal(t, controlOf(wire.ClientMessage{Type: wire.TypeReady}), ready)
	require.Equal(t, wire.Frame[wire.GuestMessage]{Kind: wire.KindControl, Message: wire.GuestMessage{Type: wire.TypeRun, Script: "ls"}}, run)
	require.Equal(t, wire.Frame[wire.ClientMessage]{Kind: wire.KindStdout, Data: []byte("a\n")}, output)
	require.Equal(t, controlOf(wire.ClientMessage{Type: wire.TypeDone, Code: 3, Error: "x"}), done)
}

func TestRelayOpensTheTreeInTheRunsTraceWhenItsBindingsDiffer(t *testing.T) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	var opened []mount.Binding
	var traces []trace.TraceID
	r := startRelay(t.Context(), t, func(ctx context.Context, bindings []mount.Binding) (*vfs.MountSession, error) {
		opened = append(opened, bindings...)
		traces = append(traces, trace.SpanContextFromContext(ctx).TraceID())
		return emptyTree(ctx, bindings)
	})
	drive := []mount.Binding{{Provider: mount.ProviderGoogleDrive}}
	mail := []mount.Binding{{Provider: mount.ProviderMicrosoft}}
	runTrace := trace.TraceID{1}
	ctx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: runTrace, SpanID: trace.SpanID{1}, TraceFlags: trace.FlagsSampled}))

	for _, bindings := range [][]mount.Binding{drive, drive, mail} {
		r.run(t, wire.ClientMessage{Script: "ls", Bindings: bindings, Trace: telemetry.Inject(ctx)})
		r.guestReads(t)
		r.guestSends(t, wire.GuestMessage{Type: wire.TypeDone})
		<-r.sent
	}

	require.Equal(t, append(drive, mail...), opened)
	require.Equal(t, []trace.TraceID{runTrace, runTrace}, traces)
}

func TestRelayEndsARunWhoseTreeCannotOpen(t *testing.T) {
	fail := true
	r := startRelay(t.Context(), t, func(ctx context.Context, bindings []mount.Binding) (*vfs.MountSession, error) {
		if fail {
			return nil, errors.New("no folder")
		}
		return emptyTree(ctx, bindings)
	})

	r.run(t, wire.ClientMessage{Script: "ls"})
	done := <-r.sent
	fail = false
	r.run(t, wire.ClientMessage{Script: "pwd"})
	next := r.guestReads(t)

	require.Equal(t, controlOf(wire.ClientMessage{Type: wire.TypeDone, Code: -1, Error: "the workspace could not open: no folder"}), done)
	require.Equal(t, "pwd", next.Message.Script)
}

func TestRelayStopsARunAtALapsedCredentialAndItsDoneNamesTheRunsFolders(t *testing.T) {
	r := startRelay(t.Context(), t, emptyTree)

	r.run(t, wire.ClientMessage{Script: "cat drive/a"})
	r.guestReads(t)
	_ = r.ws.errno("/drive/a", vfs.ErrAuthExpired)
	stop := r.guestReads(t)
	r.guestSends(t, wire.GuestMessage{Type: wire.TypeDone, Code: 137})
	lapsed := <-r.sent
	_ = r.ws.errno("/mail/b", vfs.ErrAuthExpired)
	r.run(t, wire.ClientMessage{Script: "ls"})
	r.guestReads(t)
	r.guestSends(t, wire.GuestMessage{Type: wire.TypeDone})
	next := <-r.sent

	require.Equal(t, wire.TypeStop, stop.Message.Type)
	require.Equal(t, controlOf(wire.ClientMessage{Type: wire.TypeDone, Code: 137, Expired: []string{"drive"}}), lapsed)
	require.Equal(t, controlOf(wire.ClientMessage{Type: wire.TypeDone}), next)
}

func TestRelayKillsAGuestThatBreaksTheProtocol(t *testing.T) {
	r := startRelay(t.Context(), t, emptyTree)

	r.guestSends(t, wire.GuestMessage{Type: wire.TypeDone})
	exit := <-r.sent
	<-r.ended

	require.Equal(t, controlOf(wire.ClientMessage{Type: wire.TypeExit, Exit: &wire.Exit{Code: -1, Signal: "SIGKILL"}}), exit)
}

func TestRelayKillsAGuestThatClosedItsConnectionAtTheStopTimeout(t *testing.T) {
	r := startRelay(t.Context(), t, emptyTree)

	require.NoError(t, r.guest.Close())
	exit := <-r.sent
	<-r.ended

	require.Equal(t, controlOf(wire.ClientMessage{Type: wire.TypeExit, Exit: &wire.Exit{Code: -1, Signal: "SIGKILL"}}), exit)
}

func TestRelayEndsWithTheClientsStream(t *testing.T) {
	cases := []struct {
		name string
		end  func(r *relayed, cancel context.CancelFunc)
	}{
		{"a frame the client may not send", func(r *relayed, _ context.CancelFunc) {
			_ = wire.Write(r.client, wire.ClientMessage{Type: wire.TypeReady})
		}},
		{"the end of the stream", func(r *relayed, _ context.CancelFunc) { _ = r.client.Close() }},
		{"the end of its context", func(_ *relayed, cancel context.CancelFunc) { cancel() }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			r := startRelay(ctx, t, emptyTree)

			c.end(r, cancel)

			<-r.ended
		})
	}
}

// pipeResponse is a response that streams to a pipe.
type pipeResponse struct {
	*io.PipeWriter
}

func (pipeResponse) Header() http.Header { return http.Header{} }
func (pipeResponse) WriteHeader(int)     {}
func (pipeResponse) Flush()              {}

func TestServeWorkerRelaysTheGuestOfTheVMItStarts(t *testing.T) {
	dir := t.TempDir()
	control, err := net.Listen("unix", filepath.Join(dir, "control"))
	require.NoError(t, err)
	workspace, err := net.Listen("unix", filepath.Join(dir, "workspace"))
	require.NoError(t, err)
	guest, err := net.Dial("unix", control.Addr().String())
	require.NoError(t, err)
	files, err := net.Dial("unix", workspace.Addr().String())
	require.NoError(t, err)
	var p *process
	s := &Supervisor{config: Config{BootTimeout: time.Hour, StopTimeout: time.Hour, Workspace: vfs.Tree()}, start: func(ctx context.Context) (*process, error) {
		p = vm(ctx, guest, files)
		p.control, p.workspace = control, workspace
		return p, nil
	}}
	var open bytes.Buffer
	require.NoError(t, wire.Write(&open, wire.ClientMessage{Type: wire.TypeOpen, Session: "s"}))
	requests, client := io.Pipe()
	responses, response := io.Pipe()
	served := make(chan struct{})
	go func() {
		defer close(served)
		s.serveWorker(pipeResponse{response}, httptest.NewRequestWithContext(t.Context(), http.MethodPost, wire.StreamPath, io.MultiReader(&open, requests)))
	}()

	require.NoError(t, wire.Write(guest, wire.GuestMessage{Type: wire.TypeReady}))
	ready, readyErr := wire.Read[wire.ClientMessage](responses)
	require.NoError(t, wire.Write(client, wire.ClientMessage{Type: wire.TypeRun, Script: "ls"}))
	run, runErr := wire.Read[wire.GuestMessage](guest)
	require.NoError(t, guest.Close())
	require.NoError(t, client.Close())
	<-served

	require.NoError(t, errors.Join(readyErr, runErr))
	require.Equal(t, wire.TypeReady, ready.Message.Type)
	require.Equal(t, "ls", run.Message.Script)
	require.Equal(t, &wire.Exit{Code: -1, Signal: "SIGKILL"}, p.status)
}

func TestServeWorkerSendsWhyItHasNoWorker(t *testing.T) {
	cases := []struct {
		name  string
		start func(context.Context) (*process, error)
		want  wire.ClientMessage
	}{
		{"a VM that cannot start", func(context.Context) (*process, error) { return nil, errors.New("no firecracker") }, wire.ClientMessage{Type: wire.TypeRefused, Status: http.StatusInternalServerError, Error: "the worker could not start"}},
		{"a guest that does not connect in the boot timeout", func(ctx context.Context) (*process, error) {
			p := vm(ctx)
			var err error
			p.control, err = net.Listen("unix", filepath.Join(t.TempDir(), "control"))
			require.NoError(t, err)
			p.workspace, err = net.Listen("unix", filepath.Join(t.TempDir(), "workspace"))
			require.NoError(t, err)
			return p, nil
		}, wire.ClientMessage{Type: wire.TypeExit, Exit: &wire.Exit{Code: -1, Signal: "SIGKILL"}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var open bytes.Buffer
			require.NoError(t, wire.Write(&open, wire.ClientMessage{Type: wire.TypeOpen, Session: "s"}))
			response := httptest.NewRecorder()

			(&Supervisor{config: Config{BootTimeout: time.Millisecond}, start: c.start}).serveWorker(response, httptest.NewRequestWithContext(t.Context(), http.MethodPost, wire.StreamPath, &open))

			got, err := wire.Read[wire.ClientMessage](response.Body)
			require.NoError(t, err)
			require.Equal(t, c.want, got.Message)
		})
	}
}

func TestServeWorkerRefusesAStreamThatDoesNotStartWithOpen(t *testing.T) {
	var run bytes.Buffer
	require.NoError(t, wire.Write(&run, wire.ClientMessage{Type: wire.TypeRun}))
	response := httptest.NewRecorder()

	(&Supervisor{}).serveWorker(response, httptest.NewRequestWithContext(t.Context(), http.MethodPost, wire.StreamPath, &run))

	require.Equal(t, http.StatusBadRequest, response.Code)
}
