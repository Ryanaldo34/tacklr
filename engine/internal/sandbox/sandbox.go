// Package sandbox is the session runtime's client for sandboxed workers.
//
// A supervisor (package sandbox/supervisor) runs on each sandbox host, and
// a file gateway (package sandbox/gateway) serves the workers' files. For
// each worker the client opens one HTTP/2 stream over mTLS to each: a
// grant on the gateway, then the worker on the supervisor, which it tells
// the gateway and the grant. The worker is a Firecracker microVM with no
// network: it runs untrusted, agent-written code. Run runs a bash script
// in the VM's /workspace, which the supervisor serves from the tree the
// gateway opens with the bindings of the run; its folders ask the client
// for their credentials on the grant stream, which it gets from its own
// source for the root of the session's tree, so no credential reaches the
// sandbox host. The folders the agent host serves send their calls on the
// grant stream too, and the client answers them with its Files.
//
//	client := sandbox.NewClient(sandbox.Endpoint{Address: "worker-host:7443", TLS: supervisorTLS},
//		sandbox.Endpoint{Address: "gateway:7443", TLS: gatewayTLS}, creds, files)
//	worker, err := client.Start(ctx, sessionID, rootID)
//	if err != nil { ... }
//	defer worker.Close()
//	code, err := worker.Run(ctx, "ls work | wc -l", bindings, &stdout, &stderr)
//
// A worker lives as long as its streams. Close ends them: the supervisor
// then kills the worker, and the gateway ends its grant. A worker whose
// grant ends first is closed.
package sandbox

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"sync"

	wire "github.com/ryanaldo34/tacklr/engine/internal/wire/sandbox"
	"github.com/ryanaldo34/tacklr/internal/telemetry"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/internal/wire/frame"
	gw "github.com/ryanaldo34/tacklr/internal/wire/gateway"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// maxRefusal is the most bytes of a refusal's body that an error keeps.
const maxRefusal = 1 << 10

// Exit is how a worker's VM ended: the exit of its Firecracker process.
// Signal SIGKILL means that the supervisor killed the VM.
type Exit = wire.Exit

// ErrExited is the error of a run on a worker that has ended: an
// *ExitError when the supervisor sent the VM's exit.
var ErrExited = errors.New("sandbox: the worker has ended")

// ExitError is the error of Start and Run when the worker's VM ends first.
// It is ErrExited.
type ExitError struct {
	Exit Exit
}

func (e *ExitError) Error() string {
	return strings.TrimSpace(fmt.Sprintf("sandbox: the worker ended: code %d %s", e.Exit.Code, e.Exit.Signal))
}

func (e *ExitError) Unwrap() error {
	return ErrExited
}

// RunError is the error of Run when the worker's runtime could not run the
// script, or the session's tree could not open, on the file gateway with
// the run's bindings or on the supervisor: a reason other than the
// script's exit. The worker stays up.
type RunError struct {
	Message string
}

func (e *RunError) Error() string {
	return "sandbox: the worker could not run the script: " + e.Message
}

// RefusedError is the error of Start when the file gateway refuses the
// worker's grant or the supervisor refuses to start it (By, "gateway" or
// "supervisor"): 400 when the stream does not start with open, 403 when
// the client is not authorized, 500 when its VM cannot boot.
type RefusedError struct {
	By         string
	StatusCode int
	Message    string
}

func (e *RefusedError) Error() string {
	return fmt.Sprintf("sandbox: the %s refused the worker: %d %s", e.By, e.StatusCode, e.Message)
}

// Credentials is the source of the users' credentials the workers'
// folders get, by the id of a session tree's root. Get is the credential
// name, fault.ErrAuthExpired when the user has none. Refresh is a new
// credential for stale, which a source refused or which expires soon;
// fault.ErrAuthExpired when the user must reconnect. Any other error is
// transient.
type Credentials interface {
	Get(ctx context.Context, root, name string) (gw.Credential, error)
	Refresh(ctx context.Context, root string, stale gw.Credential) (gw.Credential, error)
}

// Files answers c, a call of a folder the agent host serves, of the
// session and the root of the tree c names, with data a write's bytes:
// its result, with a read's bytes, or the error of a call that failed,
// one that did not reach the agent host among them.
type Files func(ctx context.Context, c gw.FileCall, data []byte) (gw.FileResult, []byte)

// Endpoint is where the client dials a supervisor or a file gateway: its
// address, host:port, and the TLS configuration with the client
// certificate and the roots that verify it. Its server name, TLS's
// ServerName or else the address's host, is the name the server's
// certificate is valid for.
type Endpoint struct {
	Address string
	TLS     *tls.Config
}

// Client starts workers on one supervisor, whose files one file gateway
// serves, and answers their folders' credential requests from creds.
type Client struct {
	supervisor, grant *url.URL
	// gateway is the gateway's address, which the supervisor dials, and
	// name the supervisor's server name, which the grant pins.
	gateway, gatewayName, name string
	supervisorHTTP, grantHTTP  *http.Client
	creds                      Credentials
	files                      Files
}

// NewClient returns a client for supervisor, whose workers' files gateway
// serves. Each TLS configuration must have the client certificate and the
// roots that verify the server. The client requires TLS 1.3 and HTTP/2.
// creds is where the workers' folders get their credentials, for the
// root of the session's tree: the gateway holds none, and asks the client
// on the worker's grant stream. files answers the calls of the folders the
// agent host serves, which the gateway sends on the same stream.
func NewClient(supervisor, gateway Endpoint, creds Credentials, files Files) *Client {
	name := supervisor.TLS.ServerName
	if name == "" {
		name, _, _ = net.SplitHostPort(supervisor.Address)
	}
	return &Client{
		supervisor:     &url.URL{Scheme: "https", Host: supervisor.Address, Path: wire.StreamPath},
		grant:          &url.URL{Scheme: "https", Host: gateway.Address, Path: gw.GrantPath},
		gateway:        gateway.Address,
		gatewayName:    gateway.TLS.ServerName,
		name:           name,
		supervisorHTTP: http2Client(supervisor.TLS),
		grantHTTP:      http2Client(gateway.TLS),
		creds:          creds,
		files:          files,
	}
}

// http2Client is an HTTP/2 client over config, with TLS 1.3 at least.
func http2Client(config *tls.Config) *http.Client {
	clientTLS := config.Clone()
	clientTLS.MinVersion = tls.VersionTLS13
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	return &http.Client{Transport: &http.Transport{TLSClientConfig: clientTLS, Protocols: protocols}}
}

// stream is one open HTTP/2 stream: what the client sends (pipe), and what
// the server answers (body) with its response's header.
type stream struct {
	pipe   *io.PipeWriter
	body   io.ReadCloser
	header http.Header
}

// open opens a stream to u through client, in ctx, whose first message is
// first, and returns it once the server, by, answers 200. A refusal is a
// *RefusedError; any other failure an error that names by.
func open(ctx context.Context, client *http.Client, u *url.URL, by string, first []byte) (stream, error) {
	requests, pipe := io.Pipe()
	request := (&http.Request{
		Method: http.MethodPost,
		URL:    u,
		Header: http.Header{},
		Body: struct {
			io.Reader
			io.Closer
		}{io.MultiReader(bytes.NewReader(first), requests), requests},
	}).WithContext(ctx)
	response, err := client.Do(request)
	if err != nil {
		return stream{}, fmt.Errorf("sandbox: start a worker on the %s: %w", by, err)
	}
	if response.StatusCode != http.StatusOK {
		message, _ := io.ReadAll(io.LimitReader(response.Body, maxRefusal))
		_ = response.Body.Close()
		return stream{}, &RefusedError{By: by, StatusCode: response.StatusCode, Message: strings.TrimSpace(string(message))}
	}
	return stream{pipe: pipe, body: response.Body, header: response.Header}, nil
}

// Start starts a worker for session, of the tree whose root is root,
// whose credentials the client gives the gateway, and returns when it is
// ready: it opens the worker's grant on the gateway, then the worker on
// the supervisor. The worker's /workspace is empty until its first run.
// ctx limits only the wait, and its trace has the VM's boot. The worker
// lives until Close, or until it or its grant ends.
//
// Start returns a *RefusedError if the gateway or the supervisor refuses
// the worker, an *ExitError if the worker ends before it is ready, and
// ctx.Err() if ctx ends first.
func (c *Client) Start(ctx context.Context, session, root string) (*Worker, error) {
	streamCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stopWaiting := context.AfterFunc(ctx, cancel)
	defer stopWaiting()
	var first bytes.Buffer
	_ = gw.Write(gw.NewWriter(&first), gw.Message{Type: gw.TypeOpen, Session: session, Root: root, Supervisor: c.name, Trace: telemetry.Inject(ctx)})
	grant, err := open(streamCtx, c.grantHTTP, c.grant, "gateway", first.Bytes())
	if err != nil {
		cancel()
		return nil, err
	}
	first.Reset()
	_ = wire.Write(wire.NewWriter(&first), wire.ClientMessage{Type: wire.TypeOpen, Session: session, Gateway: c.gateway, GatewayName: c.gatewayName, Grant: grant.header.Get(gw.GrantHeader), Trace: telemetry.Inject(ctx)})
	worker, err := open(streamCtx, c.supervisorHTTP, c.supervisor, "supervisor", first.Bytes())
	if err != nil {
		_ = grant.body.Close()
		cancel()
		return nil, err
	}
	w := &Worker{
		session: session, root: root, creds: c.creds, files: c.files, cancel: cancel,
		pipe: worker.pipe, send: wire.NewWriter(worker.pipe), body: worker.body, recv: wire.NewReader(worker.body),
		grantPipe: grant.pipe, grantSend: gw.NewWriter(grant.pipe), grantBody: grant.body,
		bound: make(chan gw.Message, 1),
	}
	go w.serveGrant(streamCtx, gw.NewReader(grant.body))
	if _, err := w.read(ctx, io.Discard, io.Discard); err != nil {
		return nil, err
	}
	return w, nil
}

// Worker is one running worker of session, of the tree whose root is
// root, whose folders get their credentials from creds, and the folders
// the agent host serves their calls' results from files. Runs on it go
// one at a time (running), and so do the binds of its grant.
type Worker struct {
	session, root string
	creds         Credentials
	files         Files
	cancel        context.CancelFunc
	pipe          *io.PipeWriter
	send          *frame.Writer
	body          io.ReadCloser
	recv          *frame.Reader

	grantPipe *io.PipeWriter
	grantSend *frame.Writer
	grantBody io.ReadCloser
	bound     chan gw.Message

	running  sync.Mutex
	binds    uint64
	isBound  bool
	bindings []mount.Binding
}

// Run runs script with bash in the worker's /workspace and returns its exit
// code. The gateway serves /workspace from the session's tree opened with
// bindings, the run's own (the turn's mounts, which hold no secret), and
// opens it again only when they differ from the last bound run's. The
// script's stdout and stderr go to stdout and stderr as they come, one
// write at a time. Runs on one worker go one at a time.
//
// Run returns an error that is frame.ErrTooLarge if script or bindings
// are larger than a message (1 MiB); a *fault.Expired naming the
// credentials that lapsed while the tree opened or during the run, the
// names of their folders, which the supervisor stopped at the first; and
// a *RunError if the worker's runtime could not run the script or the
// tree could not open. After these, the worker stays up. Run returns an
// error that is ErrExited if the worker or its grant has ended or ends
// first. A run cannot be stopped part way: if ctx ends first, Run closes
// the worker and returns ctx.Err(). After these, the worker is closed.
func (w *Worker) Run(ctx context.Context, script string, bindings []mount.Binding, stdout, stderr io.Writer) (int, error) {
	w.running.Lock()
	defer w.running.Unlock()
	if !w.isBound || !reflect.DeepEqual(bindings, w.bindings) {
		if err := w.bind(ctx, bindings); err != nil {
			return -1, err
		}
	}
	err := wire.Write(w.send, wire.ClientMessage{Type: wire.TypeRun, Script: script, Trace: telemetry.Inject(ctx)})
	switch {
	case errors.Is(err, frame.ErrTooLarge):
		return -1, err
	case err != nil:
		w.Close()
		return -1, fmt.Errorf("%w: the run could not be sent: %w", ErrExited, err)
	}
	done, err := w.read(ctx, stdout, stderr)
	if err != nil {
		return -1, err
	}
	switch {
	case len(done.Expired) > 0:
		return -1, &fault.Expired{Credentials: done.Expired}
	case done.Error != "":
		return -1, &RunError{Message: done.Error}
	}
	return done.Code, nil
}

// bind has the gateway open the session's tree with bindings, and waits
// for it to answer.
func (w *Worker) bind(ctx context.Context, bindings []mount.Binding) error {
	w.binds++
	err := gw.Write(w.grantSend, gw.Message{Type: gw.TypeBind, ID: w.binds, Bindings: bindings, Trace: telemetry.Inject(ctx)})
	if errors.Is(err, frame.ErrTooLarge) {
		return err
	}
	select {
	case m, ok := <-w.bound:
		switch {
		case !ok:
			return fmt.Errorf("%w: the grant ended", ErrExited)
		case len(m.Expired) > 0:
			return &fault.Expired{Credentials: m.Expired}
		case m.Error != "":
			return &RunError{Message: "the workspace could not open: " + m.Error}
		}
		w.isBound, w.bindings = true, bindings
		return nil
	case <-ctx.Done():
		w.Close()
		return ctx.Err()
	}
}

// Close ends the streams, so the supervisor kills the worker and the
// gateway ends its grant. Call it when done with the worker.
func (w *Worker) Close() {
	_ = w.pipe.CloseWithError(ErrExited)
	_ = w.grantPipe.CloseWithError(ErrExited)
	w.cancel()
	_ = w.body.Close()
	_ = w.grantBody.Close()
}

// serveGrant takes the gateway's messages on the grant stream from recv
// until it ends, which closes the worker and bound: it answers each
// credentials request, answers each file call as it goes on (file), and
// hands each bound to the bind that waits for it. A worker has one bind
// at a time, so a bound never waits for bound's room.
func (w *Worker) serveGrant(ctx context.Context, recv *frame.Reader) {
	defer close(w.bound)
	defer w.Close()
	for {
		m, err := gw.Read(recv)
		switch {
		case err != nil:
			return
		case m.Type == gw.TypeBound:
			w.bound <- m
		case m.Type == gw.TypeCredentialsGet || m.Type == gw.TypeCredentialsRefresh:
			_ = gw.Write(w.grantSend, w.answer(ctx, m))
		case m.Type == gw.TypeFile:
			go func() { _ = gw.Write(w.grantSend, w.file(ctx, m)) }()
		}
	}
}

// read takes the supervisor's frames and writes a run's output to stdout
// and stderr, until ready or done, which it returns. It closes the worker
// and returns an error when the worker ends, the stream fails, or ctx ends
// first.
func (w *Worker) read(ctx context.Context, stdout, stderr io.Writer) (wire.ClientMessage, error) {
	stop := context.AfterFunc(ctx, w.Close)
	defer stop()
	for {
		f, err := wire.Read[wire.ClientMessage](w.recv)
		m := f.Message
		switch {
		case err != nil:
			err = cmp.Or(ctx.Err(), fmt.Errorf("%w: the stream ended before the worker's exit: %w", ErrExited, err))
		case f.Kind == wire.KindStdout:
			_, _ = stdout.Write(f.Data)
			continue
		case f.Kind == wire.KindStderr:
			_, _ = stderr.Write(f.Data)
			continue
		case m.Type == wire.TypeExit:
			err = &ExitError{Exit: *m.Exit}
		default:
			return m, nil
		}
		w.Close()
		return wire.ClientMessage{}, err
	}
}

// file is the answer to the gateway's file call m, of the worker's
// session and the root of its tree, in the trace m carries: the result
// files gives.
func (w *Worker) file(ctx context.Context, m gw.Message) gw.Message {
	c := m.File
	c.Session, c.Root = w.session, w.root
	r, data := w.files(telemetry.Carrier(m.Trace).Context(ctx), c, m.Data)
	return gw.Message{Type: gw.TypeFileResult, Re: m.ID, Result: r, Data: data}
}

// answer is the answer to the gateway's credentials request m, for the
// root of the worker's tree: the credential its creds give, Expired
// naming it when the user has none or must reconnect, or the error of one
// it could not get.
func (w *Worker) answer(ctx context.Context, m gw.Message) gw.Message {
	var c gw.Credential
	var err error
	if m.Type == gw.TypeCredentialsGet {
		c, err = w.creds.Get(ctx, w.root, m.Name)
	} else {
		c, err = w.creds.Refresh(ctx, w.root, m.Credential)
	}
	a := gw.Message{Type: gw.TypeCredentials, Re: m.ID, Credential: c}
	switch {
	case errors.Is(err, fault.ErrAuthExpired):
		a.Expired = []string{m.Name}
	case err != nil:
		a.Error = err.Error()
	}
	return a
}
