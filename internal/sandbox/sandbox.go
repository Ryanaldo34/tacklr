// Package sandbox is the session runtime's client for sandboxed workers.
//
// A supervisor (package sandbox/supervisor) runs on each sandbox host. The
// client opens one HTTP/2 stream over mTLS to it for each worker. The
// worker is a Firecracker microVM with no network: it runs untrusted,
// agent-written code. Run runs a bash script in the VM's /workspace,
// which the supervisor serves from the session's tree, opened with the
// bindings of the run; its folders ask the client for their credentials,
// which it gets from its own source for the root of the session's tree.
//
//	client := sandbox.NewClient("worker-host:7443", tlsConfig, creds)
//	worker, err := client.Start(ctx, sessionID, rootID)
//	if err != nil { ... }
//	defer worker.Close()
//	code, err := worker.Run(ctx, "ls work | wc -l", bindings, &stdout, &stderr)
//
// A worker lives as long as its stream. Close ends the stream, and the
// supervisor then kills the worker.
package sandbox

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/ryanaldo34/tacklr/internal/telemetry"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/internal/wire/frame"
	wire "github.com/ryanaldo34/tacklr/internal/wire/sandbox"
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
// script, or the session's tree could not open with the run's bindings: a
// reason other than the script's exit. The worker stays up.
type RunError struct {
	Message string
}

func (e *RunError) Error() string {
	return "sandbox: the worker could not run the script: " + e.Message
}

// RefusedError is the error of Start when the supervisor refuses to start a
// worker: 400 when the stream does not start with open, 403 when the client
// is not authorized, 500 when Firecracker cannot start.
type RefusedError struct {
	StatusCode int
	Message    string
}

func (e *RefusedError) Error() string {
	return fmt.Sprintf("sandbox: the supervisor refused the worker: %d %s", e.StatusCode, e.Message)
}

// Credentials is the source of the users' credentials the workers'
// folders get, by the id of a session tree's root. Get is the credential
// name, fault.ErrAuthExpired when the user has none. Refresh is a new
// credential for stale, which a source refused or which expires soon;
// fault.ErrAuthExpired when the user must reconnect. Any other error is
// transient.
type Credentials interface {
	Get(ctx context.Context, root, name string) (wire.Credential, error)
	Refresh(ctx context.Context, root string, stale wire.Credential) (wire.Credential, error)
}

// Client starts workers on one supervisor, and answers their folders'
// credential requests from creds.
type Client struct {
	url   *url.URL
	http  *http.Client
	creds Credentials
}

// NewClient returns a client for the supervisor at address (host:port).
// config must have the client certificate and the roots that verify the
// supervisor. The client requires TLS 1.3 and HTTP/2. creds is where the
// workers' folders get their credentials, for the root of the session's
// tree: the supervisor holds none, and asks the client on the worker's
// stream.
func NewClient(address string, config *tls.Config, creds Credentials) *Client {
	clientTLS := config.Clone()
	clientTLS.MinVersion = tls.VersionTLS13
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	return &Client{
		creds: creds,
		url:   &url.URL{Scheme: "https", Host: address, Path: wire.StreamPath},
		http: &http.Client{Transport: &http.Transport{
			TLSClientConfig: clientTLS,
			Protocols:       protocols,
		}},
	}
}

// Start starts a worker for session, of the tree whose root is root,
// whose credentials the client gives the supervisor's tree, and returns
// when it is ready. The worker's /workspace is empty until its first run. ctx limits
// only the wait, and its trace has the VM's boot. The worker lives until
// Close, or until it ends.
//
// Start returns a *RefusedError if the supervisor refuses the worker, an
// *ExitError if the worker ends before it is ready, and ctx.Err() if ctx
// ends first.
func (c *Client) Start(ctx context.Context, session, root string) (*Worker, error) {
	streamCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	var open bytes.Buffer
	_ = wire.Write(wire.NewWriter(&open), wire.ClientMessage{Type: wire.TypeOpen, Session: session, Trace: telemetry.Inject(ctx)})
	requests, send := io.Pipe()
	request := (&http.Request{
		Method: http.MethodPost,
		URL:    c.url,
		Header: http.Header{},
		Body: struct {
			io.Reader
			io.Closer
		}{io.MultiReader(&open, requests), requests},
	}).WithContext(streamCtx)
	stopWaiting := context.AfterFunc(ctx, cancel)
	defer stopWaiting()
	response, err := c.http.Do(request)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("sandbox: start a worker: %w", err)
	}
	if response.StatusCode != http.StatusOK {
		message, _ := io.ReadAll(io.LimitReader(response.Body, maxRefusal))
		_ = response.Body.Close()
		cancel()
		return nil, &RefusedError{StatusCode: response.StatusCode, Message: strings.TrimSpace(string(message))}
	}
	w := &Worker{root: root, creds: c.creds, cancel: cancel, pipe: send, send: wire.NewWriter(send), body: response.Body, recv: wire.NewReader(response.Body)}
	if _, err := w.read(ctx, io.Discard, io.Discard); err != nil {
		return nil, err
	}
	return w, nil
}

// Worker is one running worker of a session of the tree whose root is
// root, whose folders get their credentials from creds. Runs on it go one
// at a time (running).
type Worker struct {
	root   string
	creds  Credentials
	cancel context.CancelFunc
	pipe   *io.PipeWriter
	send   *frame.Writer
	body   io.ReadCloser
	recv   *frame.Reader

	running sync.Mutex
}

// Run runs script with bash in the worker's /workspace and returns its exit
// code. The supervisor serves /workspace from the session's tree opened
// with bindings, the run's own (the turn's mounts, which hold no secret),
// and opens it again only when they differ from the last run's. The
// script's stdout and stderr go to stdout and stderr as they come, one
// write at a time. Runs on one worker go one at a time.
//
// Run returns an error that is frame.ErrTooLarge if script and bindings
// are larger than a message (1 MiB); a *fault.Expired naming the credentials that lapsed during the
// run, the names of their folders, which the supervisor stopped at the
// first; and a *RunError if the worker's runtime could not run the script
// or the tree could not open with bindings. After these, the worker stays
// up. Run returns an error that is ErrExited if the worker has ended or
// ends first. A run cannot be stopped part way: if ctx ends first, Run
// closes the worker and returns ctx.Err(). After these, the worker is
// closed.
func (w *Worker) Run(ctx context.Context, script string, bindings []mount.Binding, stdout, stderr io.Writer) (int, error) {
	w.running.Lock()
	defer w.running.Unlock()
	err := wire.Write(w.send, wire.ClientMessage{Type: wire.TypeRun, Script: script, Bindings: bindings, Trace: telemetry.Inject(ctx)})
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

// Close ends the stream, so the supervisor kills the worker. Call it when
// done with the worker.
func (w *Worker) Close() {
	_ = w.pipe.CloseWithError(ErrExited)
	w.cancel()
	_ = w.body.Close()
}

// read takes the supervisor's frames, writes a run's output to stdout
// and stderr and answers its folders' credential requests, until ready or
// done, which it returns. It closes the worker and returns an error when
// the worker ends, the stream fails, or ctx ends first.
func (w *Worker) read(ctx context.Context, stdout, stderr io.Writer) (wire.ClientMessage, error) {
	stop := context.AfterFunc(ctx, w.Close)
	defer stop()
	for {
		f, err := wire.Read[wire.ClientMessage](w.recv)
		m := f.Message
		switch {
		case err != nil && ctx.Err() != nil:
			err = ctx.Err()
		case err != nil:
			err = fmt.Errorf("%w: the stream ended before the worker's exit: %w", ErrExited, err)
		case f.Kind == wire.KindStdout:
			_, _ = stdout.Write(f.Data)
			continue
		case f.Kind == wire.KindStderr:
			_, _ = stderr.Write(f.Data)
			continue
		case m.Type == wire.TypeCredentialsGet || m.Type == wire.TypeCredentialsRefresh:
			if err = wire.Write(w.send, w.answer(ctx, m)); err == nil {
				continue
			}
			err = fmt.Errorf("%w: a credentials answer could not be sent: %w", ErrExited, err)
		case m.Type == wire.TypeExit:
			err = &ExitError{Exit: *m.Exit}
		default:
			return m, nil
		}
		w.Close()
		return wire.ClientMessage{}, err
	}
}

// answer is the answer to the supervisor's credentials request m, for the
// root of the worker's tree: the credential its creds give, Expired naming
// it when the user has none or must reconnect, or the error of one it
// could not get.
func (w *Worker) answer(ctx context.Context, m wire.ClientMessage) wire.ClientMessage {
	var c wire.Credential
	var err error
	if m.Type == wire.TypeCredentialsGet {
		c, err = w.creds.Get(ctx, w.root, m.Name)
	} else {
		c, err = w.creds.Refresh(ctx, w.root, m.Credential)
	}
	a := wire.ClientMessage{Type: wire.TypeCredentials, Re: m.ID, Credential: c}
	switch {
	case errors.Is(err, fault.ErrAuthExpired):
		a.Expired = []string{m.Name}
	case err != nil:
		a.Error = err.Error()
	}
	return a
}
