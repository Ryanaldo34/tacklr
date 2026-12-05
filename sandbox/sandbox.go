// Package sandbox is the session runtime's client for sandboxed workers.
//
// A supervisor (package sandbox/supervisor) runs on each sandbox host. The
// client opens one HTTP/2 stream over mTLS to it for each worker. The
// worker is a Firecracker microVM with no network: it runs untrusted,
// agent-written code. Run runs a bash script in the VM's /workspace,
// which the supervisor serves from the session's tree, opened with the
// bindings of the run.
//
//	client := sandbox.NewClient("worker-host:7443", tlsConfig)
//	worker, err := client.Start(ctx, sessionID, bindings)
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

	"github.com/ryanaldo34/tacklr/sandbox/internal/wire"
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

// errClosed ends the request body when the client closes a worker.
var errClosed = errors.New("sandbox: the client closed the worker")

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
// is not authorized, 502 when the session's workspace cannot open, 500 when
// Firecracker cannot start.
type RefusedError struct {
	StatusCode int
	Message    string
}

func (e *RefusedError) Error() string {
	return fmt.Sprintf("sandbox: the supervisor refused the worker: %d %s", e.StatusCode, e.Message)
}

// Client starts workers on one supervisor.
type Client struct {
	url  *url.URL
	http *http.Client
}

// NewClient returns a client for the supervisor at address (host:port).
// config must have the client certificate and the roots that verify the
// supervisor. The client requires TLS 1.3 and HTTP/2.
func NewClient(address string, config *tls.Config) *Client {
	clientTLS := config.Clone()
	clientTLS.MinVersion = tls.VersionTLS13
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	return &Client{
		url: &url.URL{Scheme: "https", Host: address, Path: wire.StreamPath},
		http: &http.Client{Transport: &http.Transport{
			TLSClientConfig: clientTLS,
			Protocols:       protocols,
		}},
	}
}

// Start starts a worker for session and returns when it is ready. The
// supervisor opens the session's tree with bindings (the turn's mounts and
// their credentials), and the worker sees it at /workspace. ctx limits only
// the wait. The worker lives until Close, or until it ends.
//
// Start returns a *RefusedError if the supervisor refuses the worker, an
// *ExitError if the worker ends before it is ready, and ctx.Err() if ctx
// ends first.
func (c *Client) Start(ctx context.Context, session string, bindings []mount.Binding) (*Worker, error) {
	streamCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	var open bytes.Buffer
	if err := wire.Write(&open, wire.Message{Type: wire.TypeOpen, Session: session, Bindings: bindings}); err != nil {
		cancel()
		return nil, err
	}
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
	response, err := c.http.Do(request)
	stopWaiting()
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
	w := &Worker{cancel: cancel, send: send, done: make(chan struct{})}
	if _, err := w.calls.Call(ctx, func(uint64) { go w.read(response.Body) }); err != nil {
		w.Close()
		return nil, err
	}
	return w, nil
}

// Worker is one running worker.
type Worker struct {
	cancel context.CancelFunc

	// running lets one run go at a time.
	running sync.Mutex

	// calls pairs requests with their replies: ready is the reply to the
	// open, call 0.
	calls wire.Calls

	// mu guards the writes to send, and stdout and stderr.
	mu             sync.Mutex
	send           *io.PipeWriter
	stdout, stderr io.Writer

	// done closes when the stream has ended.
	done chan struct{}
}

// Run runs script with bash in the worker's /workspace and returns its exit
// code. The supervisor serves /workspace from the session's tree opened
// with bindings, the run's own (the turn's mounts and their credentials).
// The script's stdout and stderr go to stdout and stderr as they come, one
// write at a time. Runs on one worker go one at a time.
//
// Run returns a *RunError if the worker's runtime could not run the script
// or the tree could not open with bindings, and an error that is ErrExited
// if the worker ends first. A run cannot be stopped part way: if ctx ends
// first, Run closes the worker and returns ctx.Err(). After any error but
// a *RunError, the worker is closed.
func (w *Worker) Run(ctx context.Context, script string, bindings []mount.Binding, stdout, stderr io.Writer) (int, error) {
	w.running.Lock()
	defer w.running.Unlock()
	w.mu.Lock()
	w.stdout, w.stderr = stdout, stderr
	w.mu.Unlock()
	done, err := w.calls.Call(ctx, func(id uint64) {
		w.mu.Lock()
		_ = wire.Write(w.send, wire.Message{Type: wire.TypeRun, ID: id, Script: script, Bindings: bindings})
		w.mu.Unlock()
	})
	if err != nil {
		w.Close()
		return -1, err
	}
	if done.Error != "" {
		return -1, &RunError{Message: done.Error}
	}
	return *done.Code, nil
}

// Close ends the stream, so the supervisor kills the worker, and waits for
// the stream to end. Call it when done with the worker.
func (w *Worker) Close() {
	_ = w.send.CloseWithError(errClosed)
	w.cancel()
	<-w.done
}

// read takes the supervisor's messages until the stream ends.
func (w *Worker) read(body io.ReadCloser) {
	defer close(w.done)
	defer w.cancel()
	defer body.Close()
	for {
		frame, err := wire.Read(body)
		if err != nil {
			w.end(fmt.Errorf("%w: the stream ended before the worker's exit: %w", ErrExited, err))
			return
		}
		w.mu.Lock()
		stdout, stderr := w.stdout, w.stderr
		w.mu.Unlock()
		m := frame.Message
		switch {
		case frame.Kind == wire.KindStdout:
			_, _ = stdout.Write(frame.Data)
		case frame.Kind == wire.KindStderr:
			_, _ = stderr.Write(frame.Data)
		case m.Type == wire.TypeReady || m.Type == wire.TypeDone:
			w.calls.Reply(m)
		case m.Type == wire.TypeExit:
			w.end(&ExitError{Exit: *m.Exit})
			return
		case m.Type == wire.TypeRefused:
			w.end(&RefusedError{StatusCode: *m.Code, Message: m.Error})
			return
		}
	}
}

// end records err as how the worker ended, ends each request that waits
// for a reply, and makes every later send fail.
func (w *Worker) end(err error) {
	w.calls.End(err)
	_ = w.send.CloseWithError(ErrExited)
}
