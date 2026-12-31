// Package registrytest is an agent host's side of the link, at the frame
// level, for tests of the engine: it registers a manifest with a
// registry's handler and attaches the streams the engine asks for over
// in-memory pipes in place of HTTP/2 streams, and the test reads and
// writes each stream's frames.
package registrytest

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/sandbox"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/frame"
	"github.com/ryanaldo34/tacklr/message"
)

// Certificate is the client certificate every stream of the test's agent
// host carries, and ID its URI SAN, which the registry's
// Config.AgentHosts must list.
var (
	Certificate = &x509.Certificate{Raw: []byte("agent host"), URIs: []*url.URL{{Scheme: "spiffe", Host: "tacklr.test", Path: "/agenthost"}}}
	ID          = Certificate.URIs[0].String()
)

// ErrReset is what a stream's reader and writer fail with once either
// side reset it.
var ErrReset = errors.New("registrytest: the stream was reset")

// Host is a registration of the test's agent host.
type Host struct {
	control *Stream
	read    chan struct{}
	streams sync.WaitGroup
}

// Register registers m with s on the registry served by h, and serves
// each stream the registry asks for with serve, each in its own
// goroutine, until the test ends or HangUp. It fails with the registry's
// refusal. The test ends only once each serve returned.
func Register(t testing.TB, h http.Handler, m agenthost.Manifest, s agenthost.Secrets, serve func(*Stream)) (*Host, error) {
	t.Helper()
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	control := open(h, agenthost.PathRegister)
	if _, err := control.Ask("", agenthost.TypeRegister, agenthost.Register{Protocol: agenthost.Protocol, Manifest: raw, Secrets: s}, new(agenthost.Registered)); err != nil {
		control.Reset()
		return nil, err
	}
	host := &Host{control: control, read: make(chan struct{})}
	t.Cleanup(func() {
		host.HangUp()
		host.streams.Wait()
	})
	go func() {
		defer close(host.read)
		for {
			e, err := control.Recv()
			if err != nil {
				return
			}
			var work agenthost.Work
			if e.Type != agenthost.TypeWork || e.Decode(&work) != nil {
				continue
			}
			stream := open(h, work.Endpoint.Path())
			stream.Endpoint = work.Endpoint
			_ = stream.Send(agenthost.New(agenthost.TypeAttach, nil, agenthost.Attach{Ticket: work.Ticket}))
			host.streams.Go(func() {
				defer stream.Reset()
				serve(stream)
			})
		}
	}()
	return host, nil
}

// HangUp ends the registration's control stream, and waits until the
// registry saw it end.
func (h *Host) HangUp() {
	h.control.Reset()
	<-h.read
}

// Stream is the agent host's side of one stream: the endpoint the engine
// asked it to open, and the frames on it.
type Stream struct {
	Endpoint agenthost.Endpoint

	recv   *frame.Reader
	send   *frame.Writer
	out    *io.PipeWriter
	cancel context.CancelFunc
	served chan struct{}
	sent   atomic.Uint64
}

// open opens a stream to h at path, served until the engine ends it or
// the stream is reset.
func open(h http.Handler, path string) *Stream {
	body, out := io.Pipe()
	in, w := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, path, body)
	r.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{Certificate}}
	s := &Stream{recv: agenthost.NewReader(in), send: agenthost.NewWriter(out), out: out, cancel: cancel, served: make(chan struct{})}
	go func() {
		defer close(s.served)
		defer func() {
			if recover() != nil {
				_ = w.CloseWithError(ErrReset)
				_ = body.CloseWithError(ErrReset)
				return
			}
			_ = w.Close()
			_ = body.CloseWithError(io.ErrClosedPipe)
		}()
		h.ServeHTTP(&responseWriter{w: w, header: http.Header{}}, r)
	}()
	return s
}

// Recv reads the engine's next frame. It fails with io.EOF once the
// engine ended the stream, and with ErrReset once it reset it.
func (s *Stream) Recv() (agenthost.Envelope, error) {
	return agenthost.Read(s.recv)
}

// Write writes p on the stream as it is, for frames the engine must
// refuse.
func (s *Stream) Write(p []byte) (int, error) { return s.out.Write(p) }

// Send sends e to the engine.
func (s *Stream) Send(e agenthost.Envelope) error {
	return agenthost.Write(s.send, e)
}

// Notify sends a notification of typ with body, of the job (empty: the
// call).
func (s *Stream) Notify(job, typ string, body any) error {
	e := agenthost.New(typ, nil, body)
	e.Job = job
	return s.Send(e)
}

// Ask sends a request of typ with body, of the job (empty: the call or
// the stream's one exchange), and decodes the engine's next frame, its
// answer, into out. It fails with the error the engine answered, and
// with a frame that is no answer to it.
func (s *Stream) Ask(job, typ string, body, out any) (agenthost.Envelope, error) {
	e := agenthost.New(typ, nil, body)
	e.ID, e.Job = s.sent.Add(1), job
	if err := s.Send(e); err != nil {
		return agenthost.Envelope{}, err
	}
	got, err := s.Recv()
	var failed agenthost.Error
	switch {
	case err != nil:
		return got, err
	case got.Re != e.ID:
		return got, fmt.Errorf("registrytest: the engine answered %s %d with %s %d", typ, e.ID, got.Type, got.Re)
	case got.Type == agenthost.TypeError && got.Decode(&failed) == nil:
		return got, failed.Err()
	case got.Type != agenthost.TypeResult:
		return got, fmt.Errorf("registrytest: the engine answered %s with %s", typ, got.Type)
	}
	return got, got.Decode(out)
}

// Answer answers the engine's request e with a result of body, or with
// failed when it is not nil.
func (s *Stream) Answer(e agenthost.Envelope, body any, failed *agenthost.Error) error {
	reply := agenthost.New(agenthost.TypeResult, nil, body)
	if failed != nil {
		reply = agenthost.New(agenthost.TypeError, nil, failed)
	}
	reply.Re, reply.Job = e.ID, e.Job
	return s.Send(reply)
}

// Close ends the agent host's side of the stream.
func (s *Stream) Close() { _ = s.out.Close() }

// Reset resets the stream, as a lost connection does, and waits until
// the engine's handler of it returned.
func (s *Stream) Reset() {
	_ = s.out.CloseWithError(ErrReset)
	s.cancel()
	<-s.served
}

// Call is a call stream's open, as the engine sent it.
type Call struct {
	*Stream
	agenthost.Open
}

// End ends the call with end, and is the engine's answer once it logged
// the call's outcome.
func (c Call) End(end agenthost.End) (agenthost.Logged, error) {
	var logged agenthost.Logged
	_, err := c.Ask("", agenthost.TypeEnd, end, &logged)
	return logged, err
}

// EndJob ends the call's job key with end, once the engine started it.
func (c Call) EndJob(key string, end agenthost.End) error {
	_, err := c.Ask(key, agenthost.TypeJobEnd, end, new(struct{}))
	return err
}

// Tools serves each call stream with the run of its call's tool, by its
// qualified name, and refuses a call of a tool it does not have. A
// middleware or host stream is answered with middleware or hooks, which
// answer one request each with its result body or its error; the
// credentials hooks with Credentials when it is set.
type Tools struct {
	Tools       map[string]func(Call)
	Middleware  func(typ string, inv agenthost.Invocation) (any, *agenthost.Error)
	Hooks       func(e agenthost.Envelope) (any, *agenthost.Error)
	Credentials sandbox.Credentials
}

// Serve serves s.
func (t Tools) Serve(s *Stream) {
	first, err := s.Recv()
	if err != nil {
		return
	}
	switch s.Endpoint {
	case agenthost.EndpointCall:
		var open agenthost.Open
		_ = first.Decode(&open)
		run := t.Tools[message.QualifiedName(open.Call.Namespace, open.Call.Tool)]
		if run == nil {
			_ = s.Notify("", agenthost.TypeRefused, agenthost.Refused{Reason: agenthost.RefusedTool})
			_, _ = s.Recv()
			return
		}
		run(Call{Stream: s, Open: open})
	case agenthost.EndpointMiddleware:
		if t.Middleware == nil {
			return
		}
		var inv agenthost.Invocation
		_ = first.Decode(&inv)
		body, failed := t.Middleware(first.Type, inv)
		_ = s.Answer(first, body, failed)
	case agenthost.EndpointHost:
		body, failed, ok := t.host(first)
		if !ok {
			return
		}
		_ = s.Answer(first, body, failed)
	}
	_, _ = s.Recv()
}

// host answers the host hook request e: the credentials hooks with
// Credentials, any other with Hooks. ok is false for a request it has
// nothing to answer with.
func (t Tools) host(e agenthost.Envelope) (body any, failed *agenthost.Error, ok bool) {
	var got agenthost.Credential
	var err error
	switch {
	case t.Credentials != nil && e.Type == agenthost.TypeCredentialsGet:
		var b agenthost.CredentialsGet
		_ = e.Decode(&b)
		got, err = t.Credentials.Get(context.Background(), b.Root, b.Name)
	case t.Credentials != nil && e.Type == agenthost.TypeCredentialsRefresh:
		var b agenthost.CredentialsRefresh
		_ = e.Decode(&b)
		got, err = t.Credentials.Refresh(context.Background(), b.Root, b.Stale)
	case t.Hooks != nil:
		body, failed = t.Hooks(e)
		return body, failed, true
	default:
		return nil, nil, false
	}
	if err != nil {
		return nil, agenthost.ErrorOf(err), true
	}
	return got, nil, true
}

// responseWriter is a streamed response written to a pipe.
type responseWriter struct {
	w      *io.PipeWriter
	header http.Header
}

func (r *responseWriter) Header() http.Header         { return r.header }
func (r *responseWriter) Write(p []byte) (int, error) { return r.w.Write(p) }
func (r *responseWriter) WriteHeader(int)             {}
func (r *responseWriter) Flush()                      {}

// Manifest is agent host acme's: the model profile main, gpt-4o on the
// provider main with an 8192-token window, and the agent support, its
// default, on main with tools, each a Tool.
func Manifest(tools ...string) agenthost.Manifest {
	m := agenthost.Manifest{
		AgentHost: agenthost.Info{Name: "acme", Version: "1"},
		Models:    []agenthost.Model{{Name: "main", Provider: "main", Model: "gpt-4o", Window: 8192}},
		Agents:    []agenthost.Agent{{Name: "support", Default: true, Model: "main", Tools: tools}},
	}
	for _, name := range tools {
		m.Tools = append(m.Tools, Tool(name))
	}
	return m
}

// Tool is a tool of name that runs in parallel with other calls, of an
// object schema that takes any arguments.
func Tool(name string) agenthost.Tool {
	return agenthost.Tool{Name: name, Description: name, Parallel: true, Schema: map[string]any{"type": "object"}}
}

// Secrets are Manifest's: the openai provider main at the URL provider.
func Secrets(provider string) agenthost.Secrets {
	return agenthost.Secrets{Providers: map[string]agenthost.Provider{"main": {Kind: "openai", Endpoint: provider, APIKey: "sk-test"}}}
}
