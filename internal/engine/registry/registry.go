// Package registry is the engine's side of the agent host link's registration:
// the control stream an agent host registers on, and the streams the engine asks
// it to open for work. Server is an http.Handler; the host serves it over
// TLS 1.3 and HTTP/2 with verified client certificates, and sets HTTP/2
// PINGs on the server for liveness.
//
// One registration is active at a time, and the latest valid one wins: the
// one it replaces gets a replaced notification and drains, its open
// streams running until they end or its connection drops. A registration
// whose control stream ends is removed, and its open streams are reset.
// Secrets live in the registration, in memory, for its life only.
package registry

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/internal/builtins"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/frame"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// ErrLost is a unit of work the agent host did not take or did not finish: it
// did not attach in time, it reset the stream, the connection was lost, or
// its registration hung up or takes no new work. Every error of Open that
// does not come from its context, and every error of Recv, is ErrLost; the
// work runs again on a new stream.
var ErrLost = errors.New("registry: the agent host is lost")

// ErrRetired is the error of Open on a registration that takes no new
// work: a newer one replaced it, or it hung up.
var ErrRetired = fmt.Errorf("%w: the registration takes no new work", ErrLost)

var (
	errNoAttach = fmt.Errorf("%w: the agent host did not attach in time", ErrLost)
	errHungUp   = fmt.Errorf("%w: the registration hung up", ErrLost)
	errReset    = fmt.Errorf("%w: the agent host reset the stream", ErrLost)
	errClosed   = errors.New("registry: the stream is closed")
	errAborted  = errors.New("registry: the engine reset the stream")
)

// The store and graph kinds the engine opens a brain on.
var (
	storeKinds = []string{"memory", "postgres"}
	graphKinds = []string{"helixgraph", "memory"}
)

// Config is the server's configuration.
type Config struct {
	// AttachTimeout is how long Open waits for the agent host to attach to a
	// stream it asked for. Zero is 10 seconds.
	AttachTimeout time.Duration
}

// Server serves the agent host link's registration and attach endpoints.
type Server struct {
	attach   time.Duration
	builtins builtins.Data
	mux      *http.ServeMux

	mu sync.Mutex
	// active is the registration that takes new work, if any; ready is
	// closed while there is one.
	active *Registration
	ready  chan struct{}
	// tickets are the streams Open waits for, by their ticket.
	tickets map[string]*pending
}

// New returns a server of config.
func New(config Config) *Server {
	s := &Server{
		attach:   cmp.Or(config.AttachTimeout, 10*time.Second),
		builtins: builtins.Load(),
		mux:      http.NewServeMux(),
		ready:    make(chan struct{}),
		tickets:  map[string]*pending{},
	}
	s.mux.HandleFunc("POST "+agenthost.PathRegister, s.register)
	for _, e := range []agenthost.Endpoint{agenthost.EndpointCall, agenthost.EndpointMiddleware, agenthost.EndpointHost} {
		s.mux.HandleFunc("POST "+e.Path(), func(w http.ResponseWriter, r *http.Request) { s.attachStream(w, r, e) })
	}
	return s
}

// ServeHTTP serves the endpoints of the agent host link.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

// Current is the active registration. It waits for one while there is
// none, and returns ctx's error if ctx ends first.
func (s *Server) Current(ctx context.Context) (*Registration, error) {
	for {
		s.mu.Lock()
		active, ready := s.active, s.ready
		s.mu.Unlock()
		if active != nil {
			return active, nil
		}
		select {
		case <-ready:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// Active is the active registration, or nil while there is none.
func (s *Server) Active() *Registration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active
}

// Registration is one agent host's registration: its digest, manifest and
// secrets, as the agent host sent them.
type Registration struct {
	Digest   string
	Manifest agenthost.Manifest
	Secrets  agenthost.Secrets

	server *Server
	// peer is the agent host's client certificate, which every stream it
	// attaches must have.
	peer []byte
	// outbox is the notifications to send on the control stream, which
	// its handler alone writes.
	outbox chan agenthost.Envelope
	// done is closed when the registration stops taking new work.
	done chan struct{}
	// ctx ends when the registration hangs up, which resets its streams.
	ctx    context.Context
	cancel context.CancelCauseFunc
}

// Done is closed when the registration stops taking new work: a newer
// registration replaced it, or it hung up.
func (r *Registration) Done() <-chan struct{} { return r.done }

// Context ends when the registration hangs up: what was built for it is
// released then.
func (r *Registration) Context() context.Context { return r.ctx }

// pending is a stream Open waits for: the agent host attaches to it on
// endpoint, and stream is set before attached closes.
type pending struct {
	reg      *Registration
	endpoint agenthost.Endpoint
	stream   *Stream
	attached chan struct{}
}

// Open asks the agent host for a new stream on endpoint and returns it once
// the agent host attached to it. ctx's trace goes with the work notification.
// Open returns ErrRetired if the registration takes no new work, and an
// error if the agent host does not attach within the attach timeout, the
// registration hangs up first, or ctx ends first (its error).
func (r *Registration) Open(ctx context.Context, endpoint agenthost.Endpoint) (*Stream, error) {
	s := r.server
	ticket := rand.Text()
	p := &pending{reg: r, endpoint: endpoint, attached: make(chan struct{})}
	s.mu.Lock()
	if s.active != r {
		s.mu.Unlock()
		return nil, ErrRetired
	}
	s.tickets[ticket] = p
	s.mu.Unlock()

	timed, stopTimer := context.WithTimeoutCause(ctx, s.attach, errNoAttach)
	defer stopTimer()
	wait, cancel := context.WithCancelCause(timed)
	defer cancel(nil)
	defer context.AfterFunc(r.ctx, func() { cancel(context.Cause(r.ctx)) })()
	select {
	case r.outbox <- agenthost.New(agenthost.TypeWork, telemetry.Inject(ctx), agenthost.Work{Endpoint: endpoint, Ticket: ticket}):
	case <-wait.Done():
	}
	select {
	case <-p.attached:
	case <-wait.Done():
	}
	s.mu.Lock()
	_, waiting := s.tickets[ticket]
	delete(s.tickets, ticket)
	s.mu.Unlock()
	if waiting {
		return nil, context.Cause(wait)
	}
	<-p.attached
	return p.stream, nil
}

// Stream is a stream the agent host attached to. It ends when Close closes
// it, and is reset when Reset resets it, the agent host resets it or its
// registration hangs up.
type Stream struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	out    chan sending
	body   io.Reader
}

// sending is one envelope for the stream's handler to write, and where it
// answers with the write's error.
type sending struct {
	envelope agenthost.Envelope
	err      chan error
}

// Send sends e on the stream. It fails with the write's error, or once the
// stream has ended.
func (s *Stream) Send(e agenthost.Envelope) error {
	errc := make(chan error, 1)
	select {
	case s.out <- sending{envelope: e, err: errc}:
		return <-errc
	case <-s.ctx.Done():
		return context.Cause(s.ctx)
	}
}

// Recv reads the stream's next envelope from the agent host. Its errors are
// ErrLost, io.EOF among them when the agent host closed its side.
func (s *Stream) Recv() (agenthost.Envelope, error) {
	e, err := agenthost.Read(s.body)
	if err != nil {
		return e, fmt.Errorf("%w: %w", ErrLost, err)
	}
	return e, nil
}

// Close ends the stream.
func (s *Stream) Close() { s.cancel(errClosed) }

// Reset resets the stream: the agent host's side of it ends with an error, and
// its handler's context with it.
func (s *Stream) Reset() { s.cancel(errAborted) }

// register serves one control stream: it checks the register, answers
// it, installs the registration and sends its notifications until the
// stream ends.
func (s *Server) register(w http.ResponseWriter, r *http.Request) {
	first, err := agenthost.Read(r.Body)
	var req agenthost.Register
	if err == nil && first.Type == agenthost.TypeRegister {
		err = first.Decode(&req)
	}
	if err != nil || first.Type != agenthost.TypeRegister {
		violation(w, "the control stream must start with register")
		return
	}
	ctx, span := telemetry.Tracer().Start(telemetry.Carrier(first.Trace).Context(r.Context()), telemetry.SpanRegister, trace.WithSpanKind(trace.SpanKindServer))
	registrations, _ := telemetry.Meter().Int64Counter(telemetry.MetricAgentHostRegistrations, metric.WithDescription("Agent host registrations by outcome"))
	registered, _ := telemetry.Meter().Int64Gauge(telemetry.MetricAgentHostRegistered, metric.WithDescription("1 while an agent host is registered"))
	manifest, err := s.check(req)
	span.SetAttributes(attribute.String(telemetry.AttrAgentHostName, manifest.AgentHost.Name))
	if err != nil {
		span.SetAttributes(attribute.String(telemetry.AttrOutcome, telemetry.OutcomeRefused))
		span.SetStatus(codes.Error, telemetry.OutcomeRefused)
		span.End()
		registrations.Add(ctx, 1, metric.WithAttributes(attribute.String(telemetry.LabelOutcome, telemetry.OutcomeRefused)))
		slog.WarnContext(ctx, "the engine refused an agent host's registration", "area", telemetry.AreaAgentHost, "agent_host", manifest.AgentHost.Name, "error", err)
		w.WriteHeader(http.StatusOK)
		_ = agenthost.Write(w, agenthost.New(agenthost.TypeError, telemetry.Inject(ctx), agenthost.Error{Kind: agenthost.KindInvalid, Text: err.Error()}))
		return
	}
	regCtx, cancel := context.WithCancelCause(context.WithoutCancel(r.Context()))
	reg := &Registration{
		Digest: agenthost.Digest(req.Manifest), Manifest: manifest, Secrets: req.Secrets,
		server: s, peer: peer(r), outbox: make(chan agenthost.Envelope), done: make(chan struct{}), ctx: regCtx, cancel: cancel,
	}
	w.WriteHeader(http.StatusOK)
	stream := http.NewResponseController(w)
	_ = agenthost.Write(w, agenthost.New(agenthost.TypeResult, telemetry.Inject(ctx), agenthost.Registered{Digest: reg.Digest}))
	_ = stream.Flush()
	s.install(reg)
	span.SetAttributes(attribute.String(telemetry.AttrOutcome, telemetry.OutcomeRegistered))
	span.End()
	registrations.Add(ctx, 1, metric.WithAttributes(attribute.String(telemetry.LabelOutcome, telemetry.OutcomeRegistered)))
	registered.Record(ctx, 1)
	slog.InfoContext(ctx, "an agent host registered", "area", telemetry.AreaAgentHost, "agent_host", manifest.AgentHost.Name, "version", manifest.AgentHost.Version, "digest", reg.Digest)

	gone := make(chan struct{})
	go func() {
		defer close(gone)
		_, _ = agenthost.Read(r.Body)
	}()
	done := reg.done
	for {
		select {
		case e := <-reg.outbox:
			_ = agenthost.Write(w, e)
			_ = stream.Flush()
		case <-done:
			done = nil
			_ = agenthost.Write(w, agenthost.New(agenthost.TypeReplaced, nil, struct{}{}))
			_ = stream.Flush()
			registrations.Add(ctx, 1, metric.WithAttributes(attribute.String(telemetry.LabelOutcome, telemetry.OutcomeReplaced)))
		case <-gone:
			if s.remove(reg) {
				registered.Record(ctx, 0)
			}
			registrations.Add(ctx, 1, metric.WithAttributes(attribute.String(telemetry.LabelOutcome, telemetry.OutcomeHangup)))
			slog.InfoContext(ctx, "an agent host hung up", "area", telemetry.AreaAgentHost, "agent_host", manifest.AgentHost.Name, "digest", reg.Digest)
			return
		}
	}
}

// check decodes req's manifest and checks it against req's secrets and
// what the engine supports. It returns every failure, joined.
func (s *Server) check(req agenthost.Register) (agenthost.Manifest, error) {
	var m agenthost.Manifest
	var errs []error
	if req.Protocol != agenthost.Protocol {
		errs = append(errs, fmt.Errorf("protocol %d is not the engine's %d", req.Protocol, agenthost.Protocol))
	}
	if err := frame.Decode(req.Manifest, &m); err != nil {
		return m, errors.Join(append(errs, fmt.Errorf("manifest: %w", err))...)
	}
	errs = append(errs, agenthost.Validate(m, req.Secrets))
	if k := m.Knowledge; k != nil {
		if !slices.Contains(storeKinds, k.Store.Kind) {
			errs = append(errs, fmt.Errorf("knowledge.store.kind %q is none of %v", k.Store.Kind, storeKinds))
		}
		if k.Graph != nil && !slices.Contains(graphKinds, k.Graph.Kind) {
			errs = append(errs, fmt.Errorf("knowledge.graph.kind %q is none of %v", k.Graph.Kind, graphKinds))
		}
	}
	has := map[string]bool{
		"knowledge":   m.Knowledge != nil,
		"graph":       m.Knowledge != nil && m.Knowledge.Graph != nil,
		"write_kinds": m.Knowledge != nil && len(m.Knowledge.WriteKinds) > 0,
		"sandbox":     m.Sandbox,
		"specialists": len(m.Specialists) > 0,
	}
	for i, tool := range m.Tools {
		if tool.Builtin == "" {
			continue
		}
		group, ok := s.builtins.Groups[tool.Builtin]
		if !ok {
			errs = append(errs, fmt.Errorf("tools[%d]: built-in group %q is not known", i, tool.Builtin))
		}
		for _, need := range slices.Concat(group.Requires, group.ToolRequires[tool.Name]) {
			if present, known := has[need]; known && !present {
				errs = append(errs, fmt.Errorf("tools[%d]: built-in %s needs %s", i, tool.Name, need))
			}
		}
	}
	return m, errors.Join(errs...)
}

// install makes reg the active registration, and retires the one it
// replaces.
func (s *Server) install(reg *Registration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active == nil {
		close(s.ready)
	} else {
		close(s.active.done)
	}
	s.active = reg
}

// remove ends reg once its control stream ended: it retires reg if it is
// the active one, and resets its streams. It reports whether reg was
// active.
func (s *Server) remove(reg *Registration) bool {
	s.mu.Lock()
	active := s.active == reg
	if active {
		s.active = nil
		s.ready = make(chan struct{})
		close(reg.done)
	}
	s.mu.Unlock()
	reg.cancel(errHungUp)
	return active
}

// attachStream serves a stream the agent host opened on endpoint: it starts
// with attach and a ticket of a registration of the same peer, which hands
// the stream to Open, and it then writes what Send gives it until the
// stream ends.
func (s *Server) attachStream(w http.ResponseWriter, r *http.Request, endpoint agenthost.Endpoint) {
	first, err := agenthost.Read(r.Body)
	var attach agenthost.Attach
	if err == nil && first.Type == agenthost.TypeAttach {
		err = first.Decode(&attach)
	}
	if err != nil || first.Type != agenthost.TypeAttach {
		violation(w, "the stream must start with attach")
		return
	}
	s.mu.Lock()
	p, ok := s.tickets[attach.Ticket]
	ok = ok && p.endpoint == endpoint && bytes.Equal(p.reg.peer, peer(r))
	if ok {
		delete(s.tickets, attach.Ticket)
	}
	s.mu.Unlock()
	if !ok {
		violation(w, fmt.Sprintf("ticket %q is not one this agent host may attach to %s", attach.Ticket, endpoint))
		return
	}
	w.WriteHeader(http.StatusOK)
	stream := http.NewResponseController(w)
	_ = stream.Flush()
	ctx, cancel := context.WithCancelCause(p.reg.ctx)
	defer context.AfterFunc(r.Context(), func() { cancel(errReset) })()
	p.stream = &Stream{ctx: ctx, cancel: cancel, out: make(chan sending), body: r.Body}
	close(p.attached)
	for {
		select {
		case o := <-p.stream.out:
			err := agenthost.Write(w, o.envelope)
			o.err <- cmp.Or(err, stream.Flush())
		case <-ctx.Done():
			if errors.Is(context.Cause(ctx), errClosed) {
				return
			}
			panic(http.ErrAbortHandler)
		}
	}
}

// violation answers a stream that broke the protocol with a violation
// naming why, and ends it.
func violation(w http.ResponseWriter, text string) {
	w.WriteHeader(http.StatusOK)
	_ = agenthost.Write(w, agenthost.New(agenthost.TypeViolation, nil, agenthost.Violation{Text: text}))
}

// peer is the client certificate of r's connection.
func peer(r *http.Request) []byte {
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
		return nil
	}
	return r.TLS.PeerCertificates[0].Raw
}
