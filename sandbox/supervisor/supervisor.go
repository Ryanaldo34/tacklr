// Package supervisor runs sandboxed workers on one host for the session
// runtime (package internal/sandbox is the client). Each worker is a
// microVM that Config.Boot boots: Firecracker (Firecracker.Boot) on a
// sandbox host.
//
// A client opens one HTTP/2 stream over mTLS for each worker, and names the
// session first. The supervisor boots a VM, with no network device. The
// guest's init, the worker (sandbox/worker), mounts
// /workspace over 9P2000.L on one vsock connection, which the supervisor
// serves itself, and sends ready on another. Then the supervisor relays
// control frames between the stream and the guest: only a run's output
// and its done reach the client, and no credential reaches the VM.
// /workspace is empty until the first run. Each run carries the bindings
// of its call: when they differ from the last run's, the supervisor opens
// the session's tree with them (Config.Workspace) before it sends the run
// on, and the run and every later 9P request see the new tree. The
// supervisor holds no credentials: the tree's folders ask the client for
// their tokens on the worker's stream (credentials.get and
// credentials.refresh), which it answers for the root of the session's
// tree it bound the stream to, and refresh them in place, so a run goes
// on through an expiry; a token never reaches the VM. A VM's boot is a
// span in the trace that open carries, and each run, and each open of the
// tree, a span in the run's. A tree that cannot open because a folder's
// credentials lapsed, and a 9P request whose folder's credentials lapsed,
// which fails with EKEYEXPIRED and stops the run, end the run with a done
// that names the folders.
//
// The guest is not trusted. The supervisor holds at most wire.MaxMessage
// of the guest's unfinished messages at once, and accepts only guest-link
// messages (wire.GuestMessage): ready (once, first), and the output and
// done of a run the client started. If the guest sends anything else, the supervisor kills the VM.
// A 9P request reaches only the session's tree, through vfs.Files.
//
// A worker lives as long as its stream. When the stream ends, the
// supervisor kills the VM. A guest that closes its control connection has
// the stop timeout to power off before the supervisor kills the VM. When
// the VM ends, the supervisor sends Firecracker's exit on the stream and
// ends the stream.
package supervisor

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"reflect"
	"sync"
	"time"

	"github.com/hugelgupf/p9/p9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/telemetry"
	"github.com/ryanaldo34/tacklr/internal/wire/frame"
	wire "github.com/ryanaldo34/tacklr/internal/wire/sandbox"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

const (
	defaultStopTimeout = 5 * time.Second
	defaultBootTimeout = 10 * time.Second
	readHeaderTimeout  = 10 * time.Second
)

// Exit is how a VM ended: the exit of its VMM. Signal SIGKILL means that
// the supervisor killed the VM.
type Exit = wire.Exit

// VM is a VM that Config.Boot booted: the listeners that its guest
// connects to, on the host's control port and workspace port, and Wait,
// which returns how the VM ended once it has ended, and removes what it
// left on the host.
type VM struct {
	Control   net.Listener
	Workspace net.Listener
	Wait      func() Exit
}

// Config configures a Supervisor.
type Config struct {
	// Boot boots the VM of one worker, which ends when ctx ends, or fails
	// with why it could not start. It is required: Firecracker.Boot on a
	// sandbox host.
	Boot func(ctx context.Context) (*VM, error)
	// TLS is the server's TLS configuration. It must have the server
	// certificate (Certificates or GetCertificate) and ClientCAs, the roots
	// that verify client certificates. The supervisor sets TLS 1.3 as the
	// minimum version and requires a verified client certificate.
	// GetConfigForClient is refused, because it could replace those
	// settings.
	TLS *tls.Config
	// Authorize, if set, decides if a verified client may start a worker.
	// It gets the client's leaf certificate. An error gets 403 Forbidden.
	// If it is nil, every client that ClientCAs verifies may start workers.
	Authorize func(client *x509.Certificate) error
	// Workspace opens a session's tree for its workers: the host's tree, as
	// its session runtime builds it, with the bindings the client sends with
	// each run and the client's credentials (vfs.Request), from which
	// vfs.Tree gives each user's folder the token named by the folder's
	// name. The supervisor serves the guest's /workspace from it; the guest
	// never holds a credential. Nil is an empty tree.
	Workspace vfs.OpenVFS
	// BootTimeout is the time a VM has to boot and connect. After it, the
	// supervisor kills the VM. Zero is 10 seconds.
	BootTimeout time.Duration
	// StopTimeout is the time a guest that closed its control connection
	// has to power off. After it, the supervisor kills the VM. Zero is 5
	// seconds.
	StopTimeout time.Duration
}

// Supervisor starts and watches the workers of one host.
type Supervisor struct {
	config Config
	tls    *tls.Config
}

// New checks config and returns a Supervisor.
func New(config Config) (*Supervisor, error) {
	switch {
	case config.Boot == nil:
		return nil, errors.New("supervisor: Boot is required")
	case config.TLS == nil:
		return nil, errors.New("supervisor: TLS is required")
	case config.TLS.ClientCAs == nil:
		return nil, errors.New("supervisor: TLS.ClientCAs is required to verify clients")
	case config.TLS.GetConfigForClient != nil:
		return nil, errors.New("supervisor: TLS.GetConfigForClient is not supported")
	}
	config.StopTimeout = cmp.Or(config.StopTimeout, defaultStopTimeout)
	config.BootTimeout = cmp.Or(config.BootTimeout, defaultBootTimeout)
	if config.Workspace == nil {
		config.Workspace = vfs.Tree()
	}
	serverTLS := config.TLS.Clone()
	serverTLS.MinVersion = tls.VersionTLS13
	serverTLS.ClientAuth = tls.RequireAndVerifyClientCert
	return &Supervisor{config: config, tls: serverTLS}, nil
}

// Serve accepts mTLS connections on listener until ctx ends. When ctx
// ends, Serve kills every worker, waits until each stream has ended, and
// returns nil.
func (s *Supervisor) Serve(ctx context.Context, listener net.Listener) error {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+wire.StreamPath, s.serveWorker)
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	server := &http.Server{
		Handler:           mux,
		TLSConfig:         s.tls,
		Protocols:         protocols,
		ReadHeaderTimeout: readHeaderTimeout,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	shutdown := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = server.Shutdown(context.WithoutCancel(ctx))
		close(shutdown)
	})
	err := server.ServeTLS(listener, "", "")
	if stop() {
		return err
	}
	<-shutdown
	return nil
}

func (s *Supervisor) serveWorker(w http.ResponseWriter, r *http.Request) {
	if s.config.Authorize != nil {
		if err := s.config.Authorize(r.TLS.PeerCertificates[0]); err != nil {
			http.Error(w, err.Error(), http.StatusForbidden)
			return
		}
	}
	client := wire.NewReader(r.Body)
	open, err := wire.Read[wire.ClientMessage](client)
	if err != nil || open.Message.Type != wire.TypeOpen {
		http.Error(w, "the stream must start with open", http.StatusBadRequest)
		return
	}
	session := open.Message.Session
	ctx, span := telemetry.Tracer().Start(telemetry.Carrier(open.Message.Trace).Context(r.Context()), spanBoot, trace.WithAttributes(attribute.String(telemetry.AttrGenAIConversationID, session)))
	vm, kill := context.WithCancel(r.Context())
	defer kill()
	booted, err := s.config.Boot(vm)
	if err != nil {
		endSpan(ctx, span, err)
		http.Error(w, "the worker could not start", http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
	stream := http.NewResponseController(w)
	_ = stream.Flush()
	out := wire.NewWriter(w)
	send := func(m wire.Frame[wire.ClientMessage]) {
		if wire.WriteFrame(out, m) == nil {
			_ = stream.Flush()
		}
	}
	creds := &broker{asks: make(chan ask)}
	ws := newWorkspace(r.Context(), vfs.NewFiles(new(vfs.MountSession)))
	p := watch(vm, booted)
	boot, bootEnded := context.WithTimeout(p.ended, s.config.BootTimeout)
	defer bootEnded()
	served := make(chan struct{})
	go func() {
		defer close(served)
		if conn, err := accept(boot, p.Workspace); err == nil {
			_ = p9.NewServer(ws).Handle(conn, conn)
		}
	}()
	defer func() {
		kill()
		<-served
		<-p.ended.Done()
	}()
	guest, err := accept(boot, p.Control)
	endSpan(ctx, span, err)
	if err != nil {
		kill()
		<-p.ended.Done()
		send(control(wire.ClientMessage{Type: wire.TypeExit, Exit: p.status}))
		return
	}
	relay{
		client: r.Body,
		recv:   client,
		send:   send,
		guest:  guest,
		vm:     p,
		kill:   kill,
		ws:     ws,
		creds:  creds,
		open: func(ctx context.Context, bindings []mount.Binding) (*vfs.MountSession, error) {
			return s.config.Workspace(ctx, session, vfs.Request{Bindings: bindings, Credentials: creds})
		},
		session:     session,
		stopTimeout: s.config.StopTimeout,
	}.run(r.Context())
}

// process is a booted VM that the supervisor watches: ended is done once
// the VM has ended, and status, how it ended, is set before.
type process struct {
	*VM
	ended  context.Context
	status *Exit
}

// watch watches vm, which ctx's end kills, until it has ended.
func watch(ctx context.Context, vm *VM) *process {
	ended, end := context.WithCancel(context.WithoutCancel(ctx))
	p := &process{VM: vm, ended: ended}
	go func() {
		exit := vm.Wait()
		p.status = &exit
		end()
	}()
	return p
}

// accept waits for the guest to connect to l, once, and stops listening.
// It fails when ctx ends first.
func accept(ctx context.Context, l net.Listener) (net.Conn, error) {
	stop := context.AfterFunc(ctx, func() { _ = l.Close() })
	defer stop()
	defer l.Close()
	return l.Accept()
}

// relay is one worker's links: the client's stream (client and send) and
// the guest's control connection, the VM (vm, which kill ends), the
// guest's /workspace (ws), and the credentials its folders ask the client
// for (creds). open opens the session's tree with a run's bindings.
// stopTimeout is the time a guest that closed its connection has to power
// off.
type relay struct {
	client      io.ReadCloser
	recv        *frame.Reader
	send        func(wire.Frame[wire.ClientMessage])
	guest       net.Conn
	vm          *process
	kill        context.CancelFunc
	ws          *workspace
	creds       *broker
	open        func(ctx context.Context, bindings []mount.Binding) (*vfs.MountSession, error)
	session     string
	stopTimeout time.Duration
}

// opened is a tree open of a run's bindings that ended: the tree, or why
// it did not open.
type opened struct {
	tree     *vfs.MountSession
	bindings []mount.Binding
	err      error
}

// run moves frames between the client and the guest until the client's
// stream ends or breaks the protocol, or the VM, which ends with ctx, the
// stream's, ends, which it sends the exit of. A guest that breaks the
// protocol is killed, and one that closes its connection is killed at the
// stop timeout. Each run is a span in the trace the run carries, and so
// is an open of the tree: a run opens it again, in the background, when
// its bindings differ from the last that opened it, and a tree that
// cannot open is the run's done, naming the folders whose credentials
// lapsed, else with its error. The first lapsed credential of a run stops
// it, and the run's done names the folders whose credentials lapsed. The
// folders' credential requests go to the client, and its answers back to
// them. run closes both links and waits for their reads and the tree's
// open before it returns.
func (l relay) run(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	var reads sync.WaitGroup
	defer reads.Wait()
	defer l.client.Close()
	defer l.guest.Close()
	defer cancel()
	client := receive[wire.ClientMessage](ctx, &reads, l.recv)
	guest := receive[wire.GuestMessage](ctx, &reads, wire.NewReader(l.guest))
	toGuest := wire.NewWriter(l.guest)
	var stopping <-chan struct{}
	endGrace := context.CancelFunc(func() {})
	defer func() { endGrace() }()
	var stream protocol
	var open bool
	var bindings []mount.Binding
	var opening chan opened
	var script string
	asks := map[uint64]ask{}
	var asked uint64
	runCtx, runSpan := ctx, trace.Span(noop.Span{})
	defer func() {
		runSpan.SetAttributes(attribute.String(telemetry.AttrOutcome, telemetry.OutcomeCancelled))
		runSpan.End()
	}()
	done := func(m wire.ClientMessage) {
		m.Type, m.Expired = wire.TypeDone, append(m.Expired, l.ws.takeExpired()...)
		runSpan.SetAttributes(attribute.String(telemetry.AttrOutcome, runOutcome(m)))
		telemetry.EmitEvent(runCtx, eventRunDone, attribute.Int(eventAttrCode, m.Code), attribute.String(telemetry.EventAttrError, m.Error), attribute.StringSlice(eventAttrExpired, m.Expired))
		runSpan.End()
		l.send(control(m))
	}
	for {
		select {
		case c := <-client:
			if c.err == nil && c.frame.Kind == wire.KindControl && c.frame.Message.Type == wire.TypeCredentials {
				if a, ok := asks[c.frame.Message.Re]; ok {
					delete(asks, c.frame.Message.Re)
					a.answer <- c.frame.Message
				}
				continue
			}
			if c.err != nil || !stream.fromClient(c.frame) {
				return
			}
			run := c.frame.Message
			runCtx, runSpan = telemetry.Tracer().Start(telemetry.Carrier(run.Trace).Context(ctx), spanRun, trace.WithAttributes(attribute.String(telemetry.AttrGenAIConversationID, l.session)))
			l.ws.inRun(runCtx)
			if open && reflect.DeepEqual(run.Bindings, bindings) {
				_ = wire.Write(toGuest, wire.GuestMessage{Type: wire.TypeRun, Script: run.Script})
				continue
			}
			script, opening = run.Script, make(chan opened, 1)
			openCtx, span := telemetry.Tracer().Start(runCtx, spanOpenTree)
			reads.Go(func() {
				tree, err := l.open(openCtx, run.Bindings)
				endSpan(openCtx, span, err)
				opening <- opened{tree: tree, bindings: run.Bindings, err: err}
			})
		case o := <-opening:
			opening = nil
			exp, lapsed := errors.AsType[*credential.Expired](o.err)
			switch {
			case lapsed:
				stream.done()
				done(wire.ClientMessage{Code: -1, Expired: exp.Credentials})
			case o.err != nil:
				stream.done()
				done(wire.ClientMessage{Code: -1, Error: "the workspace could not open: " + o.err.Error()})
			default:
				l.ws.serve(vfs.NewFiles(o.tree))
				open, bindings = true, o.bindings
				_ = wire.Write(toGuest, wire.GuestMessage{Type: wire.TypeRun, Script: script})
			}
		case a := <-l.creds.asks:
			asked++
			asks[asked] = a
			a.request.ID = asked
			l.send(control(a.request))
		case g := <-guest:
			if errors.Is(g.err, io.EOF) {
				guest = nil
				grace, cancel := context.WithTimeout(ctx, l.stopTimeout)
				endGrace, stopping = cancel, grace.Done()
				continue
			}
			if g.err != nil || !stream.fromGuest(g.frame) {
				l.kill()
				guest = nil
				continue
			}
			m := g.frame.Message
			switch {
			case g.frame.Kind != wire.KindControl:
				l.send(wire.Frame[wire.ClientMessage]{Kind: g.frame.Kind, Data: g.frame.Data})
			case m.Type == wire.TypeReady:
				l.send(control(wire.ClientMessage{Type: wire.TypeReady}))
			default:
				done(wire.ClientMessage{Code: m.Code, Error: m.Error})
			}
		case <-l.ws.expired:
			if stream.running && opening == nil {
				_ = wire.Write(toGuest, wire.GuestMessage{Type: wire.TypeStop})
			}
		case <-stopping:
			l.kill()
			stopping = nil
		case <-l.vm.ended.Done():
			l.send(control(wire.ClientMessage{Type: wire.TypeExit, Exit: l.vm.status}))
			return
		}
	}
}

// broker is the credentials of a worker's tree, which the supervisor does
// not hold: each Get and Refresh asks the client on the worker's stream,
// which answers for the root of the session's tree it bound the stream
// to, so the session a request names is not sent. The relay sends each
// ask, and gives it the client's answer.
type broker struct {
	asks chan ask
}

// ask is one credentials request to the client, and where its answer
// goes.
type ask struct {
	request wire.ClientMessage
	answer  chan wire.ClientMessage
}

// Get implements credential.Credentials.
func (b *broker) Get(ctx context.Context, _, name string) (credential.Credential, error) {
	return b.ask(ctx, wire.ClientMessage{Type: wire.TypeCredentialsGet, Name: name})
}

// Refresh implements credential.Credentials.
func (b *broker) Refresh(ctx context.Context, _ string, stale credential.Credential) (credential.Credential, error) {
	return b.ask(ctx, wire.ClientMessage{Type: wire.TypeCredentialsRefresh, Name: stale.Name, Credential: stale})
}

// ask sends request to the client and is its answer: the credential, or
// credential.ErrExpired when the user has none or must reconnect, or the
// error of a request the client could not answer. It fails with ctx's
// error once ctx ends first.
func (b *broker) ask(ctx context.Context, request wire.ClientMessage) (credential.Credential, error) {
	a := ask{request: request, answer: make(chan wire.ClientMessage, 1)}
	asks := b.asks
	for {
		select {
		case asks <- a:
			asks = nil
		case m := <-a.answer:
			switch {
			case len(m.Expired) > 0:
				return credential.Credential{}, credential.ErrExpired
			case m.Error != "":
				return credential.Credential{}, errors.New(m.Error)
			}
			return m.Credential, nil
		case <-ctx.Done():
			return credential.Credential{}, ctx.Err()
		}
	}
}

// protocol is what each side of one worker's stream may send now, and
// where the stream is. The client sends a run when none goes on. The
// guest sends ready once and first, then the output and done of the run
// that goes on.
type protocol struct {
	ready   bool
	running bool
}

// fromClient reports whether the client may send f now, and records a run.
func (p *protocol) fromClient(f wire.Frame[wire.ClientMessage]) bool {
	ok := f.Kind == wire.KindControl && f.Message.Type == wire.TypeRun && !p.running
	p.running = p.running || ok
	return ok
}

// fromGuest reports whether the guest may send f now, and records it.
func (p *protocol) fromGuest(f wire.Frame[wire.GuestMessage]) bool {
	switch {
	case f.Kind != wire.KindControl:
		return p.running
	case f.Message.Type == wire.TypeReady && !p.ready:
		p.ready = true
		return true
	case f.Message.Type == wire.TypeDone && p.running:
		p.done()
		return true
	}
	return false
}

// done ends the run that goes on.
func (p *protocol) done() {
	p.running = false
}

// The spans of a worker, the events of their logs, and the attributes of
// the events.
const (
	spanBoot         = "tacklr.sandbox.boot"
	spanRun          = "tacklr.sandbox.run"
	spanOpenTree     = "tacklr.sandbox.open_tree"
	eventFailed      = "sandbox.failed"
	eventRunDone     = "sandbox.run.done"
	eventAttrCode    = "code"
	eventAttrExpired = "expired"
)

// endSpan ends span with its outcome, and logs err when it is not nil.
func endSpan(ctx context.Context, span trace.Span, err error) {
	defer span.End()
	if err == nil {
		span.SetAttributes(attribute.String(telemetry.AttrOutcome, telemetry.OutcomeOK))
		return
	}
	span.SetAttributes(attribute.String(telemetry.AttrOutcome, telemetry.OutcomeError))
	span.SetStatus(codes.Error, telemetry.OutcomeError)
	telemetry.EmitEventSeverity(ctx, eventFailed, log.SeverityWarn, attribute.String(telemetry.EventAttrError, err.Error()))
}

// runOutcome is the outcome of the run whose done is m.
func runOutcome(m wire.ClientMessage) string {
	switch {
	case len(m.Expired) > 0:
		return telemetry.OutcomeExpired
	case m.Error != "":
		return telemetry.OutcomeError
	}
	return telemetry.OutcomeOK
}

// control is m as a frame.
func control(m wire.ClientMessage) wire.Frame[wire.ClientMessage] {
	return wire.Frame[wire.ClientMessage]{Kind: wire.KindControl, Message: m}
}

// received is one result of a read: a frame, or the error that ended the
// reads.
type received[M wire.Message] struct {
	frame wire.Frame[M]
	err   error
}

// receive reads frames from r in a goroutine of reads and sends each
// result on the channel. It stops after the first error, or when ctx ends.
func receive[M wire.Message](ctx context.Context, reads *sync.WaitGroup, r *frame.Reader) <-chan received[M] {
	results := make(chan received[M])
	reads.Go(func() {
		for {
			f, err := wire.Read[M](r)
			select {
			case results <- received[M]{frame: f, err: err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	})
	return results
}
