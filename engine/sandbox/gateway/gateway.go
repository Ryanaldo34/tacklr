// Package gateway is the file gateway: the one way from a session's
// sandbox to its files. It holds the users' tokens and reaches every
// backend, so a sandbox host holds neither, and its network reaches only
// the gateway and the engine.
//
// The session runtime opens one grant stream for each worker, over mTLS
// (internal/wire/gateway's grant link). Open names the session, the root
// of its tree and the supervisor that runs the worker, and the gateway
// answers with a grant: a token that lives as long as the stream. Before a
// run whose bindings changed, the runtime sends them in a bind, and the
// gateway opens the session's tree with them: the gateway's own mounts
// (Config.Mounts) and one folder for each binding, by its kind
// (Config.Kinds). The folders ask for their users' tokens on the grant
// stream, which the runtime answers for the root of the session's tree;
// the gateway keeps a token in memory only, and refreshes it there.
//
// The supervisor reads and writes the tree through the files API, one
// request per call, naming the grant in its header. A request must come
// with a client certificate valid for the supervisor's name that the grant
// pins, so a sandbox host reaches only the trees of the workers it runs,
// and only while their grants live. Each request is a span in the trace
// its headers carry, and each bind one in the trace the bind carries.
package gateway

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/engine/internal/tlsfiles"
	"github.com/ryanaldo34/tacklr/internal/telemetry"
	"github.com/ryanaldo34/tacklr/internal/wire/frame"
	gw "github.com/ryanaldo34/tacklr/internal/wire/gateway"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

const readHeaderTimeout = 10 * time.Second

// Mount is one of the gateway's own mounts, which every session's tree
// has under /workspace/<Name>: an operator's bucket, container or
// directory (vfs.S3, vfs.Blob, vfs.Local). ReadOnly refuses changes to it.
type Mount struct {
	Name     string
	Open     vfs.Open
	ReadOnly bool
}

// Config configures a Gateway.
type Config struct {
	// TLS is the server's TLS configuration. It must have the server
	// certificate and the roots that verify the session runtimes' and the
	// supervisors' client certificates, itself or in the config its
	// GetConfigForClient gives, as tlsfiles.Listener's does. The gateway
	// requires TLS 1.3 and a verified client certificate of either
	// (tlsfiles.Strict).
	TLS *tls.Config
	// Engines, if set, decides if a verified client may open grants. It
	// gets the client's leaf certificate. An error gets 403 Forbidden. If
	// it is nil, every client that ClientCAs verifies may open grants.
	Engines func(client *x509.Certificate) error
	// Mounts are the gateway's own mounts, in every session's tree. A
	// binding may not take the name of one.
	Mounts []Mount
	// Kinds opens a binding's folder by its kind (mount.Binding.Provider):
	// vfs.Drive for gdrive, vfs.Graph for msgraph. A binding of a kind it
	// has not is refused.
	Kinds map[string]vfs.Open
}

// Gateway serves the grants of the session runtimes and the files API of
// the supervisors.
type Gateway struct {
	config Config
	tls    *tls.Config

	mu     sync.Mutex
	grants map[string]*grant
}

// New checks config and returns a Gateway.
func New(config Config) (*Gateway, error) {
	switch {
	case config.TLS == nil:
		return nil, errors.New("gateway: TLS is required")
	case config.TLS.ClientCAs == nil && config.TLS.GetConfigForClient == nil:
		return nil, errors.New("gateway: TLS.ClientCAs or GetConfigForClient is required to verify clients")
	}
	return &Gateway{config: config, tls: tlsfiles.Strict(config.TLS), grants: map[string]*grant{}}, nil
}

// Serve accepts mTLS connections on listener until ctx ends. When ctx
// ends, Serve ends every grant, waits until each request has ended, and
// returns nil.
func (g *Gateway) Serve(ctx context.Context, listener net.Listener) error {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+gw.GrantPath, g.serveGrant)
	mux.HandleFunc("GET "+gw.MountsPath, g.file("mounts", serveMounts))
	mux.HandleFunc("GET "+gw.StatPath, g.file("stat", serveStat))
	mux.HandleFunc("GET "+gw.ListPath, g.file("list", serveList))
	mux.HandleFunc("POST "+gw.MkdirPath, g.file("mkdir", serveMkdir))
	mux.HandleFunc("POST "+gw.RemovePath, g.file("remove", serveRemove))
	mux.HandleFunc("GET "+gw.ReadPath, g.file("read", serveRead))
	mux.HandleFunc("PUT "+gw.WritePath, g.file("write", serveWrite))
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	server := &http.Server{
		Handler:           mux,
		TLSConfig:         g.tls,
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

// grant is one worker's access to its session's tree: the session, the
// root of its tree, and the supervisor whose certificate its requests
// carry. tree and mounts are the tree of its last bind, which mu guards.
type grant struct {
	session, root, supervisor string

	mu     sync.Mutex
	tree   *vfs.MountSession
	mounts []gw.Mount
}

// current is the grant's tree and its mounts now.
func (gr *grant) current() (*vfs.MountSession, []gw.Mount) {
	gr.mu.Lock()
	defer gr.mu.Unlock()
	return gr.tree, gr.mounts
}

// serveGrant serves one grant stream: it opens the grant, relays its
// binds and its folders' credential requests until the stream ends, and
// then ends the grant.
func (g *Gateway) serveGrant(w http.ResponseWriter, r *http.Request) {
	if g.config.Engines != nil {
		if err := g.config.Engines(r.TLS.PeerCertificates[0]); err != nil {
			http.Error(w, err.Error(), http.StatusForbidden)
			return
		}
	}
	in := gw.NewReader(r.Body)
	open, err := gw.Read(in)
	if err != nil || open.Type != gw.TypeOpen || open.Supervisor == "" {
		http.Error(w, "the stream must start with open, naming the supervisor", http.StatusBadRequest)
		return
	}
	token := rand.Text()
	gr := &grant{session: open.Session, root: open.Root, supervisor: open.Supervisor, tree: new(vfs.MountSession)}
	g.mu.Lock()
	g.grants[token] = gr
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		delete(g.grants, token)
		g.mu.Unlock()
	}()
	w.Header().Set(gw.GrantHeader, token)
	w.WriteHeader(http.StatusOK)
	stream := http.NewResponseController(w)
	_ = stream.Flush()
	out := gw.NewWriter(w)
	send := func(m gw.Message) {
		if gw.Write(out, m) == nil {
			_ = stream.Flush()
		}
	}
	g.relay(r.Context(), gr, r.Body, in, send)
}

// bound is a bind that ended: the tree and its mounts, or why it did not
// open.
type bound struct {
	re     uint64
	tree   *vfs.MountSession
	mounts []gw.Mount
	err    error
}

// relay takes the grant stream's messages from in, which reads body,
// until it ends or breaks the protocol, or ctx, the stream's, ends: it
// opens the tree of each bind in the background and answers it with
// bound, and sends the folders' credential requests on, and their answers
// back. It closes body, and waits for the reads and a bind that goes on,
// before it returns.
func (g *Gateway) relay(ctx context.Context, gr *grant, body io.Closer, in *frame.Reader, send func(gw.Message)) {
	ctx, cancel := context.WithCancel(ctx)
	var work sync.WaitGroup
	defer work.Wait()
	defer body.Close()
	defer cancel()
	received := make(chan gw.Message)
	ended := make(chan struct{})
	work.Go(func() {
		defer close(ended)
		for {
			m, err := gw.Read(in)
			if err != nil {
				return
			}
			select {
			case received <- m:
			case <-ctx.Done():
				return
			}
		}
	})
	runtime := &broker{asks: make(chan ask)}
	asks := map[uint64]ask{}
	var asked uint64
	var binding chan bound
	for {
		select {
		case m := <-received:
			switch {
			case m.Type == gw.TypeCredentials || m.Type == gw.TypeFileResult:
				if a, ok := asks[m.Re]; ok {
					delete(asks, m.Re)
					a.answer <- m
				}
			case m.Type == gw.TypeBind && binding == nil:
				binding = make(chan bound, 1)
				work.Go(func() {
					bindCtx, span := telemetry.Tracer().Start(telemetry.Carrier(m.Trace).Context(ctx), spanBind, trace.WithAttributes(attribute.String(telemetry.AttrGenAIConversationID, gr.session)))
					tree, mounts, err := g.open(bindCtx, gr, m.Bindings, runtime)
					endSpan(bindCtx, span, err)
					binding <- bound{re: m.ID, tree: tree, mounts: mounts, err: err}
				})
			default:
				return
			}
		case b := <-binding:
			binding = nil
			reply := gw.Message{Type: gw.TypeBound, Re: b.re}
			exp, lapsed := errors.AsType[*credential.Expired](b.err)
			switch {
			case lapsed:
				reply.Expired = exp.Credentials
			case b.err != nil:
				reply.Error = b.err.Error()
			default:
				gr.mu.Lock()
				gr.tree, gr.mounts = b.tree, b.mounts
				gr.mu.Unlock()
			}
			send(reply)
		case a := <-runtime.asks:
			asked++
			asks[asked] = a
			a.request.ID = asked
			send(a.request)
		case <-ended:
			return
		case <-ctx.Done():
			return
		}
	}
}

// open opens the tree of gr's session with bindings: the gateway's own
// mounts, and a folder for each binding with an alias, of its kind, whose
// credentials come from b; a binding of kind mount.ProviderHost is a
// folder the agent host serves, whose calls b asks the session runtime.
// A binding with no name, of a kind the gateway has not, or that takes
// the name of one of its own mounts is left out: the session's host
// tools may serve it, and a binding never stands in for one of the
// gateway's mounts.
func (g *Gateway) open(ctx context.Context, gr *grant, bindings []mount.Binding, b *broker) (*vfs.MountSession, []gw.Mount, error) {
	members := make([]vfs.Member, 0, len(g.config.Mounts)+len(bindings))
	mounts := make([]gw.Mount, 0, cap(members))
	for _, m := range g.config.Mounts {
		member := vfs.At(m.Name, m.Open)
		if m.ReadOnly {
			member = member.ReadOnly()
		}
		members = append(members, member)
		mounts = append(mounts, gw.Mount{Name: m.Name, Writable: !m.ReadOnly})
	}
	served := make([]mount.Binding, 0, len(bindings))
	host := vfs.Host(b.file)
	for _, binding := range bindings {
		alias := binding.Alias()
		open, ok := g.config.Kinds[binding.Provider]
		if binding.Provider == mount.ProviderHost {
			open, ok = host, true
		}
		if !ok || alias == "" || slices.ContainsFunc(g.config.Mounts, func(m Mount) bool { return m.Name == alias }) {
			continue
		}
		served = append(served, binding)
		members = append(members, vfs.At(alias, open))
		mounts = append(mounts, gw.Mount{Name: alias, Writable: binding.Writable})
	}
	tree, err := vfs.Tree(members...)(ctx, gr.session, vfs.Request{Bindings: served, Credentials: b, Root: gr.root})
	if err != nil {
		return nil, nil, err
	}
	slices.SortFunc(mounts, func(a, b gw.Mount) int { return strings.Compare(a.Name, b.Name) })
	return tree, mounts, nil
}

// broker is the credentials of a grant's folders, and the calls of the
// folders the agent host serves, which the gateway asks the session
// runtime for on the grant stream: it answers for the session and the
// root of its tree, so a request names neither. The relay sends each ask,
// and gives it the runtime's answer.
type broker struct {
	asks chan ask
}

// ask is one request to the session runtime, and where its answer goes.
type ask struct {
	request gw.Message
	answer  chan gw.Message
}

// Get implements credential.Credentials.
func (b *broker) Get(ctx context.Context, _, name string) (credential.Credential, error) {
	return b.credential(ctx, gw.Message{Type: gw.TypeCredentialsGet, Name: name})
}

// Refresh implements credential.Credentials.
func (b *broker) Refresh(ctx context.Context, _ string, stale credential.Credential) (credential.Credential, error) {
	return b.credential(ctx, gw.Message{Type: gw.TypeCredentialsRefresh, Name: stale.Name, Credential: stale})
}

// credential is the answer to the credentials request request: the
// credential, or credential.ErrExpired when the user has none or must
// reconnect, or the error of a request the runtime could not answer.
func (b *broker) credential(ctx context.Context, request gw.Message) (credential.Credential, error) {
	m, err := b.ask(ctx, request)
	switch {
	case err != nil:
		return credential.Credential{}, err
	case len(m.Expired) > 0:
		return credential.Credential{}, credential.ErrExpired
	case m.Error != "":
		return credential.Credential{}, errors.New(m.Error)
	}
	return m.Credential, nil
}

// file is the runtime's result of c, a call of a folder the agent host
// serves, with data a write's bytes, in the trace of ctx: with a read's
// bytes.
func (b *broker) file(ctx context.Context, c gw.FileCall, data []byte) (gw.FileResult, []byte, error) {
	m, err := b.ask(ctx, gw.Message{Type: gw.TypeFile, File: c, Data: data, Trace: telemetry.Inject(ctx)})
	return m.Result, m.Data, err
}

// ask sends request to the session runtime and is its answer. It fails
// with ctx's error once ctx ends first: a request's ends when the grant's
// stream ends, as the worker that sent it then ends.
func (b *broker) ask(ctx context.Context, request gw.Message) (gw.Message, error) {
	a := ask{request: request, answer: make(chan gw.Message, 1)}
	asks := b.asks
	for {
		select {
		case asks <- a:
			asks = nil
		case m := <-a.answer:
			return m, nil
		case <-ctx.Done():
			return gw.Message{}, ctx.Err()
		}
	}
}

// file is the handler of the files API call op: it finds the grant the
// request names, checks that the client's certificate is the
// supervisor's the grant pins, and serves the request with serve, given
// the grant's mounts and the route of the file the query names, in a span
// of the trace its headers carry. The error serve returns is the reply.
func (g *Gateway) file(op string, serve func(ctx context.Context, w http.ResponseWriter, r *http.Request, mounts []gw.Mount, rt vfs.Route) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		g.mu.Lock()
		gr := g.grants[r.Header.Get(gw.GrantHeader)]
		g.mu.Unlock()
		switch {
		case gr == nil:
			reply(w, http.StatusForbidden, gw.Error{Message: "the grant is unknown or has ended"})
			return
		case r.TLS.PeerCertificates[0].VerifyHostname(gr.supervisor) != nil:
			reply(w, http.StatusForbidden, gw.Error{Message: "the client is not the grant's supervisor"})
			return
		}
		ctx := otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		ctx, span := telemetry.Tracer().Start(ctx, spanPrefix+op, trace.WithSpanKind(trace.SpanKindServer))
		tree, mounts := gr.current()
		err := serve(ctx, w, r, mounts, route(ctx, tree, r.URL.Query().Get(gw.QueryMount), r.URL.Query().Get(gw.QueryPath)))
		endSpan(ctx, span, err)
		if err == nil {
			return
		}
		e := vfs.ErrorOf(err)
		status := http.StatusBadRequest
		switch e.Code {
		case gw.CodeExpired:
			status = http.StatusUnauthorized
		case "":
			status = http.StatusBadGateway
		}
		reply(w, status, e)
	}
}

// reply answers a files API request that failed with status and e.
func reply(w http.ResponseWriter, status int, e gw.Error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(e)
}

// route is the route of path in the mount m of tree. m must be one
// segment and path clean and relative ("" is the mount's root), so a
// request reaches only the mount it names.
func route(ctx context.Context, tree *vfs.MountSession, m, path string) vfs.Route {
	if !fs.ValidPath(m) || m == "." || strings.Contains(m, "/") || !fs.ValidPath(cmp.Or(path, ".")) {
		return tree.Route(ctx, "")
	}
	virtual := mount.WorkspacePoint + "/" + m
	if path != "" && path != "." {
		virtual += "/" + path
	}
	return tree.Route(ctx, virtual)
}

func serveMounts(_ context.Context, w http.ResponseWriter, _ *http.Request, mounts []gw.Mount, _ vfs.Route) error {
	return writeJSON(w, mounts)
}

func serveStat(ctx context.Context, w http.ResponseWriter, _ *http.Request, _ []gw.Mount, rt vfs.Route) error {
	st, err := rt.Stat(ctx)
	if err != nil {
		return err
	}
	return writeJSON(w, gw.FileInfo(st))
}

func serveList(ctx context.Context, w http.ResponseWriter, _ *http.Request, _ []gw.Mount, rt vfs.Route) error {
	ents, err := rt.ReadDir(ctx)
	if err != nil {
		return err
	}
	out := make([]gw.DirEntry, len(ents))
	for i, e := range ents {
		out[i] = gw.DirEntry(e)
	}
	return writeJSON(w, out)
}

func serveMkdir(ctx context.Context, w http.ResponseWriter, _ *http.Request, _ []gw.Mount, rt vfs.Route) error {
	if err := rt.MkdirAll(ctx); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func serveRemove(ctx context.Context, w http.ResponseWriter, _ *http.Request, _ []gw.Mount, rt vfs.Route) error {
	if err := rt.Remove(ctx); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// serveRead answers the one byte range of the Range header, bytes=a-b,
// with 206 and the bytes the file has of it, streamed through one buffer
// of at most readBuffer bytes, and the file's size as it opened in the
// Content-Range: bytes a-c/size, or bytes */size when it has none of
// them. A read that fails once the answer has started cuts the stream, so
// the client sees it fail.
func serveRead(ctx context.Context, w http.ResponseWriter, r *http.Request, _ []gw.Mount, rt vfs.Route) error {
	first, last, ok := byteRange(r.Header.Get("Range"))
	if !ok {
		return fmt.Errorf("%w: the Range header is not one range bytes=a-b", vfs.ErrInvalidPath)
	}
	f, err := rt.Open(ctx)
	if err != nil {
		return err
	}
	defer f.Close()
	size := f.Stat().Size
	end := min(last+1, size)
	buf := make([]byte, min(max(end-first, 0), readBuffer))
	n, err := f.ReadAt(ctx, buf, first)
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", size))
	if n > 0 {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, end-1, size))
	}
	w.WriteHeader(http.StatusPartialContent)
	for off := first; ; {
		_, _ = w.Write(buf[:n]) //nolint:gosec // G705: an application/octet-stream body, which no browser renders
		off += int64(n)
		if off >= end {
			return nil
		}
		if err != nil {
			panic(http.ErrAbortHandler)
		}
		n, err = f.ReadAt(ctx, buf[:min(int64(len(buf)), end-off)], off)
	}
}

// readBuffer is the most bytes of a read the gateway holds at once.
const readBuffer = 256 << 10

// byteRange is the first and last byte of h, a Range header of one range
// bytes=a-b with a <= b.
func byteRange(h string) (first, last int64, ok bool) {
	spec, ok := strings.CutPrefix(h, "bytes=")
	a, b, cut := strings.Cut(spec, "-")
	first, errA := strconv.ParseInt(a, 10, 64)
	last, errB := strconv.ParseInt(b, 10, 64)
	return first, last, ok && cut && errA == nil && errB == nil && first >= 0 && first <= last
}

func serveWrite(ctx context.Context, w http.ResponseWriter, r *http.Request, _ []gw.Mount, rt vfs.Route) error {
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, vfs.MaxReadFileBytes))
	if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
		err = fmt.Errorf("%w (max %d bytes)", vfs.ErrTooLarge, vfs.MaxReadFileBytes)
	}
	if err != nil {
		return err
	}
	if err := rt.WriteFile(ctx, data); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func writeJSON(w http.ResponseWriter, v any) error {
	w.Header().Set("Content-Type", "application/json")
	return json.NewEncoder(w).Encode(v)
}

// The spans of the gateway (tacklr.gateway.<op> for a files API call),
// and the event of their logs.
const (
	spanPrefix  = "tacklr.gateway."
	spanBind    = spanPrefix + "bind"
	eventFailed = "gateway.failed"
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
