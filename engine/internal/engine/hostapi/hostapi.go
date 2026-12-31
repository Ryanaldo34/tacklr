// Package hostapi is the engine's host API: how applications create,
// drive and read sessions, and put knowledge files in the agent host's
// brain. Every surface turns its input into a Command, which the server checks
// with the agent host's authorize hook and runs on the engine, so the
// rules have one owner: HTTP with JSON for every command and read, and a
// WebSocket per session that streams its logged events and the model's
// deltas and takes prompts, resumes, interrupts and closes.
//
// Every caller reaches the engine over mTLS. A gateway in front of the
// engine, which verified the end user, names its caller in request
// headers; any other client is its certificate's subject.
package hostapi

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"github.com/ryanaldo34/tacklr/engine/internal/brain"
	"github.com/ryanaldo34/tacklr/engine/internal/engine"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/bus"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	wire "github.com/ryanaldo34/tacklr/internal/wire/hostapi"
	"github.com/ryanaldo34/tacklr/session"
)

// maxBody is the largest request body, and the largest socket message, the
// host API reads.
const maxBody = 32 << 20

// Config is the host API's configuration.
type Config struct {
	// Engine runs the commands.
	Engine *engine.Engine
	// TLS has the server's certificate and the CAs that verify its
	// callers' client certificates (ClientCAs). Serve requires TLS 1.3 and
	// a verified client certificate of every caller.
	TLS *tls.Config
	// Gateways are the subjects (pkix.Name.String) of the client
	// certificates of the gateways in front of the engine: a gateway's
	// request names the caller it verified in SubjectHeader, and its
	// claims, a JSON object, in ClaimsHeader. Claims that are not one are
	// none. Any other client is its certificate's subject, whatever its
	// headers say.
	Gateways                    []string
	SubjectHeader, ClaimsHeader string
	// Queue, when set, is the queue of commands Consume takes: each
	// message is a Command as JSON, whose caller its producer names in
	// the message's attributes SubjectAttribute and ClaimsAttribute (a
	// JSON object), trusted as the queue's access policy admits only
	// trusted producers.
	Queue                             bus.Queue
	SubjectAttribute, ClaimsAttribute string
	// Backoff is how long Consume waits after the queue failed before it
	// receives again; it doubles after each further failure, up to 30
	// seconds. Zero waits a second.
	Backoff time.Duration
}

// Server serves the host API.
type Server struct {
	cfg Config
	mux *http.ServeMux
}

// New is the host API of cfg.
func New(cfg Config) *Server {
	s := &Server{cfg: cfg, mux: http.NewServeMux()}
	routes := map[string]string{
		"PUT " + wire.PathSession:    wire.ActionCreate,
		"GET " + wire.PathSession:    wire.ActionStatus,
		"DELETE " + wire.PathSession: wire.ActionDelete,
		"POST " + wire.PathPrompt:    wire.ActionPrompt,
		"POST " + wire.PathResume:    wire.ActionResume,
		"POST " + wire.PathInterrupt: wire.ActionInterrupt,
		"POST " + wire.PathClose:     wire.ActionClose,
		"POST " + wire.PathRenewed:   wire.ActionRenewed,
		"GET " + wire.PathJobs:       wire.ActionJobs,
		"GET " + wire.PathHead:       wire.ActionHead,
		"GET " + wire.PathEvents:     wire.ActionEvents,
		"PUT " + wire.PathFiles:      wire.ActionIngest,
		"GET " + wire.PathSocket:     wire.ActionSubscribe,
	}
	for pattern, action := range routes {
		s.mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) { s.serve(w, r, action) })
	}
	return s
}

// Serve serves the host API on ln, over TLS 1.3 with cfg.TLS and a
// verified client certificate of every caller, until ctx ends: it returns
// ctx's error then, else the error ln failed with.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	config := s.cfg.TLS.Clone()
	config.MinVersion, config.ClientAuth = tls.VersionTLS13, tls.RequireAndVerifyClientCert
	srv := &http.Server{Handler: s.mux, TLSConfig: config, ReadHeaderTimeout: 10 * time.Second, BaseContext: func(net.Listener) context.Context { return ctx }}
	defer context.AfterFunc(ctx, func() { _ = srv.Close() })()
	err := srv.ServeTLS(ln, "", "")
	return cmp.Or(ctx.Err(), err)
}

// do runs c for caller: it asks the agent host's authorize hook whether
// caller may take c's action on c's session, then runs it on the engine,
// and returns its result. It fails with the engine's errors as they are,
// which rejection turns into the command's: not_found, unavailable (with
// the owner of a session another engine process owns), unauthorized or
// invalid. A create of a session that exists is done when it is the
// request that created it, as a redelivery is, and invalid when it is
// another.
func (s *Server) do(ctx context.Context, caller agenthost.Caller, c wire.Command) (any, error) {
	if err := s.authorize(ctx, caller, c); err != nil {
		return nil, err
	}
	return s.run(ctx, c)
}

// run runs c on the engine, once authorized, and is its result, with the
// engine's errors as they are: c's ID, when set, names its prompt, resume
// or interrupt for good, which the session takes once. A command of no
// action the host API has is invalid.
func (s *Server) run(ctx context.Context, c wire.Command) (any, error) {
	e := s.cfg.Engine
	switch c.Action {
	case wire.ActionCreate:
		c.Create.ID = c.Session
		id, err := e.CreateSession(ctx, c.Create)
		if !errors.Is(err, ledger.ErrExists) {
			return wire.Created{ID: id}, err
		}
		was, err := e.Created(ctx, c.Session)
		if err != nil {
			return nil, err
		}
		before, _ := json.Marshal(was)
		again, _ := json.Marshal(c.Create)
		if !bytes.Equal(before, again) {
			return nil, fmt.Errorf("%w: session %s exists with agent %q and specialist %q from another create", fault.ErrInvalid, c.Session, was.Agent, was.Specialist)
		}
		return wire.Created{ID: c.Session}, nil
	case wire.ActionPrompt:
		return struct{}{}, e.Prompt(ctx, c.Session, c.ID, c.Prompt)
	case wire.ActionResume:
		return struct{}{}, e.Resume(ctx, c.Session, c.ID, c.Resume)
	case wire.ActionInterrupt:
		return struct{}{}, e.Interrupt(ctx, c.Session, c.ID, c.Interrupt)
	case wire.ActionClose:
		return struct{}{}, e.Close(ctx, c.Session)
	case wire.ActionDelete:
		return struct{}{}, e.Delete(ctx, c.Session)
	case wire.ActionRenewed:
		return struct{}{}, e.Renewed(ctx, c.Session, c.Renewed.Names...)
	case wire.ActionStatus:
		return e.Status(ctx, c.Session)
	case wire.ActionJobs:
		return e.Jobs(ctx, c.Session)
	case wire.ActionHead:
		head, err := e.Head(ctx, c.Session)
		return wire.Head{Head: head}, err
	case wire.ActionEvents:
		return e.Events(ctx, c.Session, c.After, c.Limit)
	case wire.ActionIngest:
		obj, err := e.Ingest(ctx, c.File)
		return wire.Ingested{ID: obj.ID.String()}, err
	}
	return nil, fmt.Errorf("%w: %q is not a command", fault.ErrInvalid, c.Action)
}

// authorize asks the agent host's authorize hook whether caller may take
// c's action, on c's session and the root of its tree: the session to
// create's parent's root, else the session itself for a create or a
// delete, which names a tree's root. It fails with a rejection the hook
// decided, or unavailable when it could not decide, and as Engine.Root
// does.
func (s *Server) authorize(ctx context.Context, caller agenthost.Caller, c wire.Command) error {
	a := agenthost.Authorize{Caller: caller, Action: c.Action, Session: string(c.Session), Root: string(c.Session), Namespace: c.File.Namespace}
	var root session.ID
	var err error
	switch c.Action {
	case wire.ActionCreate, wire.ActionDelete, wire.ActionIngest:
		if c.Create.Parent != "" {
			root, err = s.cfg.Engine.Root(ctx, c.Create.Parent)
			a.Root = string(root)
		}
	default:
		root, err = s.cfg.Engine.Root(ctx, c.Session)
		a.Root = string(root)
	}
	if err != nil {
		return err
	}
	d, err := s.cfg.Engine.Authorize(ctx, a)
	switch {
	case err != nil:
		return &session.Rejection{Kind: session.RejectUnavailable, Text: "the agent host cannot authorize: " + err.Error()}
	case !d.Allow:
		return &session.Rejection{Kind: session.RejectUnauthorized, Text: cmp.Or(d.Reason, "the agent host denied "+c.Action)}
	}
	return nil
}

// rejection is err as the rejection of a command: the engine's errors by
// their kind; any other is unavailable.
func rejection(err error) *session.Rejection {
	if r, ok := errors.AsType[*session.Rejection](err); ok {
		return r
	}
	r := &session.Rejection{Kind: session.RejectUnavailable, Text: err.Error()}
	owner, owned := errors.AsType[*engine.OwnerError](err)
	prompt, conflict := errors.AsType[*engine.PromptError](err)
	switch {
	case owned:
		r.Owner = owner.Owner
	case conflict:
		r.Kind, r.Prompts = session.RejectConflict, prompt.Took
	case errors.Is(err, ledger.ErrNotFound), errors.Is(err, fault.ErrNotFound), errors.Is(err, brain.ErrNotFound):
		r.Kind = session.RejectNotFound
	case errors.Is(err, fault.ErrInvalid), errors.Is(err, brain.ErrInvalid):
		r.Kind = session.RejectInvalid
	}
	return r
}

// status is the HTTP status of a rejection, by its kind.
var status = map[session.RejectionKind]int{
	session.RejectNotFound:     http.StatusNotFound,
	session.RejectUnavailable:  http.StatusServiceUnavailable,
	session.RejectUnauthorized: http.StatusForbidden,
	session.RejectInvalid:      http.StatusBadRequest,
	session.RejectConflict:     http.StatusConflict,
}

// serve serves the request r of action: the command of its path, query
// and body, which it answers with the command's result or rejection, or
// for subscribe the session's socket.
func (s *Server) serve(w http.ResponseWriter, r *http.Request, action string) {
	c := wire.Command{Action: action, Session: session.ID(r.PathValue("id"))}
	caller := s.caller(r)
	q := r.URL.Query()
	after, afterErr := strconv.ParseUint(cmp.Or(q.Get("after"), "0"), 10, 64)
	limit, limitErr := strconv.Atoi(cmp.Or(q.Get("limit"), "0"))
	c.After, c.Limit = session.Seq(after), limit
	err := errors.Join(afterErr, limitErr)
	if body := input(&c); body != nil && err == nil {
		err = json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody)).Decode(body)
	}
	var out any
	if err != nil {
		err = &session.Rejection{Kind: session.RejectInvalid, Text: err.Error()}
	} else if action == wire.ActionSubscribe {
		err = s.subscribe(w, r, caller, c)
	} else {
		out, err = s.do(r.Context(), caller, c)
	}
	switch {
	case action == wire.ActionSubscribe && err == nil:
		return
	case err != nil:
		r := rejection(err)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status[r.Kind])
		out = r
	default:
		w.Header().Set("Content-Type", "application/json")
	}
	_ = json.NewEncoder(w).Encode(out)
}

// input is the part of c a request of its action has as its body: none
// for a read, a close or a delete.
func input(c *wire.Command) any {
	switch c.Action {
	case wire.ActionCreate:
		return &c.Create
	case wire.ActionPrompt:
		return &c.Prompt
	case wire.ActionResume:
		return &c.Resume
	case wire.ActionInterrupt:
		return &c.Interrupt
	case wire.ActionRenewed:
		return &c.Renewed
	case wire.ActionIngest:
		return &c.File
	}
	return nil
}

// caller is who calls in r: the caller a gateway named in its headers,
// else the subject of r's client certificate.
func (s *Server) caller(r *http.Request) agenthost.Caller {
	subject := r.TLS.PeerCertificates[0].Subject.String()
	if !slices.Contains(s.cfg.Gateways, subject) {
		return agenthost.Caller{Subject: subject}
	}
	c := agenthost.Caller{Subject: r.Header.Get(s.cfg.SubjectHeader)}
	_ = json.Unmarshal([]byte(r.Header.Get(s.cfg.ClaimsHeader)), &c.Claims)
	return c
}

// socketActions are the commands a socket takes for its session: a chat
// UI's. Create, delete and renewed are a backend's, over HTTP or a queue.
var socketActions = []string{wire.ActionPrompt, wire.ActionResume, wire.ActionInterrupt, wire.ActionClose}

// subscribe serves the socket of c's session for caller, once its
// authorize hook allows the subscription: the session's events after
// c.After, logged and live, until the caller or the engine closes it or
// the session is gone, which it sends as a rejection with no command
// before it closes; and each command of socketActions the caller sends
// for the session (do), which it answers with done or its rejection, by
// the command's ID, which names its answer alone: any other is invalid. It
// fails, before the socket opens, as do does.
func (s *Server) subscribe(w http.ResponseWriter, r *http.Request, caller agenthost.Caller, c wire.Command) error {
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	if err := s.authorize(ctx, caller, c); err != nil {
		return err
	}
	sub, err := s.cfg.Engine.Subscribe(ctx, c.Session, c.After)
	if err != nil {
		return err
	}
	defer sub.Close()
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return nil
	}
	conn.SetReadLimit(maxBody)
	read := make(chan struct{})
	go func() {
		defer close(read)
		defer cancel()
		for {
			var in wire.Command
			if wsjson.Read(ctx, conn, &in) != nil {
				return
			}
			reply := wire.Message{Type: wire.MessageDone, ID: in.ID}
			in.Session, in.ID = c.Session, ""
			var err error = &session.Rejection{Kind: session.RejectInvalid, Text: fmt.Sprintf("a socket takes no %s; it takes %v", in.Action, socketActions)}
			if slices.Contains(socketActions, in.Action) {
				_, err = s.do(ctx, caller, in)
			}
			if err != nil {
				reply.Type, reply.Rejection = wire.MessageRejected, rejection(err)
			}
			_ = wsjson.Write(ctx, conn, reply)
		}
	}()
	for ev := range sub.Events() {
		_ = wsjson.Write(ctx, conn, wire.Message{Type: wire.MessageEvent, Event: &ev})
	}
	if err := sub.Err(); err != nil {
		_ = wsjson.Write(ctx, conn, wire.Message{Type: wire.MessageRejected, Rejection: rejection(err)})
	}
	_ = conn.Close(websocket.StatusNormalClosure, "")
	<-read
	return nil
}
