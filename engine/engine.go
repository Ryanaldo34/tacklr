// Package engine is Tacklr's durable runtime. It runs each session as a
// goroutine over the session's log in the ledger: every nondeterministic
// step the session takes (a model request, a tool call, a job, a wake it
// takes from its mailbox) is an entry, with the durable events it made and
// the State rows it changed, appended in one write. A session that
// stopped mid-step, in a crash or a shutdown, goes on from its log: a
// replay returns each logged step's result instead of running it again, and
// the steps after the last entry run.
//
// A session runs only while it has work: when it would wait for a wake,
// it logs its State and its goroutine ends; the next wake starts it again.
// A job runs as a child session, with its own log, and its end is a wake
// to its parent. Events go to subscribers from the log, and the model's
// deltas only to the subscribers that listen as they stream.
//
// One process owns a session: the ledger fences its appends by the owner's
// token. Engine is the API hosts drive sessions with.
package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// Config is what every session of the process runs with.
type Config struct {
	// Agent is what every session runs; a specialist session runs its
	// specialist on it.
	Agent tacklr.AgentOptions
	// Ledger keeps the sessions' logs. It is required.
	Ledger ledger.Store
	// Secrets keeps each session's credentials. It is required.
	Secrets *session.SealedSecrets
	// Addr is this process's stable address: the owner the ledger records
	// for the sessions it runs, which Recover takes back after a restart.
	// It is required.
	Addr string
	// MaxToolCalls bounds how many tool calls of one reply run at once
	// (default 32).
	MaxToolCalls int
	// MaxChildren bounds a session's running jobs (default 1000).
	MaxChildren int
	// StepAttempts is how many times a step that failed on the network
	// runs (default 3).
	StepAttempts int
	// RetryBackoff is the first wait before a step, or a run the ledger
	// stopped, runs again; it doubles up to 30 seconds (default one second).
	RetryBackoff time.Duration
}

const (
	defaultMaxToolCalls = 32
	defaultMaxChildren  = 1000
	defaultStepAttempts = 3
	defaultRetryBackoff = time.Second
	retryBackoffMax     = 30 * time.Second
)

// Engine runs sessions in this process: it is how a host creates
// sessions, delivers them work (Prompt, Resume, Cancel, Close) and reads
// them (Status, Jobs, Head, Subscribe).
type Engine struct {
	cfg  Config
	ctx  context.Context
	stop context.CancelFunc
	wg   sync.WaitGroup

	mu       sync.Mutex
	sessions map[session.ID]*sess
}

// New returns an engine for cfg. It fails without cfg.Ledger, cfg.Secrets or
// cfg.Addr. Call Recover once it can serve, and Shutdown when the process
// stops.
func New(cfg Config) (*Engine, error) {
	switch {
	case cfg.Ledger == nil:
		return nil, errors.New("engine: Config.Ledger is required")
	case cfg.Secrets == nil:
		return nil, errors.New("engine: Config.Secrets is required")
	case cfg.Addr == "":
		return nil, errors.New("engine: Config.Addr is required")
	}
	cfg.MaxToolCalls = positive(cfg.MaxToolCalls, defaultMaxToolCalls)
	cfg.MaxChildren = positive(cfg.MaxChildren, defaultMaxChildren)
	cfg.StepAttempts = positive(cfg.StepAttempts, defaultStepAttempts)
	cfg.RetryBackoff = positive(cfg.RetryBackoff, defaultRetryBackoff)
	ctx, stop := context.WithCancel(context.Background())
	return &Engine{cfg: cfg, ctx: ctx, stop: stop, sessions: map[session.ID]*sess{}}, nil
}

func positive[T int | time.Duration](v, def T) T {
	if v <= 0 {
		return def
	}
	return v
}

// backoff waits before the n-th retry, from 1: RetryBackoff, doubled for
// each retry up to 30 seconds, or until ctx ends. It reports whether ctx
// is still live.
func (e *Engine) backoff(ctx context.Context, n int) bool {
	d := e.cfg.RetryBackoff
	for range n - 1 {
		d = min(d*2, retryBackoffMax)
	}
	wait, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	<-wait.Done()
	return ctx.Err() == nil
}

// Recover takes back the sessions the ledger records this process as the
// owner of, after a restart: each one that stopped mid-run, has wakes it
// did not take, or ended owing its parent or its cleanup, runs again from
// its log. It returns the sessions it could
// not read.
func (e *Engine) Recover(ctx context.Context) error {
	ids, err := e.cfg.Ledger.Owned(ctx, e.cfg.Addr)
	if err != nil {
		return err
	}
	var errs []error
	for _, id := range ids {
		if _, err := e.own(ctx, id, 0); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Shutdown stops every session's goroutine and waits for them, or for ctx.
// A step that runs is stopped and logs nothing: the next owner runs it
// again.
func (e *Engine) Shutdown(ctx context.Context) error {
	e.stop()
	done := make(chan struct{})
	go func() {
		e.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Delete erases every session of root's tree: their logs and States.
// Close a session before you delete it.
func (e *Engine) Delete(ctx context.Context, root session.ID) error {
	if err := e.cfg.Ledger.Delete(ctx, root); err != nil {
		return err
	}
	e.mu.Lock()
	all := slices.Collect(maps.Values(e.sessions))
	e.mu.Unlock()
	for _, s := range all {
		s.mu.Lock()
		gone := s.rec.Root == root
		s.mu.Unlock()
		if gone {
			e.drop(s)
		}
	}
	return nil
}

// own is session id, run by this process: read from the ledger and taken
// over the first time, when a session that stopped mid-run, or has wakes
// it did not take, runs again. tok is the token of a session this process
// just created, which it owns already; zero takes the session over. It
// fails with session.ErrNotFound, and with ledger.ErrFenced when another
// process took the session over meanwhile.
func (e *Engine) own(ctx context.Context, id session.ID, tok ledger.Token) (*sess, error) {
	e.mu.Lock()
	s, ok := e.sessions[id]
	if !ok {
		s = &sess{e: e, id: id}
		e.sessions[id] = s
	}
	e.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.owned {
		return s, nil
	}
	err := s.load(ctx)
	switch {
	case err == nil && tok > 0:
		s.tok, s.owned = tok, true
	case err == nil:
		err = s.acquire(ctx)
	}
	if err != nil {
		e.mu.Lock()
		if e.sessions[id] == s {
			delete(e.sessions, id)
		}
		e.mu.Unlock()
		return nil, err
	}
	if len(s.steps) > 0 || len(s.mail) > 0 || len(s.partial) > 0 {
		s.startLocked()
	}
	return s, nil
}

// open is session id for a client: with take, the one this process runs,
// read from the ledger and taken over the first time; without, the one
// this process runs, else as the ledger has it now, which takes nothing
// over. A closed session is not found.
func (e *Engine) open(ctx context.Context, id session.ID, take bool) (*sess, error) {
	var s *sess
	var err error
	if take {
		s, err = e.own(ctx, id, 0)
	} else {
		e.mu.Lock()
		s = e.sessions[id]
		e.mu.Unlock()
		owned := false
		if s != nil {
			s.mu.Lock()
			owned = s.owned
			s.mu.Unlock()
		}
		if !owned {
			s = &sess{e: e, id: id}
			s.mu.Lock()
			err = s.load(ctx)
			s.mu.Unlock()
		}
	}
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, fmt.Errorf("%w: session %s is closed", session.ErrNotFound, id)
	}
	return s, nil
}

// drop forgets s in memory: the next own reads it again.
func (e *Engine) drop(s *sess) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.sessions[s.id] == s {
		delete(e.sessions, s.id)
	}
}

// create stores a new session, owned by this process, with its first State
// and first wakes, and runs it when it has wakes. It fails with
// session.ErrExists.
func (e *Engine) create(ctx context.Context, rec ledger.Session, st *sessionState, wakes ...Wake) error {
	rec.Created = time.Now()
	rec.Owner = ledger.Owner{Addr: e.cfg.Addr}
	entries := []ledger.Entry{{Kind: kindSuspend, Value: encode(suspended{State: st}), At: rec.Created}}
	for _, w := range wakes {
		entries = append(entries, ledger.Entry{Kind: kindWake, Value: encode(w), At: rec.Created})
	}
	if err := e.cfg.Ledger.Create(ctx, rec, entries); err != nil {
		return err
	}
	if len(wakes) == 0 {
		return nil
	}
	_, err := e.own(ctx, rec.ID, 1)
	return err
}

// startChild creates job id, a child of the session at root, with its task
// as its first wake, and runs it. A child that exists already (the step
// that started it runs again) is taken over instead.
func (e *Engine) startChild(root, id session.ID, ident Identity, task Wake) error {
	rec := ledger.Session{ID: id, Root: root, Parent: ident.Parent}
	err := e.create(e.ctx, rec, newState(id, ident, nil, nil), task)
	if errors.Is(err, session.ErrExists) {
		_, err = e.own(e.ctx, id, 0)
	}
	return err
}

// wake delivers w to session id. A session that is gone is not an error.
func (e *Engine) wake(id session.ID, w Wake) error {
	s, err := e.own(e.ctx, id, 0)
	if err == nil {
		err = s.deliver(w)
	}
	if errors.Is(err, session.ErrNotFound) {
		return nil
	}
	return err
}

// cleanUp is what a session's close does once it is logged: it deletes the
// session's credentials, closes its children, and forgets the messages it
// saved in the agent's brain.
func (e *Engine) cleanUp(id session.ID) error {
	err := e.cfg.Secrets.Delete(e.ctx, id)
	var children []session.ID
	if err == nil {
		children, err = e.cfg.Ledger.Children(e.ctx, id)
	}
	for _, child := range children {
		if err == nil {
			err = e.wake(child, Wake{Kind: WakeClose})
		}
	}
	if err == nil {
		err = tacklr.ForgetSession(e.ctx, e.cfg.Agent, string(id))
	}
	return err
}

// CreateSession creates a session: a child of req.Parent when it is set.
// It fails with session.ErrInvalid for state JSON cannot hold, and with
// session.ErrExists for an id that is taken.
func (e *Engine) CreateSession(ctx context.Context, req CreateSession) (session.ID, error) {
	if err := checkState(req.State); err != nil {
		return "", err
	}
	id := cmp.Or(req.SessionID, session.ID(uuid.NewString()))
	rec := ledger.Session{ID: id, Root: id, Parent: req.Parent}
	if req.Parent != "" {
		parent, err := e.cfg.Ledger.Session(ctx, req.Parent)
		if err != nil {
			return "", err
		}
		rec.Root = parent.Root
	}
	ident := Identity{Specialist: req.Specialist, Parent: req.Parent, Mounts: req.Mounts}
	if err := e.create(ctx, rec, newState(id, ident, session.DurableMCPServers(req.MCPServers), req.State)); err != nil {
		return "", err
	}
	return id, nil
}

// Prompt delivers a prompt to the session. While a turn runs or is parked
// it steers it; it does not cancel the model call in flight.
func (e *Engine) Prompt(ctx context.Context, id session.ID, p Prompt) error {
	auth := p.Auth
	p.MCPServers, p.Auth = session.DurableMCPServers(p.MCPServers), p.Auth.WithoutSecrets()
	return e.send(ctx, id, &auth, p.State, Wake{Kind: WakePrompt, Prompt: p})
}

// Resume answers the session's parked call.
func (e *Engine) Resume(ctx context.Context, id session.ID, r Resume) error {
	auth := r.Auth
	r.Auth = r.Auth.WithoutSecrets()
	return e.send(ctx, id, &auth, r.State, Wake{Kind: WakeResume, Resume: r})
}

// Cancel aborts the session's turn and stops its jobs. The session stays
// open.
func (e *Engine) Cancel(ctx context.Context, id session.ID) error {
	return e.send(ctx, id, nil, nil, Wake{Kind: WakeCancel})
}

// send delivers w, in the trace of ctx, to session id. The credentials of
// auth go to the secret storage, where the session's jobs read them too;
// w holds none. It fails with session.ErrInvalid for state JSON cannot
// hold, and with session.ErrNotFound.
func (e *Engine) send(ctx context.Context, id session.ID, auth *session.AuthContext, state map[string]any, w Wake) error {
	if err := checkState(state); err != nil {
		return err
	}
	s, err := e.open(ctx, id, true)
	if err != nil {
		return err
	}
	if auth != nil {
		if err := e.cfg.Secrets.Put(ctx, id, session.Secrets{Auth: *auth}); err != nil {
			return err
		}
	}
	w.Trace = telemetry.Inject(ctx)
	return s.deliver(w)
}

// Close destroys the session: it ends, closes its jobs, forgets the
// messages it saved and deletes its credentials. Its log stays until
// Delete. Closing a closed session is not an error.
func (e *Engine) Close(ctx context.Context, id session.ID) error {
	s, err := e.own(ctx, id, 0)
	if err != nil {
		return err
	}
	return s.deliver(Wake{Kind: WakeClose, Trace: telemetry.Inject(ctx)})
}

// Status is the session's status: running, complete or failed. A child
// waiting on its user stays running. It reads the session as it is, and
// takes nothing over.
func (e *Engine) Status(ctx context.Context, id session.ID) (Status, error) {
	s, err := e.open(ctx, id, false)
	if err != nil {
		return Status{ID: id, State: Unknown}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status, nil
}

// Jobs is the session's running jobs, in start order: the ones its tools
// list (list_children). A job waiting on its user still runs; read its
// status with Status. A child a host created with a Parent is not a job.
func (e *Engine) Jobs(ctx context.Context, id session.ID) ([]tacklr.Job, error) {
	s, err := e.open(ctx, id, false)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.jobs, nil
}

// Head is the Seq of the session's last event. Pass it to Subscribe to
// tail from now.
func (e *Engine) Head(ctx context.Context, id session.ID) (session.Seq, error) {
	if _, err := e.open(ctx, id, false); err != nil {
		return 0, err
	}
	last, err := e.cfg.Ledger.Last(ctx, id, kindEvent)
	return last.Seq, err
}
