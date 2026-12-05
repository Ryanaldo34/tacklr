// Package engine is Tacklr's durable runtime. It runs each session as a
// goroutine over the session's log in the ledger: every nondeterministic
// step the session takes (a model request, a tool call, a job, the wakes
// it takes from its mailbox) is an entry, with the durable events it made,
// the State rows it changed and the session's state after it, appended in
// one write. A session that stopped, in a crash or a shutdown, goes on
// from the state at its log's tail: nothing is run again but the step that
// had no entry yet, and a fork from an entry starts from the state there.
//
// A session runs only while it has work: when it would wait for a wake,
// its goroutine ends; the next wake starts it again. A job runs as a child
// session, with its own log, and its end is a wake to its parent. What a
// step asks of other sessions and stores (start or cancel a job, tell the
// parent, clean up, write to the brain) is data in its entry, carried out
// once the entry is logged. Events go to subscribers from the log, and the
// model's deltas only to the subscribers that listen as they stream.
//
// One process owns a session: the one that created it, by its stable
// address; the ledger takes appends only from it, and Recover takes its
// sessions back after a restart. Engine is the API hosts drive sessions
// with.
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
	// specialist on it. New checks and builds it.
	Agent tacklr.AgentOptions
	// Ledger keeps the sessions' logs. It is required.
	Ledger ledger.Store
	// Secrets keeps each session's credentials. It is required.
	Secrets *session.SealedSecrets
	// Addr is this process's stable address: the owner the ledger records
	// for the sessions it creates, which Recover takes back after a
	// restart. It is required.
	Addr string
}

const (
	// maxToolCalls bounds how many tool calls of one reply run at once.
	maxToolCalls = 32
	// maxChildren bounds a session's running jobs.
	maxChildren = 1000
	// stepAttempts is how many times a step that failed on the network
	// runs.
	stepAttempts = 3
	// retryBackoff is the first wait before a step, or a run that
	// stopped, runs again; it doubles up to retryBackoffMax.
	retryBackoff    = time.Second
	retryBackoffMax = 30 * time.Second
)

// OwnerError is an operation on a session another process owns: Owner is
// its address. The host routes the operation to that process.
type OwnerError struct {
	ID    session.ID
	Owner string
}

func (e *OwnerError) Error() string {
	return fmt.Sprintf("engine: session %s is owned by %s", e.ID, e.Owner)
}

// Engine runs sessions in this process: it is how a host creates
// sessions, delivers them work (Prompt, Resume, Cancel, Close) and reads
// them (Status, Jobs, Head, Subscribe).
type Engine struct {
	cfg   Config
	agent *tacklr.Agent
	ctx   context.Context
	stop  context.CancelFunc
	wg    sync.WaitGroup
	// backoffBase is the first retry wait: retryBackoff, shorter in tests.
	backoffBase time.Duration

	mu       sync.Mutex
	sessions map[session.ID]*sess
}

// New returns an engine for cfg, with its agent checked and built
// (tacklr.NewAgent). It fails without cfg.Ledger, cfg.Secrets or
// cfg.Addr, and with the agent's error. Call Recover once it can serve,
// and Shutdown when the process stops.
func New(ctx context.Context, cfg Config) (*Engine, error) {
	switch {
	case cfg.Ledger == nil:
		return nil, errors.New("engine: Config.Ledger is required")
	case cfg.Secrets == nil:
		return nil, errors.New("engine: Config.Secrets is required")
	case cfg.Addr == "":
		return nil, errors.New("engine: Config.Addr is required")
	}
	agent, err := tacklr.NewAgent(ctx, cfg.Agent)
	if err != nil {
		return nil, err
	}
	run, stop := context.WithCancel(context.Background())
	return &Engine{cfg: cfg, agent: agent, ctx: run, stop: stop, backoffBase: retryBackoff, sessions: map[session.ID]*sess{}}, nil
}

// backoff waits before the n-th retry, from 1: backoffBase, doubled for
// each retry up to retryBackoffMax, or until ctx ends. It reports whether
// ctx is still live.
func (e *Engine) backoff(ctx context.Context, n int) bool {
	d := e.backoffBase
	for range n - 1 {
		d = min(d*2, retryBackoffMax)
	}
	wait, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	<-wait.Done()
	return ctx.Err() == nil
}

// Recover takes back the sessions the ledger records this process as the
// owner of, after a restart: each one with work (wakes it did not take,
// a step it did not log, effects it did not carry out) runs again from
// the state at its log's tail. It returns the sessions it could not read.
func (e *Engine) Recover(ctx context.Context) error {
	ids, err := e.cfg.Ledger.Owned(ctx, e.cfg.Addr)
	if err != nil {
		return err
	}
	var errs []error
	for _, id := range ids {
		if _, err := e.own(ctx, id); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Shutdown stops every session's goroutine and waits for them, or for ctx,
// then closes the sessions' harnesses. A step that runs is stopped and
// logs nothing: Recover runs it again.
func (e *Engine) Shutdown(ctx context.Context) error {
	e.stop()
	done := make(chan struct{})
	go func() {
		e.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		return ctx.Err()
	}
	e.mu.Lock()
	all := slices.Collect(maps.Values(e.sessions))
	e.mu.Unlock()
	for _, s := range all {
		s.mu.Lock()
		s.closeHarness()
		s.mu.Unlock()
	}
	return nil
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
		if s.rec.Root == root {
			e.drop(s)
			if !s.running {
				s.closeHarness()
			}
		}
		s.mu.Unlock()
	}
	return nil
}

// own is session id, which this process runs: read from the ledger the
// first time, when a session with work starts running. It fails with
// session.ErrNotFound, and with an *OwnerError for a session another
// process owns: the one place an operation finds its owner elsewhere.
func (e *Engine) own(ctx context.Context, id session.ID) (*sess, error) {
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
	if err == nil && s.rec.Owner != e.cfg.Addr {
		err = &OwnerError{ID: id, Owner: s.rec.Owner}
	}
	if err != nil {
		e.drop(s)
		return nil, err
	}
	s.owned = true
	if s.busy() {
		s.startLocked()
	}
	return s, nil
}

// open is session id for a client: with owned, the one this process runs
// (own); without, the one this process runs, else as the ledger has it
// now, wherever it runs. A closed session is not found.
func (e *Engine) open(ctx context.Context, id session.ID, owned bool) (*sess, error) {
	var s *sess
	var err error
	if owned {
		s, err = e.own(ctx, id)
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

// create stores a new session, owned by this process, with its first
// state and first wakes, and runs it when it has wakes. It fails with
// session.ErrExists.
func (e *Engine) create(ctx context.Context, rec ledger.Session, st *sessionState, wakes ...Wake) error {
	rec.Created, rec.Owner = time.Now(), e.cfg.Addr
	state := ledger.RowChange{Row: ledger.Row{Kind: rowEngine, Value: encode(st)}}
	entries := []ledger.Entry{{Kind: kindStep, Value: encode(record{}), Changes: []ledger.RowChange{state}, At: rec.Created}}
	for _, w := range wakes {
		entries = append(entries, ledger.Entry{Kind: kindWake, Value: encode(w), At: rec.Created})
	}
	if err := e.cfg.Ledger.Create(ctx, rec, entries); err != nil {
		return err
	}
	if len(wakes) == 0 {
		return nil
	}
	_, err := e.own(ctx, rec.ID)
	return err
}

// startChild creates job id, a child of the session at root, with its task
// as its first wake, and runs it. A child that exists already (the effect
// that started it is carried out again) is run instead.
func (e *Engine) startChild(ctx context.Context, root, id session.ID, ident Identity, task Wake) error {
	rec := ledger.Session{ID: id, Root: root, Parent: ident.Parent}
	err := e.create(ctx, rec, newState(id, ident, nil, nil), task)
	if errors.Is(err, session.ErrExists) {
		_, err = e.own(ctx, id)
	}
	return err
}

// wake delivers w to session id. A session that is gone is not an error.
func (e *Engine) wake(ctx context.Context, id session.ID, w Wake) error {
	s, err := e.own(ctx, id)
	if err == nil {
		err = s.deliver(ctx, w)
	}
	if errors.Is(err, session.ErrNotFound) {
		return nil
	}
	return err
}

// cleanUp is what a session's close does once it is logged: it deletes the
// session's credentials, closes its children, and forgets the messages it
// saved in the agent's brain.
func (e *Engine) cleanUp(ctx context.Context, id session.ID) error {
	err := e.cfg.Secrets.Delete(ctx, id)
	var children []session.ID
	if err == nil {
		children, err = e.cfg.Ledger.Children(ctx, id)
	}
	for _, child := range children {
		if err == nil {
			err = e.wake(ctx, child, Wake{Kind: WakeClose})
		}
	}
	if err == nil {
		err = e.agent.ForgetSession(ctx, string(id))
	}
	return err
}

// topology is servers without their inline credentials (Env and Headers),
// which the session's secrets keep: what its log holds.
func topology(servers []session.MCPServer) []session.MCPServer {
	if servers == nil {
		return nil
	}
	out := make([]session.MCPServer, len(servers))
	for i, m := range servers {
		m.Env, m.Headers = nil, nil
		out[i] = m
	}
	return out
}

// CreateSession creates a session: a child of req.Parent when it is set,
// which must run in this process. Its MCP servers' credentials go to the
// secret storage. It fails with session.ErrInvalid for state JSON cannot
// hold, with session.ErrExists for an id that is taken, and with an
// *OwnerError for a parent another process owns.
func (e *Engine) CreateSession(ctx context.Context, req CreateSession) (session.ID, error) {
	if err := checkState(req.State); err != nil {
		return "", err
	}
	id := cmp.Or(req.SessionID, session.ID(uuid.NewString()))
	rec := ledger.Session{ID: id, Root: id, Parent: req.Parent}
	if req.Parent != "" {
		parent, err := e.cfg.Ledger.Session(ctx, req.Parent)
		if err == nil && parent.Owner != e.cfg.Addr {
			err = &OwnerError{ID: req.Parent, Owner: parent.Owner}
		}
		if err != nil {
			return "", err
		}
		rec.Root = parent.Root
	}
	ident := Identity{Specialist: req.Specialist, Parent: req.Parent, Mounts: req.Mounts}
	if err := e.create(ctx, rec, newState(id, ident, topology(req.MCPServers), req.State)); err != nil {
		return "", err
	}
	if err := e.cfg.Secrets.Put(ctx, id, session.Secrets{MCP: req.MCPServers}); err != nil {
		return "", err
	}
	return id, nil
}

// Prompt delivers a prompt to the session. While a turn runs or is parked
// it steers it; it does not cancel the model call in flight. Its
// credentials and its MCP servers' go to the secret storage.
func (e *Engine) Prompt(ctx context.Context, id session.ID, p Prompt) error {
	sec := session.Secrets{Auth: p.Auth, MCP: p.MCPServers}
	p.MCPServers, p.Auth = topology(p.MCPServers), p.Auth.WithoutSecrets()
	return e.send(ctx, id, &sec, p.State, Wake{Kind: WakePrompt, Prompt: p})
}

// Resume answers the session's parked call.
func (e *Engine) Resume(ctx context.Context, id session.ID, r Resume) error {
	sec := session.Secrets{Auth: r.Auth}
	r.Auth = r.Auth.WithoutSecrets()
	return e.send(ctx, id, &sec, r.State, Wake{Kind: WakeResume, Resume: r})
}

// Cancel aborts the session's turn and stops its jobs. The session stays
// open.
func (e *Engine) Cancel(ctx context.Context, id session.ID) error {
	return e.send(ctx, id, nil, nil, Wake{Kind: WakeCancel})
}

// send delivers w, in the trace of ctx, to session id. sec goes to the
// secret storage, where the session's jobs read it too; w holds none of
// it. It fails with session.ErrInvalid for state JSON cannot hold, with
// session.ErrNotFound, and with an *OwnerError.
func (e *Engine) send(ctx context.Context, id session.ID, sec *session.Secrets, state map[string]any, w Wake) error {
	if err := checkState(state); err != nil {
		return err
	}
	s, err := e.open(ctx, id, true)
	if err != nil {
		return err
	}
	if sec != nil {
		if err := e.cfg.Secrets.Put(ctx, id, *sec); err != nil {
			return err
		}
	}
	w.Trace = telemetry.Inject(ctx)
	return s.deliver(ctx, w)
}

// Close destroys the session: it ends, closes its jobs, forgets the
// messages it saved and deletes its credentials. Its log stays until
// Delete. Closing a closed session is not an error. It fails with
// session.ErrNotFound, and with an *OwnerError.
func (e *Engine) Close(ctx context.Context, id session.ID) error {
	s, err := e.own(ctx, id)
	if err != nil {
		return err
	}
	return s.deliver(ctx, Wake{Kind: WakeClose, Trace: telemetry.Inject(ctx)})
}

// Status is the session's status: running, complete or failed. A child
// waiting on its user stays running. It reads the session as it is,
// wherever it runs.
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

// Head is the Seq of the session's last entry. Pass it to Subscribe to
// tail from now. It reads the session as it is.
func (e *Engine) Head(ctx context.Context, id session.ID) (session.Seq, error) {
	s, err := e.open(ctx, id, false)
	if err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tail, nil
}
