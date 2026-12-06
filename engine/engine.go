// Package engine is Tacklr's durable runtime. It runs each session as a
// goroutine over the session's log in the ledger: every nondeterministic
// step the session takes (a model request, a tool call, a job, the wakes
// it takes from its mailbox) is an entry, with the durable events it made,
// the State rows it changed and the session's state after it, appended in
// one write with what the step writes to other sessions: the jobs it
// starts, and the wakes it sends them or its parent. A session that stopped, in a crash or a shutdown, goes on
// from the state at its log's tail: nothing is run again but the step that
// had no entry yet, and a fork from an entry starts from the state there.
//
// A session runs only while it has work: when it would wait for a wake,
// its goroutine ends; the next wake starts it again. A job runs as a child
// session, with its own log, and its end is a wake to its parent. A step's
// writes to the agent's brain are data in its entry, carried out once the
// entry is logged. Events go to subscribers from the log, and the model's
// deltas only to the subscribers that listen as they stream.
//
// One process owns a session: the one that created it, by its stable
// address, which the ledger records; a session's tree is all one
// process's, which alone appends to its logs, and Recover takes its
// sessions back after a restart. A session's
// credentials are sealed (Config.Sealer) in its ledger record, written
// with the create or the wake that brought them. Engine is the API hosts
// drive sessions with.
package engine

import (
	"cmp"
	"context"
	"encoding/json"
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
	// Sealer seals each session's credentials, which the ledger keeps
	// sealed with the session. It is required.
	Sealer session.Sealer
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
// (tacklr.NewAgent). It fails without cfg.Ledger, cfg.Sealer or
// cfg.Addr, and with the agent's error. Call Recover once it can serve,
// and Shutdown when the process stops.
func New(ctx context.Context, cfg Config) (*Engine, error) {
	switch {
	case cfg.Ledger == nil:
		return nil, errors.New("engine: Config.Ledger is required")
	case cfg.Sealer == nil:
		return nil, errors.New("engine: Config.Sealer is required")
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
// a step it did not log, brain writes it did not carry out) runs again
// from the state at its log's tail. It returns the sessions it could not read.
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
	if s.closed() {
		return nil, fmt.Errorf("%w: session %s is closed", session.ErrNotFound, id)
	}
	return s, nil
}

// lock locks the sessions of ids, sorted, that this process keeps, with
// s, which the caller holds: all of them in ID order, so steps that write
// to each other's sessions never wait on each other, s unlocked while it
// waits. A session of ids that is not in memory is kept as one not read
// yet, so a read of it (own) waits for the write. It returns the sessions
// of ids, in order.
func (e *Engine) lock(s *sess, ids []session.ID) []*sess {
	if len(ids) == 0 {
		return nil
	}
	targets := make([]*sess, len(ids))
	e.mu.Lock()
	for i, id := range ids {
		if targets[i] = e.sessions[id]; targets[i] == nil {
			targets[i] = &sess{e: e, id: id}
			e.sessions[id] = targets[i]
		}
	}
	e.mu.Unlock()
	all := append([]*sess{s}, targets...)
	slices.SortFunc(all, func(a, b *sess) int { return cmp.Compare(a.id, b.id) })
	s.mu.Unlock()
	for _, t := range all {
		t.mu.Lock()
	}
	return targets
}

// drop forgets s in memory: the next own reads it again.
func (e *Engine) drop(s *sess) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.sessions[s.id] == s {
		delete(e.sessions, s.id)
	}
}

// newSession is the write that creates rec, owned by this process, with
// its first state, its secrets sealed, and its first wakes. It fails with
// the Sealer's error.
func (e *Engine) newSession(ctx context.Context, rec ledger.Session, st *sessionState, sec session.Secrets, wakes ...Wake) (ledger.Write, error) {
	rec.Created, rec.Owner = time.Now(), e.cfg.Addr
	if len(sec.Auth.Bindings) > 0 || sec.MCP != nil {
		sealed, err := sec.Seal(ctx, e.cfg.Sealer, rec.ID)
		if err != nil {
			return ledger.Write{}, err
		}
		rec.Secrets = sealed
	}
	state := session.RowChange{Row: session.Row{Kind: rowEngine, Value: encode(st)}}
	w := ledger.Write{Session: rec, Create: true, Entries: []ledger.Entry{{Kind: kindStep, Changes: []session.RowChange{state}}}}
	for _, wake := range wakes {
		w.Entries = append(w.Entries, wakeEntry(wake))
	}
	for i := range w.Entries {
		w.Entries[i].At = rec.Created
	}
	return w, nil
}

// check fails with tacklr.ErrInvalid for a request a session cannot run:
// host state JSON cannot hold, an MCP server that is not valid, or a
// specialist the agent does not have.
func (e *Engine) check(specialist string, servers []session.MCPServer, state map[string]any) error {
	for key, value := range state {
		if key == "" {
			return fmt.Errorf("%w: session state key must not be empty", tacklr.ErrInvalid)
		}
		if _, err := json.Marshal(value); err != nil {
			return fmt.Errorf("%w: session state %q: %w", tacklr.ErrInvalid, key, err)
		}
	}
	return e.agent.Check(specialist, servers)
}

// CreateSession creates a session: a child of req.Parent when it is set,
// which must run in this process. Its MCP servers, with their
// credentials, are sealed with it. It fails with tacklr.ErrInvalid for a
// request it cannot run (check), with session.ErrExists for an id that
// is taken, with the Sealer's error, and with an *OwnerError for a parent
// another process owns.
func (e *Engine) CreateSession(ctx context.Context, req CreateSession) (session.ID, error) {
	if err := e.check(req.Specialist, req.MCPServers, req.State); err != nil {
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
	st := newState(id, ident, req.State)
	st.AutoApprove = req.AutoApprove
	w, err := e.newSession(ctx, rec, st, session.Secrets{MCP: req.MCPServers})
	if err == nil {
		_, err = e.cfg.Ledger.Append(ctx, w)
	}
	if err != nil {
		return "", err
	}
	return id, nil
}

// Prompt delivers a prompt to the session. While a turn runs or is parked
// it steers it; it does not cancel the model call in flight. Its
// credentials and its MCP servers are sealed with the session in the
// same write, and its MCP servers apply from the session's next step.
func (e *Engine) Prompt(ctx context.Context, id session.ID, p Prompt) error {
	sec := session.Secrets{Auth: p.Auth, MCP: p.MCPServers}
	if err := e.check("", p.MCPServers, p.State); err != nil {
		return err
	}
	p.MCPServers, p.Auth = nil, p.Auth.WithoutSecrets()
	return e.send(ctx, id, sec, Wake{Kind: WakePrompt, Prompt: p})
}

// Resume gives the session the user's answer to the ask of a call of its
// turn, and credentials. It fails with tacklr.ErrInvalid for an answer to
// no call that waits on its user, or one that does not answer its ask
// (tacklr.Round.Asked).
func (e *Engine) Resume(ctx context.Context, id session.ID, r Resume) error {
	sec := session.Secrets{Auth: r.Auth}
	if err := e.check("", nil, r.State); err != nil {
		return err
	}
	r.Auth = r.Auth.WithoutSecrets()
	return e.send(ctx, id, sec, Wake{Kind: WakeResume, Resume: r})
}

// Cancel aborts the session's turn and stops its jobs. The session stays
// open.
func (e *Engine) Cancel(ctx context.Context, id session.ID) error {
	return e.send(ctx, id, session.Secrets{}, Wake{Kind: WakeCancel})
}

// send delivers w, in the trace of ctx, to session id, with the
// credentials sec, which w holds none of. It fails with
// session.ErrNotFound, with an *OwnerError, and with the Sealer's error.
func (e *Engine) send(ctx context.Context, id session.ID, sec session.Secrets, w Wake) error {
	s, err := e.open(ctx, id, true)
	if err != nil {
		return err
	}
	w.Trace = telemetry.Inject(ctx)
	return s.deliver(ctx, w, sec)
}

// Close destroys the session: it ends, closes its jobs, forgets the
// messages it saved and clears its credentials. Its log stays until
// Delete. Closing a closed session is not an error. It fails with
// session.ErrNotFound, and with an *OwnerError.
func (e *Engine) Close(ctx context.Context, id session.ID) error {
	s, err := e.own(ctx, id)
	if err != nil {
		return err
	}
	return s.deliver(ctx, Wake{Kind: WakeClose, Trace: telemetry.Inject(ctx)}, session.Secrets{})
}

// Status is the session's status: running, complete or failed, with the
// asks its turn waits on, and the credentials it waits for. A session
// waiting on its user stays running. It reads the session as it is,
// wherever it runs.
func (e *Engine) Status(ctx context.Context, id session.ID) (Status, error) {
	s, err := e.open(ctx, id, false)
	if err != nil {
		return Status{ID: id, State: Unknown}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.status(), nil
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
	return s.state.jobs(), nil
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
