// Package engine is Tacklr's durable runtime. It runs each session as a
// goroutine over the session's log in the ledger: every nondeterministic
// step the session takes (a model request, a tool call, a job, a wake it
// takes from its mailbox) is an entry, with the durable events it made and
// the checkpoint rows it changed, appended in one write. A session that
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
// token. Engine is the process's session.Client.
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
	// specialist on it.
	Agent tacklr.AgentOptions
	// Ledger keeps the sessions' logs. It is required.
	Ledger ledger.Store
	// Secrets keeps each session's credentials. It is required.
	Secrets session.SecretStorage
	// Addr is this process's stable address: the owner the ledger records
	// for the sessions it runs, which Recover takes back after a restart.
	// It is required.
	Addr string
	// Jobs are the named jobs a session can start.
	Jobs map[string]session.JobHandler
	// MaxToolCalls bounds how many tool calls of one reply run at once
	// (default 32).
	MaxToolCalls int
	// MaxChildren bounds a session's running children (default 1000).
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

// Engine runs sessions in this process. It implements session.Client.
type Engine struct {
	cfg  Config
	ctx  context.Context
	stop context.CancelFunc
	live *session.Live
	wg   sync.WaitGroup

	mu       sync.Mutex
	sessions map[session.ID]*sess
}

var _ session.Client = (*Engine)(nil)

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
	return &Engine{cfg: cfg, ctx: ctx, stop: stop, live: session.NewLive(), sessions: map[session.ID]*sess{}}, nil
}

func positive[T int | time.Duration](v, def T) T {
	if v <= 0 {
		return def
	}
	return v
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

// Delete erases every session of root's tree: their logs and checkpoints.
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
		s = &sess{e: e, id: id, appended: make(chan struct{})}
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
	if len(s.steps) > 0 || len(s.mail) > 0 || len(s.partial) > 0 || s.owes() {
		s.startLocked()
	}
	return s, nil
}

// open is own for a client: a closed session is not found.
func (e *Engine) open(ctx context.Context, id session.ID) (*sess, error) {
	s, err := e.own(ctx, id, 0)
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

// view is session id to read: the one this process runs, else as the
// ledger has it now, which takes nothing over. A closed session is not
// found.
func (e *Engine) view(ctx context.Context, id session.ID) (*sess, error) {
	e.mu.Lock()
	s, ok := e.sessions[id]
	e.mu.Unlock()
	if ok {
		s.mu.Lock()
		ok = s.owned
		s.mu.Unlock()
	}
	if !ok {
		s = &sess{e: e, id: id}
		s.mu.Lock()
		err := s.load(ctx)
		s.mu.Unlock()
		if err != nil {
			return nil, err
		}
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
func (e *Engine) create(ctx context.Context, rec ledger.Session, st *sessionState, wakes ...session.Wake) error {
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
func (e *Engine) startChild(root, id session.ID, ident session.Identity, task session.Wake) error {
	rec := ledger.Session{ID: id, Root: root, Identity: ident, Created: time.Now()}
	err := e.create(e.ctx, rec, newState(id, ident, nil, nil), task)
	if errors.Is(err, session.ErrExists) {
		_, err = e.own(e.ctx, id, 0)
	}
	return err
}

// wake delivers w to session id. A session that is gone is not an error.
func (e *Engine) wake(id session.ID, w session.Wake) error {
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
			err = e.wake(child, session.Wake{Kind: session.WakeClose})
		}
	}
	if err == nil {
		err = forgetMessages(e.ctx, e.cfg.Agent, id)
	}
	return err
}

// CreateSession implements session.Client.
func (e *Engine) CreateSession(ctx context.Context, req session.CreateSession) (session.ID, error) {
	if err := req.Validate(); err != nil {
		return "", err
	}
	state, err := encodeState(req.State)
	if err != nil {
		return "", err
	}
	id := cmp.Or(req.SessionID, session.ID(uuid.NewString()))
	rec := ledger.Session{ID: id, Root: id, Identity: session.Identity{
		Specialist: req.Specialist, Worker: req.Worker, Parent: req.Parent, Mounts: req.Mounts,
	}, Created: time.Now()}
	if req.Parent != "" {
		parent, err := e.cfg.Ledger.Session(ctx, req.Parent)
		if err != nil {
			return "", err
		}
		rec.Root = parent.Root
	}
	st := newState(id, rec.Identity, session.DurableMCPServers(req.MCPServers), state)
	if err := e.create(ctx, rec, st); err != nil {
		return "", err
	}
	return id, nil
}

// Prompt implements session.Client. The prompt's credentials go to the
// secret storage, where the session's jobs read them too; its wake in the
// log holds none.
func (e *Engine) Prompt(ctx context.Context, id session.ID, p session.Prompt) error {
	state, err := encodeState(p.State)
	if err != nil {
		return err
	}
	s, err := e.open(ctx, id)
	if err != nil {
		return err
	}
	if err := e.cfg.Secrets.Put(ctx, id, session.Secrets{Auth: p.Auth}); err != nil {
		return err
	}
	p.State, p.MCPServers, p.Auth = state, session.DurableMCPServers(p.MCPServers), p.Auth.WithoutSecrets()
	return s.deliver(session.Wake{Kind: session.WakePrompt, Prompt: p, Trace: telemetry.Inject(ctx)})
}

// Resume implements session.Client. The answer's credentials go to the
// secret storage; its wake in the log holds none.
func (e *Engine) Resume(ctx context.Context, id session.ID, r session.Resume) error {
	state, err := encodeState(r.State)
	if err != nil {
		return err
	}
	s, err := e.open(ctx, id)
	if err != nil {
		return err
	}
	if err := e.cfg.Secrets.Put(ctx, id, session.Secrets{Auth: r.Auth}); err != nil {
		return err
	}
	r.State, r.Auth = state, r.Auth.WithoutSecrets()
	return s.deliver(session.Wake{Kind: session.WakeResume, Resume: r, Trace: telemetry.Inject(ctx)})
}

// Cancel implements session.Client.
func (e *Engine) Cancel(ctx context.Context, id session.ID) error {
	s, err := e.open(ctx, id)
	if err != nil {
		return err
	}
	return s.deliver(session.Wake{Kind: session.WakeCancel, Trace: telemetry.Inject(ctx)})
}

// Close implements session.Client: the session ends, closes its jobs,
// forgets the messages it saved and deletes its credentials. Its log stays
// until Delete. Closing a closed session is not an error.
func (e *Engine) Close(ctx context.Context, id session.ID) error {
	s, err := e.own(ctx, id, 0)
	if err != nil {
		return err
	}
	return s.deliver(session.Wake{Kind: session.WakeClose, Trace: telemetry.Inject(ctx)})
}

// Status implements session.Client. It reads the session as it is, and
// takes nothing over.
func (e *Engine) Status(ctx context.Context, id session.ID) (session.Status, error) {
	s, err := e.view(ctx, id)
	if err != nil {
		return session.Status{ID: id, State: session.Unknown}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status, nil
}

// Jobs implements session.Client: the status of each child of the session
// that has not ended, in ID order.
func (e *Engine) Jobs(ctx context.Context, parent session.ID) ([]session.Status, error) {
	if _, err := e.view(ctx, parent); err != nil {
		return nil, err
	}
	ids, err := e.cfg.Ledger.Children(ctx, parent)
	if err != nil {
		return nil, err
	}
	out := make([]session.Status, 0, len(ids))
	var errs []error
	for _, id := range ids {
		s, err := e.view(ctx, id)
		if errors.Is(err, session.ErrNotFound) {
			continue
		}
		if err != nil {
			errs = append(errs, err)
			continue
		}
		s.mu.Lock()
		st, ended := s.status, s.end != nil
		s.mu.Unlock()
		if !ended {
			out = append(out, st)
		}
	}
	return out, errors.Join(errs...)
}

// Head implements session.Client: the Seq of the session's last event.
func (e *Engine) Head(ctx context.Context, id session.ID) (session.Seq, error) {
	if _, err := e.view(ctx, id); err != nil {
		return 0, err
	}
	last, err := e.cfg.Ledger.Last(ctx, id, kindEvent)
	return last.Seq, err
}

// Subscribe implements session.Client: the session's events after after,
// then each new one as it is logged, with the model's deltas live between
// them.
func (e *Engine) Subscribe(ctx context.Context, id session.ID, after session.Seq) (session.Subscription, error) {
	s, err := e.open(ctx, id)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	live := e.live.Subscribe(ctx, id)
	logged := make(chan session.Event)
	sub := &subscription{cancel: cancel}
	go func() {
		defer close(logged)
		sub.fail(s.follow(ctx, after, logged))
	}()
	sub.events = session.Merge(ctx, logged, live)
	return sub, nil
}

// follow sends the session's events after after to out as they are logged,
// until ctx ends. It takes them from the session's recent events, and reads
// the log only for those it no longer keeps.
func (s *sess) follow(ctx context.Context, after session.Seq, out chan<- session.Event) error {
	for {
		s.mu.Lock()
		tail, appended, from := s.tail, s.appended, s.recentFrom
		recent := s.recent[:len(s.recent):len(s.recent)]
		s.mu.Unlock()
		i, _ := slices.BinarySearchFunc(recent, after+1, func(en ledger.Entry, seq session.Seq) int { return cmp.Compare(en.Seq, seq) })
		entries := recent[i:]
		if after+1 < from {
			var err error
			if entries, err = s.e.cfg.Ledger.Read(ctx, s.id, after+1, tail, kindEvent); err != nil {
				return cmp.Or(ctx.Err(), err)
			}
		}
		for _, en := range entries {
			var ev session.Event
			if err := json.Unmarshal(en.Value, &ev); err != nil {
				return fmt.Errorf("session %s event %d: %w", s.id, en.Seq, err)
			}
			select {
			case out <- ev:
			case <-ctx.Done():
				return nil
			}
		}
		after = max(after, tail)
		select {
		case <-appended:
		case <-ctx.Done():
			return nil
		}
	}
}

// subscription is one subscriber's events.
type subscription struct {
	events <-chan session.Event
	cancel context.CancelFunc
	mu     sync.Mutex
	err    error
}

func (s *subscription) Events() <-chan session.Event { return s.events }

func (s *subscription) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func (s *subscription) Close() error {
	s.cancel()
	return nil
}

func (s *subscription) fail(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}
