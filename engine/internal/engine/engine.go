// Package engine is Tacklr's durable runtime. It runs each session as a
// goroutine over the session's log in the ledger: every nondeterministic
// step the session takes (a model request, a tool call, a side effect,
// a job's end, the wakes it takes from its mailbox) is an entry, with the
// durable events it made, the State rows it changed and the session's
// state after it, appended in one write with what the step writes to
// other sessions: the specialists it starts, and the wakes it sends them
// or its parent. A session that stopped, in a crash or a shutdown, goes on
// from the state at its log's tail: nothing is run again but the step that
// had no entry yet.
//
// A session runs only while it has work: when it would wait for a wake,
// its goroutine ends and, once no subscriber or job keeps it, it leaves
// memory; the next wake reads it again and starts it. A job a call queued
// runs in a goroutine of the session's, and a specialist as a child
// session, with its own log; the end of either is a wake to the session.
// What a session does is in its log as events its subscribers get: its
// turns' output, and its lifecycle (cancelled, renewed, a job delivered,
// closed, ended). A step's
// writes to the agent's brain are data in its entry, carried out once the
// entry is logged. Events go to subscribers from the log, and the model's
// deltas only to the subscribers that listen as they stream.
//
// One process owns a session: the one that created it, by its stable
// address, which the ledger records; a session's tree is all one
// process's, which alone appends to its logs, and Recover takes back its
// sessions that have not ended after a restart. The engine never stores a credential:
// the agent host's credentials host hook gives its users' tokens, by the
// root of a session's tree, to what the engine connects with them (an MCP
// server, a sandbox folder), and a session whose credentials lapsed
// waits, in its log, until the host renews them (Renewed). Engine is the
// API hosts drive sessions with.
package engine

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/engine/internal/sandbox"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/internal/wire/hostapi"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"

	"github.com/ryanaldo34/tacklr/engine/internal/brain"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/bus"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/telemetry"
	"github.com/ryanaldo34/tacklr/session"
)

// Config is what every session of the process runs with. It is
// infrastructure only: what sessions run comes from the agent host
// registered with Registry.
type Config struct {
	// Ledger keeps the sessions' logs. It is required.
	Ledger ledger.Store
	// Registry is where agent hosts register (registry.Server, which the
	// host serves). Every session runs an agent of the active
	// registration, on the models, brain, sandbox and MCP servers its
	// manifest and secrets configure, and its tools in its agent host;
	// its steps wait for a registration while there is none. It is
	// required.
	Registry *registry.Server
	// Addr is this process's stable address: the owner the ledger records
	// for the sessions it creates, which Recover takes back after a
	// restart. It is required.
	Addr string
	// Backoff is how long a session's run, or a job, the ledger, a brain
	// write, its agent host or the bus stopped waits before it runs again
	// from its log; it doubles after each further failure, up to 30
	// seconds. Zero waits a second.
	Backoff time.Duration
	// Bus, when set, is the event bus every logged event of the
	// process's sessions is published on, at least once and in each
	// session's order, keyed by the root of its tree, and the queue
	// commands' rejections (Reject). The ledger is the outbox: it records
	// how far each session's events are published, so publishing goes on
	// from there after a restart.
	Bus bus.Publisher
}

// ErrUnavailable is a request the engine cannot take while no agent host
// is registered.
var ErrUnavailable = errors.New("engine: no agent host is registered")

// maxToolCalls bounds how many tool calls of one reply run at once.
const maxToolCalls = 32

// OwnerError is an operation on a session another process owns: Owner is
// its address. The host routes the operation to that process.
type OwnerError struct {
	ID    session.ID
	Owner string
}

func (e *OwnerError) Error() string {
	return fmt.Sprintf("engine: session %s is owned by %s", e.ID, e.Owner)
}

// PromptError is a prompt whose Number is past the next prompt of
// session ID, which took Took prompts: the caller missed one, and sends
// again from Took+1.
type PromptError struct {
	ID     session.ID
	Number int
	Took   int
}

func (e *PromptError) Error() string {
	return fmt.Sprintf("engine: prompt %d of session %s is not its next: it took %d", e.Number, e.ID, e.Took)
}

// Engine runs sessions in this process: it is how a host creates
// sessions, delivers them work (Prompt, Resume, Interrupt, Close) and reads
// them (Status, Jobs, Head, Subscribe).
type Engine struct {
	cfg  Config
	live *live
	// creds is the users' credentials the engine connects with: its
	// agent host's credentials hook.
	creds sandbox.Credentials
	ctx   context.Context
	stop  context.CancelFunc
	wg    sync.WaitGroup

	mu       sync.Mutex
	sessions map[session.ID]*sess
}

// New returns an engine for cfg. Call Recover once it can serve, and
// Shutdown when the process stops.
func New(cfg Config) *Engine {
	run, stop := context.WithCancel(context.Background())
	creds := hostCredentials{Registry: cfg.Registry}
	return &Engine{cfg: cfg, live: newLive(cfg.Registry, creds), creds: creds, ctx: run, stop: stop, sessions: map[session.ID]*sess{}}
}

// Recover takes back the sessions the ledger records this process as the
// owner of that have not ended, after a restart: each one with work (wakes
// it did not take, a step it did not log, brain writes it did not carry
// out) runs again from the state at its log's tail; the others stay in
// the ledger until a wake. With a bus, it takes back the sessions, ended
// or not, whose events the bus does not have, and publishes them. A
// session it cannot take back is logged, and the others go on: the next
// wake of that session reads it again. It fails only when the ledger
// cannot list the sessions to take back.
func (e *Engine) Recover(ctx context.Context) error {
	ids, err := e.cfg.Ledger.Owned(ctx, e.cfg.Addr)
	if err != nil {
		return err
	}
	if e.cfg.Bus != nil {
		behind, err := e.cfg.Ledger.Unpublished(ctx, e.cfg.Addr)
		if err != nil {
			return err
		}
		ids = slices.Compact(slices.Sorted(slices.Values(append(ids, behind...))))
	}
	for _, id := range ids {
		s, err := e.own(ctx, id)
		if err != nil {
			slog.ErrorContext(ctx, "the engine could not take back a session; it is read again at its next wake", "area", telemetry.AreaRuntime, "session", id, "error", err)
			continue
		}
		s.evict()
		s.mu.Unlock()
	}
	return nil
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

// Delete erases every session of root's tree: their logs and States. Its
// sessions in memory stop their jobs, their subscriptions end with
// ledger.ErrNotFound, and they are forgotten; one that runs stops at its
// next append. Close a session before you delete it. Deleting a tree that
// is gone is not an error. It fails with fault.ErrInvalid for a session
// that is not its tree's root, and with an *OwnerError for a tree another
// process owns.
func (e *Engine) Delete(ctx context.Context, root session.ID) error {
	rec, err := e.cfg.Ledger.Session(ctx, root)
	switch {
	case errors.Is(err, ledger.ErrNotFound):
		return nil
	case err != nil:
		return err
	case rec.Root != root:
		return fmt.Errorf("%w: session %s is not the root of its tree: delete its root %s", fault.ErrInvalid, root, rec.Root)
	case rec.Owner != e.cfg.Addr:
		return &OwnerError{ID: root, Owner: rec.Owner}
	}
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
			s.stopJobs()
			s.endSubscribers(fmt.Errorf("%w: session %s was deleted", ledger.ErrNotFound, s.id))
			s.evict()
		}
		s.mu.Unlock()
	}
	return nil
}

// own is session id, which this process runs, with its mu held: read
// from the ledger when it is not in memory, and started when it has work.
// It fails with ledger.ErrNotFound, and with an *OwnerError for a
// session another process owns: the one place an operation finds its
// owner elsewhere.
func (e *Engine) own(ctx context.Context, id session.ID) (*sess, error) {
	s := e.await(id)
	e.locked(s)
	if s.owned {
		return s, nil
	}
	err := s.load(ctx)
	if err == nil && s.rec.Owner != e.cfg.Addr {
		err = &OwnerError{ID: id, Owner: s.rec.Owner}
	}
	if err != nil {
		e.drop(s)
		s.mu.Unlock()
		return nil, err
	}
	s.owned = true
	if s.busy() {
		s.startLocked()
	}
	s.stream.Lock()
	s.outboxLocked()
	s.stream.Unlock()
	return s, nil
}

// client is session id for a client (own), with its mu held. A closed
// session is not found.
func (e *Engine) client(ctx context.Context, id session.ID) (*sess, error) {
	s, err := e.own(ctx, id)
	if err != nil {
		return nil, err
	}
	if s.state.closed() {
		s.evict()
		s.mu.Unlock()
		return nil, fmt.Errorf("%w: session %s is closed", ledger.ErrNotFound, id)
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
	for i, id := range ids {
		targets[i] = e.await(id)
	}
	all := append([]*sess{s}, targets...)
	slices.SortFunc(all, func(a, b *sess) int { return cmp.Compare(a.id, b.id) })
	s.mu.Unlock()
	for _, t := range all {
		if t == s {
			s.mu.Lock()
		} else {
			e.locked(t)
		}
	}
	return targets
}

// await is session id in memory, one not read yet when it is not there,
// which stays in memory until the caller locked it (locked). The caller
// locks it next.
func (e *Engine) await(id session.ID) *sess {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := e.sessions[id]
	if s == nil {
		s = &sess{e: e, id: id}
		e.sessions[id] = s
	}
	s.waiters++
	return s
}

// locked locks s, which await gave the caller.
func (e *Engine) locked(s *sess) {
	s.mu.Lock()
	e.mu.Lock()
	s.waiters--
	e.mu.Unlock()
}

// drop forgets s in memory, with its mu held: the next own reads it
// again. A session a caller of await waits to lock stays in memory, not
// owned, for it to read again.
func (e *Engine) drop(s *sess) {
	s.owned = false
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.sessions[s.id] == s && s.waiters == 0 {
		delete(e.sessions, s.id)
	}
}

// newSession is the write that creates session id as rec, owned by this
// process, with its first state and State rows, and its first wakes.
func (e *Engine) newSession(id session.ID, rec ledger.Session, st *sessionState, rows []ledger.RowChange, wakes ...wake) ledger.Write {
	rec.Created, rec.Owner = time.Now(), e.cfg.Addr
	state := ledger.RowChange{Row: ledger.Row{Kind: rowEngine, Value: encode(st)}}
	w := ledger.Write{ID: id, Create: &rec, Entries: []ledger.Entry{{Kind: kindStep, Changes: append(rows, state)}}}
	for _, wk := range wakes {
		w.Entries = append(w.Entries, wakeEntry(wk))
	}
	for i := range w.Entries {
		w.Entries[i].At = rec.Created
	}
	return w
}

// check fails with fault.ErrInvalid for a request a session cannot run:
// host state JSON cannot hold, or an MCP server that is not valid or
// shares a name.
func check(servers []session.MCPServer, state map[string]any) error {
	for key, value := range state {
		if key == "" {
			return fmt.Errorf("%w: session state key must not be empty", fault.ErrInvalid)
		}
		if _, err := json.Marshal(value); err != nil {
			return fmt.Errorf("%w: session state %q: %w", fault.ErrInvalid, key, err)
		}
	}
	return checkMCP(servers)
}

// CreateSession creates a session of req.Agent, of the active
// registration's agent host (its default agent when empty), running
// req.Specialist when it is set: a child of req.Parent when it is set,
// which must run in this process. It fails with ErrUnavailable while no
// agent host is registered, with fault.ErrNotFound for an agent or a
// specialist its agent host does not have, with fault.ErrInvalid for a
// request it cannot run (check), with ledger.ErrExists for an id that is
// taken, and with an *OwnerError for a parent another process owns.
func (e *Engine) CreateSession(ctx context.Context, req session.Create) (session.ID, error) {
	if err := check(req.MCPServers, req.State); err != nil {
		return "", err
	}
	reg := e.cfg.Registry.Active()
	if reg == nil {
		return "", ErrUnavailable
	}
	agent, _, err := reg.Manifest.Session(req.Agent, req.Specialist)
	if err != nil {
		return "", fmt.Errorf("%w: %w", fault.ErrNotFound, err)
	}
	id := cmp.Or(req.ID, session.ID(uuid.NewString()))
	rec := ledger.Session{Root: id, Parent: req.Parent}
	if req.Parent != "" {
		parent, err := e.own(ctx, req.Parent)
		if err != nil {
			return "", err
		}
		rec.Root = parent.rec.Root
		parent.evict()
		parent.mu.Unlock()
	}
	ident := identity{Agent: agent.Name, Specialist: req.Specialist, Parent: req.Parent, Mounts: applyAuth(session.AuthContext{Bindings: req.Mounts}, agent.Mounts)}
	st := newState(id, ident, req.State)
	st.AutoApprove, st.MCP = req.AutoApprove, req.MCPServers
	req.ID = id
	created := []ledger.RowChange{{Row: ledger.Row{Kind: rowCreate, Value: encode(req)}}}
	if _, err := e.cfg.Ledger.Append(ctx, e.newSession(id, rec, st, created)); err != nil {
		return "", err
	}
	return id, nil
}

// Prompt delivers a prompt to the session. It starts a turn, or resumes
// one the user interrupted, steered by it. While a turn runs, is parked,
// or waits for credentials, it steers it: queued, the turn takes it at
// its next model request and a waiting turn waits on; with
// Prompt.Interrupt, at once (Interrupt). Its MCP servers apply from the
// session's next step. A session that waits for credentials and takes it
// queued runs the step that lapsed again. A command, when set, names the
// prompt for good: the session takes a prompt, resume or interrupt of a
// command it took as delivered again, and does nothing.
func (e *Engine) Prompt(ctx context.Context, id session.ID, command string, p session.Prompt) error {
	if err := check(p.MCPServers, p.State); err != nil {
		return err
	}
	return e.send(ctx, id, wake{Kind: wakePrompt, Command: command, Prompt: p})
}

// Resume gives the session the user's answer to the ask of a call of its
// turn, its mounts and state. A session that waits for credentials runs
// the step that lapsed again. It fails with fault.ErrInvalid for an
// answer to no call that waits on its user, or one that does not answer
// its ask (round.asked). A command names it as it does a prompt.
func (e *Engine) Resume(ctx context.Context, id session.ID, command string, r session.Resume) error {
	if err := check(nil, r.State); err != nil {
		return err
	}
	return e.send(ctx, id, wake{Kind: wakeResume, Command: command, Resume: r})
}

// Renewed tells the tree of session id that the host's Credentials hold
// new tokens for the credentials names (Status.Expired names the ones it
// waits for): it goes to the tree's root, which sends it down the tree,
// and every step and job of the tree that waits for one of them runs
// again, from where it stopped. A session that waits for none ignores it.
// It fails with fault.ErrInvalid without a name, with
// ledger.ErrNotFound and with an *OwnerError.
func (e *Engine) Renewed(ctx context.Context, id session.ID, names ...string) error {
	if len(names) == 0 {
		return fmt.Errorf("%w: Renewed needs the names of the credentials renewed", fault.ErrInvalid)
	}
	s, err := e.client(ctx, id)
	if err != nil {
		return err
	}
	root := s.rec.Root
	s.mu.Unlock()
	return e.send(ctx, root, wake{Kind: wakeRenewed, Renewed: names})
}

// Interrupt interrupts the session's turn: the step that runs stops at
// once, its model request with it, and each tool call in flight or not
// run yet ends with an interrupted result the model sees (side effects
// that ended keep their records). With i.Cancel the turn ends as
// cancelled, in any phase; else a running turn parks as interrupted
// (Status.Interrupted), and the next Prompt resumes it. i.StopJobs stops
// the session's jobs and specialists. The session stays open. A command
// names it as it does a prompt. It fails as Prompt does.
func (e *Engine) Interrupt(ctx context.Context, id session.ID, command string, i session.Interrupt) error {
	return e.send(ctx, id, wake{Kind: wakeInterrupt, Command: command, Interrupt: i})
}

// send delivers w, in the trace of ctx, to session id. It fails with
// ledger.ErrNotFound and with an *OwnerError.
func (e *Engine) send(ctx context.Context, id session.ID, w wake) error {
	s, err := e.client(ctx, id)
	if err != nil {
		return err
	}
	defer s.mu.Unlock()
	w.Trace = telemetry.Inject(ctx)
	return s.deliver(ctx, w)
}

// Close destroys the session at once: its running turn is interrupted
// and ends, and the session ends, stops its jobs, closes its specialists
// and forgets the messages it saved. Its log stays until
// Delete. Closing a closed session is not an error. It fails with
// ledger.ErrNotFound, and with an *OwnerError.
func (e *Engine) Close(ctx context.Context, id session.ID) error {
	s, err := e.own(ctx, id)
	if err != nil {
		return err
	}
	defer s.mu.Unlock()
	return s.deliver(ctx, wake{Kind: wakeClose, Trace: telemetry.Inject(ctx)})
}

// Status is the session's status: running, complete or failed, with the
// asks its turn waits on, and the credentials it and its jobs wait for. A
// session waiting on its user stays running. It reads the session's state
// as the ledger has it now, wherever it runs. It fails with
// ledger.ErrNotFound, also for a closed session, and with a decode error
// for a log the engine did not write.
func (e *Engine) Status(ctx context.Context, id session.ID) (session.Status, error) {
	st, err := e.state(ctx, id)
	if err != nil {
		return session.Status{}, err
	}
	return st.status(), nil
}

// Jobs is the session's running jobs and specialists, in start order:
// the ones it may cancel. A specialist waiting on its
// user still runs; read its status with Status. A child a host created
// with a Parent is not one of them. It fails as Status does.
func (e *Engine) Jobs(ctx context.Context, id session.ID) ([]hostapi.Job, error) {
	st, err := e.state(ctx, id)
	if err != nil {
		return nil, err
	}
	return st.jobs(), nil
}

// state is session id's state as the ledger has it now: its engine row
// alone (readState). A session closed, or delivered a close it did not take yet, is
// not found.
func (e *Engine) state(ctx context.Context, id session.ID) (*sessionState, error) {
	rows, err := e.cfg.Ledger.State(ctx, id, math.MaxInt64, rowEngine)
	if err != nil {
		return nil, err
	}
	var raw json.RawMessage
	for _, row := range rows {
		raw = row.Value
	}
	st, err := readState(ctx, e.cfg.Ledger, id, raw, math.MaxInt64)
	if err != nil {
		return nil, err
	}
	if st.closed() {
		return nil, fmt.Errorf("%w: session %s is closed", ledger.ErrNotFound, id)
	}
	return st, nil
}

// Head is the Seq of the session's last entry. Pass it to Subscribe to
// tail from now. It reads the session as the ledger has it now. It fails
// with ledger.ErrNotFound.
func (e *Engine) Head(ctx context.Context, id session.ID) (session.Seq, error) {
	rec, err := e.cfg.Ledger.Session(ctx, id)
	return rec.Tail, err
}

// Created is the request that created session id, as the ledger has it:
// none for a specialist a call started. It fails with
// ledger.ErrNotFound.
func (e *Engine) Created(ctx context.Context, id session.ID) (session.Create, error) {
	rows, err := e.cfg.Ledger.State(ctx, id, math.MaxInt64, rowCreate)
	var req session.Create
	for _, row := range rows {
		err = decode(id, "row "+row.Kind, row.Value, &req)
	}
	return req, err
}

// Root is the root of the tree of session id, as the ledger has it now.
// It fails with ledger.ErrNotFound.
func (e *Engine) Root(ctx context.Context, id session.ID) (session.ID, error) {
	rec, err := e.cfg.Ledger.Session(ctx, id)
	return rec.Root, err
}

// Events is a page of the session's logged events after after, as the
// ledger has them now: those of its entries through after+limit, at most
// recentEvents entries (limit zero or more: recentEvents). It fails with
// ledger.ErrNotFound, and with a decode error for a log the engine did
// not write.
func (e *Engine) Events(ctx context.Context, id session.ID, after session.Seq, limit int) (session.EventPage, error) {
	rec, err := e.cfg.Ledger.Session(ctx, id)
	if err != nil {
		return session.EventPage{}, err
	}
	if limit <= 0 || limit > recentEvents {
		limit = recentEvents
	}
	page := session.EventPage{Events: []session.Event{}, Through: max(after, min(rec.Tail, after+session.Seq(limit)))}
	page.More = page.Through < rec.Tail
	entries, err := e.cfg.Ledger.Read(ctx, id, after+1, page.Through, kindEvent)
	for _, en := range entries {
		ev, err := eventOf(id, en)
		if err != nil {
			return session.EventPage{}, err
		}
		page.Events = append(page.Events, ev)
	}
	return page, err
}

// Ingest puts f, a workspace file's record and its parts, in the brain of
// the active registration's agent host, in its knowledge namespace
// narrowed by f.Namespace (brain.Engine.PutFile). It returns the record.
// It fails with ErrUnavailable while no agent host is registered, with
// fault.ErrInvalid for an agent host with no knowledge, and with the
// brain's errors.
func (e *Engine) Ingest(ctx context.Context, f knowledge.File) (brain.Object, error) {
	reg := e.cfg.Registry.Active()
	if reg == nil {
		return brain.Object{}, ErrUnavailable
	}
	var ceiling knowledge.Namespace
	var principals []string
	if k := reg.Manifest.Knowledge; k != nil {
		ceiling, principals = k.Namespace, k.Principals
	}
	scope, err := brain.NewScope(ceiling, principals, "")
	if err != nil {
		return brain.Object{}, fmt.Errorf("%w: agent host %s has no knowledge: %w", fault.ErrInvalid, reg.Manifest.AgentHost.Name, err)
	}
	built, err := e.live.registered(ctx, reg)
	if err != nil {
		return brain.Object{}, err
	}
	return built.Brain.PutFile(ctx, scope, f)
}

// Authorize is what the authorize hook of the active registration's agent
// host decides of a, a request of the host API: allowed for an agent host
// with none. It fails with ErrUnavailable while no agent host is
// registered, and with the hook's error.
func (e *Engine) Authorize(ctx context.Context, a agenthost.Authorize) (agenthost.Decision, error) {
	reg := e.cfg.Registry.Active()
	if reg == nil {
		return agenthost.Decision{}, ErrUnavailable
	}
	return hostAuthorize(ctx, reg, a)
}
