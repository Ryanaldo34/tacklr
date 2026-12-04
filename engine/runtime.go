package engine

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// toolTimeoutMargin is what a call's step adds to its tool's own timeout:
// the step also builds or reads the harness around the call.
const toolTimeoutMargin = time.Minute

// run is one run of a session: it carries out each step the session's
// state asks for (turns), and feeds its result back.
//
// Every step is one entry in the session's log. A run first
// replays: each call returns its entry instead of acting, until the steps
// it started with ran out; from then on each call acts and appends its
// entry, with the durable events it made and the checkpoint rows it
// changed, in one append. A step that ran before the process stopped and
// has no entry runs again; a Tools step runs only the calls that have no
// entry of their own.
//
// A step that cannot go on (the ledger or the secret storage failed, or the
// log does not replay) stops the run: it records why in stopped and ends
// the goroutine the run's turns run on, which logs nothing more.
type run struct {
	e     *Engine
	s     *sess
	root  session.ID
	state *sessionState
	// again says the run suspended with wakes in the mailbox.
	again bool

	mu       sync.Mutex
	stopped  error
	stepStop context.CancelFunc

	steps   []step
	pos     int
	partial map[int]recordedCall
	// taken are the wakes taken since the last entry.
	taken []session.Seq
	// events are the durable events of the step that runs.
	events buffer
	// h is the session's harness, built for the bindings and MCP servers
	// that key names.
	h   *tacklr.Harness
	key [sha256.Size]byte
	// span is the turn's span when this run started it (a replay did not).
	span *telemetry.TurnSpan
}

// buffer collects the durable events of a step, for its append.
type buffer struct {
	mu  sync.Mutex
	evs []session.Event
}

func (b *buffer) add(ev session.Event) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.evs = append(b.evs, ev)
}

// take is the events collected, as entries, which it empties.
func (b *buffer) take() []ledger.Entry {
	b.mu.Lock()
	defer b.mu.Unlock()
	entries := make([]ledger.Entry, len(b.evs))
	for i, ev := range b.evs {
		entries[i] = ledger.Entry{Kind: kindEvent, Value: encode(ev)}
	}
	b.evs = nil
	return entries
}

// replay returns the next step's entry for a call of kind, decoded into
// out. ok is false once the steps ran out: the call acts. An entry of
// another kind means the session did not run as it did before, and stops
// the run.
func (r *run) replay(kind ledger.Kind, out any) (ok bool, err error) {
	if r.pos >= len(r.steps) {
		return false, nil
	}
	st := r.steps[r.pos]
	r.pos++
	if st.kind != kind {
		r.exit(fmt.Errorf("%w: step %d of session %s is %s; the session asked for %s", errDiverged, r.pos-1, r.s.id, st.kind, kind))
	}
	if out != nil && len(st.rec.Value) > 0 {
		if err := json.Unmarshal(st.rec.Value, out); err != nil {
			r.exit(fmt.Errorf("%w: step %d of session %s: %w", errDiverged, r.pos-1, r.s.id, err))
		}
	}
	return true, st.rec.Err.err()
}

// stop records why the run cannot go on, the first time, and stops the
// step that runs. The step's write ends the run.
func (r *run) stop(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped == nil {
		r.stopped = err
		if r.stepStop != nil {
			r.stepStop()
		}
	}
}

// exit stops the run with err and ends its goroutine. Call it only on the
// goroutine the run's turns run on.
func (r *run) exit(err error) {
	r.stop(err)
	runtime.Goexit()
}

// write appends a step's entry after the entries before it and its durable
// events, with the checkpoint rows it changed. It returns the error as the
// log keeps it, so a live call and its replay see the same error. A
// suspend's entry is the session's State and the wakes it did not take:
// with wakes there, the session runs again. A step that stopped the run,
// and a failed append, end the run instead: the one way a run fails.
func (r *run) write(kind ledger.Kind, value any, err error, changes []session.CheckpointChange, before ...ledger.Entry) error {
	r.mu.Lock()
	stopped := r.stopped
	r.mu.Unlock()
	if stopped != nil {
		runtime.Goexit()
	}
	rec := record{Err: encodeErr(err), Taken: r.taken}
	if value != nil {
		rec.Value = encode(value)
	}
	entry := ledger.Entry{Kind: kind, Value: encode(rec), Changes: changes}
	r.s.mu.Lock()
	if kind == kindSuspend {
		entry.Value = encode(suspended{State: r.state, Mail: r.s.mail})
	}
	aerr := r.s.append(append(append(before, r.events.take()...), entry), r.taken)
	if aerr == nil {
		r.s.status, r.s.ended = r.state.status(), r.state.Ended
		r.s.closed = r.s.closed || r.state.Ended && r.state.Phase == phaseClosed
		if kind == kindSuspend {
			r.s.state, r.s.running = r.state, len(r.s.mail) > 0
			r.again = r.s.running
		}
	}
	r.s.mu.Unlock()
	if aerr != nil {
		r.exit(aerr)
	}
	r.taken = nil
	return rec.Err.err()
}

// act is a step that acts on other sessions or stores: one that fails
// stops the run, which acts again from its log after a backoff.
func (r *run) act(kind ledger.Kind, fn func() error) {
	_ = r.do(kind, nil, func() (any, error) {
		if err := fn(); err != nil {
			r.exit(err)
		}
		return nil, nil
	})
}

// do is a step that appends one entry: on replay, its result from the log
// into out; live, the value and error run returns, logged.
func (r *run) do(kind ledger.Kind, out any, run func() (any, error)) error {
	if ok, err := r.replay(kind, out); ok {
		return err
	}
	v, err := run()
	return r.write(kind, v, err, nil)
}

// take takes the wakes in the mailbox the session takes now (see takes).
func (r *run) take() []session.Wake {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	var ws []session.Wake
	for _, q := range r.open() {
		take, more := r.state.takes(q.Wake)
		if take {
			r.taken = append(r.taken, q.Seq)
			ws = append(ws, q.Wake)
		}
		if !more {
			break
		}
	}
	return ws
}

// open are the wakes in the mailbox the run has not taken. Call it with
// r.s.mu held.
func (r *run) open() []queued {
	var open []queued
	for _, q := range r.s.mail {
		if !slices.Contains(r.taken, q.Seq) {
			open = append(open, q)
		}
	}
	return open
}

// stepContext is the context a step runs in: the engine's, in its turn's
// span, for the session and its agent.
func (r *run) stepContext() context.Context {
	return telemetry.Step(r.e.ctx, r.state.Span, r.agent(), string(r.s.id))
}

// agent names the session's agent in its spans: a specialist's or a job's
// name, else the deployment's agent.
func (r *run) agent() string {
	return cmp.Or(r.state.Specialist, r.state.Worker, r.e.cfg.Agent.Name)
}

// wait runs fn in a context that a cancel the session gets stops, and so
// does one already in its mailbox. A step a cancel stopped fails with
// context.Canceled.
func (r *run) wait(fn func(ctx context.Context) error) error {
	ctx, cancel := context.WithCancel(r.stepContext())
	defer cancel()
	r.mu.Lock()
	r.stepStop = cancel
	r.mu.Unlock()
	r.s.mu.Lock()
	r.s.stepCancel = cancel
	if slices.ContainsFunc(r.open(), func(q queued) bool { return q.Wake.Kind == session.WakeCancel }) {
		cancel()
	}
	r.s.mu.Unlock()
	err := fn(ctx)
	r.s.mu.Lock()
	r.s.stepCancel = nil
	r.s.mu.Unlock()
	r.mu.Lock()
	r.stepStop = nil
	r.mu.Unlock()
	return cmp.Or(ctx.Err(), err)
}

// attempt runs fn until it succeeds, fails for good, or ran StepAttempts
// times. A network failure and a refusal (a content filter often clears)
// run again after a backoff. A cancel of ctx ends it with ctx's error
// before fn runs again, or at all.
func (r *run) attempt(ctx context.Context, fn func(ctx context.Context) error) error {
	delay := r.e.cfg.RetryBackoff
	for n := 1; ; n++ {
		if n > 1 {
			wait, cancel := context.WithTimeout(ctx, delay)
			<-wait.Done()
			cancel()
			delay = min(delay*2, retryBackoffMax)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		err := fn(ctx)
		retry := errors.Is(err, tacklr.ErrNetwork) || errors.Is(err, session.ErrModelRefused)
		if !retry || n >= r.e.cfg.StepAttempts {
			return err
		}
	}
}

// emitter sends the harness's events: a live one to the subscribers that
// listen now, a durable one to b, for its step's append. The turn's end
// events are Emit's.
func (r *run) emitter(b *buffer) func(session.Event) {
	return func(ev session.Event) {
		switch {
		case ev.Type == session.EventComplete, ev.Type == session.EventInterrupt, ev.Type == session.EventError:
		case ev.Live():
			r.e.live.Publish(r.s.id, ev)
		default:
			b.add(ev)
		}
	}
}

// harness is the session's harness for the turn's bindings and MCP
// servers, built from the session's checkpoint at the log's tail when the
// one it has is for others. A job without credentials of its own uses its
// root session's.
func (r *run) harness(ctx context.Context) (*tacklr.Harness, error) {
	id, st := r.s.id, r.state
	sec, err := r.e.cfg.Secrets.Get(ctx, id)
	if err == nil && len(sec.Auth.Bindings) == 0 && r.root != id {
		sec, err = r.e.cfg.Secrets.Get(ctx, r.root)
	}
	if err != nil {
		r.stop(err)
		return nil, err
	}
	bindings := sec.Auth.Bind(st.Mounts)
	key := sha256.Sum256(encode(struct {
		Bindings any
		MCP      []session.MCPServer
	}{bindings, st.MCP}))
	if r.h != nil && r.key == key {
		return r.h, nil
	}
	r.drop()
	spec, err := forSession(ctx, r.e.cfg.Agent, id)
	if err != nil {
		return nil, err
	}
	if st.Specialist != "" {
		sp := tacklr.FindSpecialist(spec.Specialists, st.Specialist)
		if sp == nil {
			return nil, fmt.Errorf("%w: specialist %q", tacklr.ErrNotFound, st.Specialist)
		}
		spec = spec.WithSpecialist(sp)
	}
	opts := tacklr.BindTurn(spec, string(id), slices.Sorted(maps.Keys(r.e.cfg.Jobs)), bindings)
	if len(st.MCP) > 0 {
		opts.MCPConfigs = append(slices.Clone(spec.MCPConfigs), st.MCP...)
	}
	h, err := tacklr.NewHarness(ctx, opts)
	if err != nil {
		return nil, err
	}
	r.s.mu.Lock()
	tail := r.s.tail
	r.s.mu.Unlock()
	rows, err := r.e.cfg.Ledger.Checkpoint(ctx, id, tail)
	if err != nil {
		h.Close()
		r.stop(err)
		return nil, err
	}
	if len(rows) > 0 {
		if err := h.RestoreCheckpoint(rows); err != nil {
			h.Close()
			return nil, err
		}
	}
	r.h, r.key = h, key
	return h, nil
}

// drop closes the harness: the session suspended or ended, or a failed
// Commit left it ahead of the log.
func (r *run) drop() {
	if r.h != nil {
		r.h.Close()
		r.h = nil
	}
}

// beginTurn starts the turn's span and logs the span's context, so a
// replay gets the same context and starts no span.
func (r *run) beginTurn(ts turnStart) telemetry.Carrier {
	var span telemetry.Carrier
	_ = r.do(kindBegin, &span, func() (any, error) {
		turn := telemetry.Turn{Agent: r.agent(), Session: string(r.s.id), Parent: string(r.state.Parent), Kind: ts.Kind}
		ctx, s := telemetry.StartTurn(ts.Parent.Context(context.Background()), turn, ts.Link)
		telemetry.TurnStarted(ctx, ts.PromptLen, ts.Resumes)
		r.span, span = s, telemetry.Inject(ctx)
		return span, nil
	})
	return span
}

// turns runs the session's steps from its state until it suspends.
func (r *run) turns() {
	in := input{Run: true}
	for {
		effects, req := r.state.advance(in)
		for _, ef := range effects {
			switch {
			case ef.Emit != nil:
				r.emit(*ef.Emit)
			case ef.Start != nil:
				r.start(*ef.Start)
			case ef.Cancel != "":
				r.act(kindCancel, func() error { return r.e.wake(ef.Cancel, session.Wake{Kind: session.WakeCancel}) })
			case r.span != nil:
				r.span.End(ef.EndTurn, ef.Err)
				r.span = nil
			}
		}
		in = input{}
		switch req.Kind {
		case reqBegin:
			in.Span = r.beginTurn(req.Turn)
		case reqCommit:
			in.Err = r.commit(req.Commit)
		case reqInfer:
			in.Reply, in.Err = r.infer()
		case reqTools:
			in.Calls = r.tools(req.Calls)
		case reqJob:
			in.Out, in.Err = r.job(req.Job, req.Task)
		case reqEnd:
			r.act(kindEnd, func() error { return nil })
		case reqDeliver:
			r.act(kindDeliver, func() error {
				return r.e.wake(r.state.Parent, session.Wake{Kind: session.WakeJob, Job: req.Delivery})
			})
		case reqClean:
			r.act(kindClean, func() error { return r.e.cleanUp(r.s.id) })
		case reqTake:
			if in.Wakes = r.next(req.Block); in.Wakes == nil {
				if r.span != nil {
					r.span.End(r.state.outcome(), r.state.Err)
				}
				return
			}
		}
	}
}

// commit is a commit step: the rows the commit changed go in its entry, and
// the checkpoint metric counts how it ended. A cancel does not stop it.
func (r *run) commit(in tacklr.CommitIn) error {
	if ok, err := r.replay(ledger.KindCommit, nil); ok {
		return err
	}
	var changes []session.CheckpointChange
	err := r.attempt(r.stepContext(), func(ctx context.Context) error {
		r.events.take()
		out, stop := tacklr.PipeEvents(r.emitter(&r.events))
		defer stop()
		h, err := r.harness(ctx)
		if err == nil {
			changes, err = h.Commit(ctx, in, out)
		}
		if err != nil {
			r.drop()
		}
		return err
	})
	if err != nil {
		changes = nil
	}
	err = r.write(ledger.KindCommit, nil, err, changes)
	telemetry.RecordCheckpointAttempt(r.stepContext(), err)
	return err
}

// infer is a model request step: the rows a collapse of the window
// changed go in its entry.
func (r *run) infer() (tacklr.Reply, error) {
	var reply tacklr.Reply
	if ok, err := r.replay(kindInfer, &reply); ok {
		return reply, err
	}
	var changes []session.CheckpointChange
	err := r.wait(func(ctx context.Context) error {
		return r.attempt(ctx, func(ctx context.Context) error {
			r.events.take()
			out, stop := tacklr.PipeEvents(r.emitter(&r.events))
			defer stop()
			var refit []session.CheckpointChange
			h, err := r.harness(ctx)
			if err == nil {
				reply, refit, err = h.Infer(ctx, out)
			}
			changes = append(changes, refit...)
			return err
		})
	})
	if errors.Is(err, context.Canceled) {
		reply = tacklr.Reply{}
		r.events.take()
	}
	return reply, r.write(kindInfer, reply, err, changes)
}

// tools runs a round's calls as one step: one goroutine per call, at most
// MaxToolCalls at once. A call appends its entry and its events when its
// run ends, so a step that runs again runs only the calls that did not
// end. A cancel stops the calls still running: each reports it, in an
// entry the step's own entry is appended with.
func (r *run) tools(calls []tacklr.Call) []tacklr.Call {
	if ok, _ := r.replay(kindTools, nil); ok {
		own := r.steps[r.pos-1].calls
		out := slices.Clone(calls)
		for i := range out {
			c, ok := own[i]
			if !ok {
				r.exit(fmt.Errorf("%w: session %s: the log has no call %d of its Tools step", errDiverged, r.s.id, i))
			}
			out[i] = c.call()
		}
		return out
	}
	out := slices.Clone(calls)
	ended := make([]bool, len(calls))
	for i, c := range r.partial {
		if i < len(calls) && c.Call.Key() == calls[i].Key() {
			out[i], ended[i] = c.call(), true
		}
	}
	r.partial = nil
	var mu sync.Mutex
	cancelled := r.wait(func(ctx context.Context) error {
		h, err := r.harness(ctx)
		sem := make(chan struct{}, r.e.cfg.MaxToolCalls)
		var wg sync.WaitGroup
		for i := range calls {
			if ended[i] {
				continue
			}
			wg.Go(func() {
				c, done := calls[i], false
				if err == nil {
					sem <- struct{}{}
					c, done = r.runCall(ctx, h, i, calls[i])
					<-sem
				} else {
					c.Err = err
				}
				mu.Lock()
				defer mu.Unlock()
				out[i], ended[i] = c, done
			})
		}
		wg.Wait()
		return nil
	})
	var rest []ledger.Entry
	for i := range calls {
		if ended[i] {
			continue
		}
		if cancelled != nil {
			out[i] = calls[i]
			out[i].Err = context.Canceled
		}
		rest = append(rest, callEntry(i, out[i]))
	}
	_ = r.write(kindTools, nil, nil, nil, rest...)
	return out
}

// runCall is one call's run: it runs the call and, unless the turn
// cancelled it meanwhile, appends the call and its events. done is false
// for a call the turn cancelled, which reports the cancel, not what its
// tool returned, and for one whose append failed, which stops the run.
func (r *run) runCall(ctx context.Context, h *tacklr.Harness, i int, c tacklr.Call) (ran tacklr.Call, done bool) {
	turnCtx := ctx
	c.MaxJobs = r.e.cfg.MaxChildren
	if c.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.Timeout+toolTimeoutMargin)
		defer cancel()
	}
	var b buffer
	callErr := r.attempt(ctx, func(ctx context.Context) error {
		b.take()
		out, stop := tacklr.PipeEvents(r.emitter(&b))
		defer stop()
		var err error
		ran, err = h.RunCall(ctx, c, out)
		return err
	})
	ran.Err = cmp.Or(callErr, ctx.Err())
	if turnCtx.Err() != nil {
		return ran, false
	}
	r.s.mu.Lock()
	err := r.s.append(append(b.take(), callEntry(i, ran)), nil)
	r.s.mu.Unlock()
	if err != nil {
		r.stop(err)
		return ran, false
	}
	return ran, true
}

// emit logs the turn's end event, in its own entry.
func (r *run) emit(ev session.Event) {
	_ = r.do(kindEmit, nil, func() (any, error) {
		r.events.add(ev)
		return nil, nil
	})
}

// job runs the named job's handler, in this process, as a step.
func (r *run) job(name, task string) (string, error) {
	var out string
	err := r.do(kindJob, &out, func() (any, error) {
		fn, found := r.e.cfg.Jobs[name]
		if !found {
			return out, fmt.Errorf("%w: job %s", tacklr.ErrNotFound, name)
		}
		err := r.wait(func(ctx context.Context) error {
			return r.attempt(ctx, func(ctx context.Context) error {
				var err error
				out, err = fn(ctx, task)
				return err
			})
		})
		if errors.Is(err, context.Canceled) {
			out = ""
		}
		return out, err
	})
	return out, err
}

// next takes the wakes the session takes now, as a step. With block and
// none there, the run suspends instead of waiting: it logs the session's
// State and ends, and the next wake starts a run from it. A suspend is
// nil.
func (r *run) next(block bool) []session.Wake {
	ws := []session.Wake{}
	if ok, _ := r.replay(kindNext, &ws); ok {
		return ws
	}
	if ws = append(ws, r.take()...); block && len(ws) == 0 {
		_ = r.write(kindSuspend, nil, nil, nil)
		return nil
	}
	_ = r.write(kindNext, ws, nil, nil)
	return ws
}

// start creates the job's session, as a step: a child of this one with
// its credentials, whose first wake is its task.
func (r *run) start(js tacklr.JobStart) {
	ident := session.Identity{Parent: r.s.id, Mounts: r.state.Mounts, Task: true}
	if js.Specialist {
		ident.Specialist = js.Name
	} else {
		ident.Worker = js.Name
	}
	task := session.Wake{Kind: session.WakePrompt, Prompt: session.Prompt{Text: js.Task}, Trace: r.state.Span}
	r.act(kindStart, func() error { return r.e.startChild(r.root, session.ID(js.ID), ident, task) })
}
