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

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// run is one run of a session: it drives the session's turns (turns), and
// carries out each of their steps.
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
	// suspended says a suspend stopped the run.
	suspended bool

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
// log keeps it, so a live call and its replay see the same error. A step
// that stopped the run, and a failed append, end the run instead.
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
	entries := append(append(before, r.events.take()...), ledger.Entry{Kind: kind, Value: encode(rec), Changes: changes})
	r.s.mu.Lock()
	aerr := r.s.append(entries, r.taken)
	if aerr == nil {
		r.s.status = r.state.status()
	}
	r.s.mu.Unlock()
	if aerr != nil {
		r.exit(aerr)
	}
	r.taken = nil
	return rec.Err.err()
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

// take is the oldest wake in the mailbox the run has not taken.
func (r *run) take() (session.Wake, bool) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	for _, q := range r.s.mail {
		if !slices.Contains(r.taken, q.Seq) {
			r.taken = append(r.taken, q.Seq)
			return q.Wake, true
		}
	}
	return session.Wake{}, false
}

// takeCancel reports whether a cancel is in the mailbox and takes the
// first one, with the prompts queued before it: they steered the turn the
// cancel ends.
func (r *run) takeCancel() bool {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	open := r.open()
	i := slices.IndexFunc(open, func(q queued) bool { return q.Wake.Kind == session.WakeCancel })
	if i < 0 {
		return false
	}
	for j, q := range open[:i+1] {
		if j == i || q.Wake.Kind == session.WakePrompt {
			r.taken = append(r.taken, q.Seq)
		}
	}
	return true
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
// does one already in its mailbox. cancelled says a cancel stopped it.
func (r *run) wait(fn func(ctx context.Context) error) (cancelled bool, err error) {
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
	err = fn(ctx)
	r.s.mu.Lock()
	r.s.stepCancel = nil
	r.s.mu.Unlock()
	r.mu.Lock()
	r.stepStop = nil
	r.mu.Unlock()
	if ctx.Err() != nil && r.takeCancel() {
		return true, context.Canceled
	}
	return false, err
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
	if ok, _ := r.replay(kindBegin, &span); ok {
		return span
	}
	turn := telemetry.Turn{Agent: r.agent(), Session: string(r.s.id), Parent: string(r.state.Parent), Kind: ts.Kind}
	ctx, s := telemetry.StartTurn(ts.Parent.Context(context.Background()), turn, ts.Link)
	telemetry.TurnStarted(ctx, ts.PromptLen, ts.Resumes)
	r.span, span = s, telemetry.Inject(ctx)
	_ = r.write(kindBegin, span, nil, nil)
	return span
}

// endTurn ends the turn's span, when this run started it.
func (r *run) endTurn() {
	if r.span != nil {
		r.span.End(r.state.outcome(), r.state.Err)
		r.span = nil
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

// infer is a model request step.
func (r *run) infer() (tacklr.Reply, error) {
	var reply tacklr.Reply
	err := r.do(kindInfer, &reply, func() (any, error) {
		cancelled, err := r.wait(func(ctx context.Context) error {
			return r.attempt(ctx, func(ctx context.Context) error {
				r.events.take()
				out, stop := tacklr.PipeEvents(r.emitter(&r.events))
				defer stop()
				h, err := r.harness(ctx)
				if err == nil {
					reply, err = h.Infer(ctx, out)
				}
				return err
			})
		})
		if cancelled {
			reply = tacklr.Reply{}
			r.events.take()
		}
		return reply, err
	})
	return reply, err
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
	cancelled, _ := r.wait(func(ctx context.Context) error {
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
		if cancelled {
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
		cancelled, err := r.wait(func(ctx context.Context) error {
			return r.attempt(ctx, func(ctx context.Context) error {
				var err error
				out, err = fn(ctx, task)
				return err
			})
		})
		if cancelled {
			out = ""
		}
		return out, err
	})
	return out, err
}

// next is the oldest wake in the mailbox, as a step; a zero Wake when
// there is none. With block and none there, the run suspends instead of
// waiting: it ends, and the next wake starts one from its State.
func (r *run) next(block bool) session.Wake {
	var w session.Wake
	_ = r.do(kindNext, &w, func() (any, error) {
		w, _ = r.take()
		return w, nil
	})
	if block && w.Kind == "" {
		r.suspended = true
	}
	return w
}

// start creates the job's session, as a step: a child of this one with
// its credentials, whose first wake is its task. A child it cannot create
// stops the run.
func (r *run) start(js tacklr.JobStart) {
	_ = r.do(kindStart, nil, func() (any, error) {
		ident := session.Identity{Parent: r.s.id, Mounts: r.state.Mounts, Task: true}
		if js.Specialist {
			ident.Specialist = js.Name
		} else {
			ident.Worker = js.Name
		}
		id := session.ID(js.ID)
		task := session.Wake{Kind: session.WakePrompt, Prompt: session.Prompt{Text: js.Task}, Trace: r.state.Span}
		if err := r.e.startChild(r.root, id, ident, task); err != nil {
			r.exit(err)
		}
		return id, nil
	})
}

// cancel sends a cancel wake to the job's session, as a step.
func (r *run) cancel(id session.ID) {
	_ = r.do(kindCancel, nil, func() (any, error) {
		if err := r.e.wake(id, session.Wake{Kind: session.WakeCancel}); err != nil {
			r.exit(err)
		}
		return nil, nil
	})
}
