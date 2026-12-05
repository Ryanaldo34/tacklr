package engine

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// run is one run of a session: it carries out each step the session's
// state asks for (turns), and feeds its result back.
//
// Every step is one entry in the session's log. A run first
// replays: each call returns its entry instead of acting, until the steps
// it started with ran out; from then on each call acts and appends its
// entry, with the durable events it made and the State rows it changed,
// in one append. A step that ran before the process stopped and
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
	partial map[int]tacklr.Call
	// taken are the wakes taken since the last entry.
	taken []session.Seq
	// events are the durable events of the step that runs.
	events buffer
	// h is the session's harness, built for the bindings and MCP servers
	// that key names.
	h   *tacklr.Harness
	key [sha256.Size]byte
	// st is the session's State, read from the log's tail the first time
	// a step needs it; each step's entry carries what it changed.
	st *tacklr.State
	// span is the turn's span when this run started it (a replay did not).
	span *turnSpan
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
// events, with the State rows it changed. It returns the error as the
// log keeps it, so a live call and its replay see the same error. A
// suspend's entry is the session's State and the wakes it did not take:
// with wakes there, the session runs again. A step that stopped the run,
// and a failed append, end the run instead: the one way a run fails.
func (r *run) write(kind ledger.Kind, value any, err error, changes []ledger.RowChange, before ...ledger.Entry) error {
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
		r.s.status, r.s.jobs, r.s.ended = r.state.status(), r.state.jobs(), r.state.Ended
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
func (r *run) take() []Wake {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	var ws []Wake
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
// span, for the session and its agent, so the step's spans are children of
// the turn's span and carry the session.
func (r *run) stepContext() context.Context {
	return telemetry.ContextWithAgent(telemetry.ContextWithSessionID(r.state.Span.Context(r.e.ctx), string(r.s.id)), r.agent())
}

// agent names the session's agent in its spans: its specialist's name,
// else the deployment's agent.
func (r *run) agent() string {
	return cmp.Or(r.state.Specialist, r.e.cfg.Agent.Name)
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
	if slices.ContainsFunc(r.open(), func(q queued) bool { return q.Wake.Kind == WakeCancel }) {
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
// run again after a backoff. A cancel of ctx during the backoff ends it
// with fn's last error, so fn never runs again on a cancelled ctx.
func (r *run) attempt(ctx context.Context, fn func(ctx context.Context) error) error {
	for n := 1; ; n++ {
		err := fn(ctx)
		retry := errors.Is(err, tacklr.ErrNetwork) || errors.Is(err, session.ErrModelRefused)
		if !retry || n >= r.e.cfg.StepAttempts || !r.e.backoff(ctx, n) {
			return err
		}
	}
}

// emitter sends the harness's events: a live one to the subscribers that
// listen now, a durable one to b, for its step's append.
func (r *run) emitter(b *buffer) func(session.Event) {
	return func(ev session.Event) {
		if ev.Live() {
			r.s.publish(ev)
		} else {
			b.add(ev)
		}
	}
}

// harness is the session's harness for its MCP servers, built again when
// the one it has is for others, the session's State, and the turn's
// mounts with their credentials. A job without credentials of its own uses
// its root session's.
func (r *run) harness(ctx context.Context) (*tacklr.Harness, tacklr.State, []mount.Binding, error) {
	id, st := r.s.id, r.state
	sec, err := r.e.cfg.Secrets.Get(ctx, id)
	if err == nil && len(sec.Auth.Bindings) == 0 && r.root != id {
		sec, err = r.e.cfg.Secrets.Get(ctx, r.root)
	}
	var rows []ledger.Row
	if err == nil && r.st == nil {
		r.s.mu.Lock()
		tail := r.s.tail
		r.s.mu.Unlock()
		rows, err = r.e.cfg.Ledger.State(ctx, id, tail)
	}
	if err != nil {
		r.stop(err)
		return nil, tacklr.State{}, nil, err
	}
	if r.st == nil {
		loaded, err := tacklr.LoadState(rows)
		if err != nil {
			return nil, tacklr.State{}, nil, err
		}
		r.st = &loaded
	}
	bindings := sec.Auth.Bind(st.Mounts)
	key := sha256.Sum256(encode(st.MCP))
	if r.h != nil && r.key == key {
		return r.h, *r.st, bindings, nil
	}
	r.drop()
	opts := r.e.cfg.Agent
	if len(st.MCP) > 0 {
		opts.MCPConfigs = append(slices.Clone(opts.MCPConfigs), st.MCP...)
	}
	h, err := tacklr.NewHarness(ctx, opts, tacklr.Turn{ID: string(id), Specialist: st.Specialist, MaxJobs: r.e.cfg.MaxChildren})
	if err != nil {
		return nil, tacklr.State{}, nil, err
	}
	r.h, r.key = h, key
	return h, *r.st, bindings, nil
}

// drop closes the harness: the session suspended or ended, or its MCP
// servers changed.
func (r *run) drop() {
	if r.h != nil {
		r.h.Close()
		r.h = nil
	}
}

// Attributes and logs of a turn's span.
const (
	attrTurnKind      = "tacklr.turn.kind"
	attrParentSession = "tacklr.session.parent"
)

// turnSpan is a turn's running invoke_agent span: the session's agent (its
// specialist's name for a child session), its kind (prompt,
// resume, or continue for a turn a run goes on with), and when it started.
type turnSpan struct {
	ctx     context.Context
	span    trace.Span
	labels  []attribute.KeyValue
	started time.Time
}

// beginTurn starts the turn's span, as a child of the turn's trace with a
// link to the request that resumed it, and logs the span's context, so a
// replay gets the same context and starts no span.
func (r *run) beginTurn() telemetry.Carrier {
	var carrier telemetry.Carrier
	_ = r.do(kindBegin, &carrier, func() (any, error) {
		st, agent, id := r.state.Starting, r.agent(), string(r.s.id)
		attrs := []attribute.KeyValue{
			attribute.String(telemetry.AttrGenAIOperationName, telemetry.OperationInvokeAgent),
			attribute.String(telemetry.AttrGenAIAgentName, agent),
			attribute.String(telemetry.AttrGenAIConversationID, id),
			attribute.String(attrTurnKind, st.Kind),
		}
		if r.state.Parent != "" {
			attrs = append(attrs, attribute.String(attrParentSession, string(r.state.Parent)))
		}
		opts := []trace.SpanStartOption{trace.WithAttributes(attrs...)}
		if l, ok := st.Link.Link(); ok {
			opts = append(opts, trace.WithLinks(l))
		}
		ctx := telemetry.ContextWithAgent(telemetry.ContextWithSessionID(r.state.Trace.Context(context.Background()), id), agent)
		ctx, span := telemetry.Tracer().Start(ctx, telemetry.SpanName(telemetry.OperationInvokeAgent, agent), opts...)
		promptLen := 0
		if st.User != nil {
			promptLen = len(st.User.Content)
		}
		telemetry.EmitEvent(ctx, "turn.started", attribute.Int("prompt.length", promptLen), attribute.Int("resumes", len(st.Resume)))
		r.span = &turnSpan{ctx: ctx, span: span, labels: []attribute.KeyValue{attribute.String(telemetry.LabelAgent, agent), attribute.String(attrTurnKind, st.Kind)}, started: time.Now()}
		active, _ := telemetry.Meter().Int64UpDownCounter("tacklr.turn.active", metric.WithDescription("Agent turns running now"))
		active.Add(ctx, 1, metric.WithAttributes(r.span.labels...))
		carrier = telemetry.Inject(ctx)
		return carrier, nil
	})
	return carrier
}

// endTurn ends the turn's span, when this run started it, with outcome
// (ok, error, cancelled, yield) and the error that ended it, and counts
// the turn by its outcome.
func (r *run) endTurn(outcome string, err error) {
	s := r.span
	if s == nil {
		return
	}
	r.span = nil
	switch {
	case outcome == telemetry.OutcomeCancelled:
		s.span.SetAttributes(attribute.String(telemetry.AttrErrorType, telemetry.ErrorClassCancelled))
		s.span.SetStatus(codes.Error, telemetry.OutcomeCancelled)
	case err != nil:
		s.span.SetAttributes(attribute.String(telemetry.AttrErrorType, telemetry.ErrorClassOther))
		s.span.SetStatus(codes.Error, telemetry.ErrorClassOther)
		telemetry.EmitEventSeverity(s.ctx, "turn.ended", log.SeverityError, attribute.String(telemetry.EventAttrError, err.Error()))
	}
	s.span.SetAttributes(attribute.String(telemetry.AttrOutcome, outcome))
	s.span.End()
	active, _ := telemetry.Meter().Int64UpDownCounter("tacklr.turn.active", metric.WithDescription("Agent turns running now"))
	active.Add(s.ctx, -1, metric.WithAttributes(s.labels...))
	ended := metric.WithAttributes(append(s.labels, attribute.String(telemetry.LabelOutcome, outcome))...)
	total, _ := telemetry.Meter().Int64Counter("tacklr.turn.total", metric.WithDescription("Agent turns by outcome"))
	total.Add(s.ctx, 1, ended)
	duration, _ := telemetry.Meter().Float64Histogram("tacklr.turn.duration", metric.WithDescription("Agent turn duration, from its start to its end or park"), metric.WithUnit("s"))
	duration.Record(s.ctx, time.Since(s.started).Seconds(), ended)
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
				r.act(kindCancel, func() error { return r.e.wake(ef.Cancel, Wake{Kind: WakeCancel}) })
			default:
				r.endTurn(ef.EndTurn, ef.Err)
			}
		}
		in = input{}
		switch req.Kind {
		case reqBegin:
			in.Span = r.beginTurn()
		case reqCommit:
			in.Err = r.commit(req.Commit)
		case reqInfer:
			in.Round, in.Err = r.infer()
		case reqTools:
			in.Calls = r.tools(req.Calls)
		case reqRun:
			in.Out, in.Err = r.job(req.Task)
		case reqEnd:
			r.act(kindEnd, func() error { return nil })
		case reqDeliver:
			r.act(kindDeliver, func() error {
				return r.e.wake(r.state.Parent, Wake{Kind: WakeJob, Job: req.Delivery})
			})
		case reqClean:
			r.act(kindClean, func() error { return r.e.cleanUp(r.s.id) })
		case reqTake:
			outcome, err := r.state.outcome(), r.state.Err
			if in.Wakes = r.next(req.Block); in.Wakes == nil {
				r.endTurn(outcome, err)
				return
			}
		}
	}
}

// commit is a commit step: the State rows the commit changed go in its
// entry, and the commit metric counts how it ended. A cancel does not
// stop it.
func (r *run) commit(in tacklr.CommitIn) error {
	if ok, err := r.replay(kindCommit, nil); ok {
		return err
	}
	err := r.attempt(r.stepContext(), func(ctx context.Context) error {
		r.events.take()
		h, st, _, err := r.harness(ctx)
		if err == nil {
			st, err = h.Commit(ctx, st, in, r.emitter(&r.events))
			r.st = &st
		}
		return err
	})
	err = r.save(kindCommit, nil, err)
	outcome := telemetry.OutcomeOK
	if err != nil {
		outcome = telemetry.OutcomeError
	}
	commits, _ := telemetry.Meter().Int64Counter("tacklr.commit.total", metric.WithDescription("Session commits by outcome"))
	commits.Add(r.stepContext(), 1, metric.WithAttributes(attribute.String(telemetry.LabelOutcome, outcome)))
	return err
}

// save is write for a step that changes the session's State: the rows it
// changed go in the entry.
func (r *run) save(kind ledger.Kind, value any, err error) error {
	if r.st == nil {
		return r.write(kind, value, err, nil)
	}
	rows, st := r.st.Changes()
	r.st = &st
	return r.write(kind, value, err, rows)
}

// infer is a model request step: the rows a collapse of the window
// changed go in its entry.
func (r *run) infer() (*tacklr.Round, error) {
	var round *tacklr.Round
	if ok, err := r.replay(kindInfer, &round); ok {
		return round, err
	}
	err := r.wait(func(ctx context.Context) error {
		return r.attempt(ctx, func(ctx context.Context) error {
			r.events.take()
			h, st, _, err := r.harness(ctx)
			if err == nil {
				round, st, err = h.Infer(ctx, st, r.emitter(&r.events))
				r.st = &st
			}
			return err
		})
	})
	if errors.Is(err, context.Canceled) {
		round = nil
		r.events.take()
	}
	return round, r.save(kindInfer, round, err)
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
			out[i] = c
		}
		return out
	}
	out := slices.Clone(calls)
	ended := make([]bool, len(calls))
	for i, c := range r.partial {
		if i < len(calls) && c.In.Tool.ID == calls[i].In.Tool.ID {
			out[i], ended[i] = c, true
		}
	}
	r.partial = nil
	var mu sync.Mutex
	cancelled := r.wait(func(ctx context.Context) error {
		h, st, bindings, err := r.harness(ctx)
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
					c, done = r.runCall(ctx, h, st, bindings, i, calls[i])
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

// runCall is one call's run on st with the turn's bindings: unless the
// turn cancelled it meanwhile, it appends the call, its input and its
// outcome, and its events. done is false for a call the turn cancelled,
// which reports the cancel, not what its tool returned, and for one whose
// append failed, which stops the run.
func (r *run) runCall(ctx context.Context, h *tacklr.Harness, st tacklr.State, bindings []mount.Binding, i int, c tacklr.Call) (ran tacklr.Call, done bool) {
	var b buffer
	in := c.In
	in.State, in.Bindings = st, bindings
	out, err := h.RunCall(ctx, in, r.emitter(&b))
	ran = tacklr.Call{In: c.In, Out: out, Err: cmp.Or(err, ctx.Err())}
	if ctx.Err() != nil {
		return ran, false
	}
	r.s.mu.Lock()
	err = r.s.append(append(b.take(), callEntry(i, ran)), nil)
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

// job runs the session's Run specialist on task, in this process, as a
// step.
func (r *run) job(task string) (string, error) {
	var out string
	err := r.do(kindRun, &out, func() (any, error) {
		spec := tacklr.FindSpecialist(r.e.cfg.Agent.Specialists, r.state.Specialist)
		err := r.wait(func(ctx context.Context) error {
			return r.attempt(ctx, func(ctx context.Context) error {
				var err error
				out, err = spec.Run(ctx, task)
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
func (r *run) next(block bool) []Wake {
	ws := []Wake{}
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
	ident := Identity{Specialist: js.Name, Parent: r.s.id, Mounts: r.state.Mounts, Task: true}
	task := Wake{Kind: WakePrompt, Prompt: Prompt{Text: js.Task}, Trace: r.state.Span}
	r.act(kindStart, func() error { return r.e.startChild(r.root, session.ID(js.ID), ident, task) })
}
