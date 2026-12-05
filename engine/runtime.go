package engine

import (
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strconv"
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

// run is one run of a session: from the state the session's log has at
// its tail, it carries out each step the state asks for and advances the
// state with the step's result, until the session waits on an empty
// mailbox.
//
// Every step is one entry in the session's log, appended once the state
// advanced: the step's result, the durable events it made, the State rows
// it changed and the state after it, in one append. Nothing a run does is
// ever run again from its log: a step that ran before the process stopped
// and has no entry runs again, and a Tools step runs only the calls that
// have no entry of their own.
//
// A step that cannot go on (the ledger, the secret storage or an effect
// failed) stops the run: it records why in stopped and ends the goroutine
// the run's steps run on, which logs nothing more.
type run struct {
	e     *Engine
	s     *sess
	state *sessionState
	// st is the session's State; each step's entry carries what it
	// changed.
	st tacklr.State
	// ran are the calls of the Tools step the session waits on that
	// ended, by index: each has an entry, and a call row in the State.
	ran map[int]tacklr.Call

	mu       sync.Mutex
	stopped  error
	stepStop context.CancelFunc

	// events are the durable events of the step that runs.
	events buffer
	// span is the turn's span when this run runs it.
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
// goroutine the run's steps run on.
func (r *run) exit(err error) {
	r.stop(err)
	runtime.Goexit()
}

// write appends the entry of a step of kind that ended with value and
// err, after its durable events: with the State rows it changed and the
// state it advanced to, which asks for the brain writes it made. A step
// that stopped the run, and a failed append, end the run instead: the one
// way a run fails.
func (r *run) write(kind requestKind, value any, err error) {
	r.mu.Lock()
	stopped := r.stopped
	r.mu.Unlock()
	if stopped != nil {
		runtime.Goexit()
	}
	rows, st := r.st.Changes()
	keeps, st := st.Keeps()
	r.st = st
	for i := range r.ran {
		rows = append(rows, ledger.RowChange{Row: ledger.Row{Kind: rowCall, Key: strconv.Itoa(i)}, Delete: true})
	}
	r.ran = nil
	rec := record{Step: kind, Err: encodeErr(err)}
	if value != nil {
		rec.Value = encode(value)
	}
	r.s.mu.Lock()
	entries := r.events.take()
	seq := r.s.tail + session.Seq(len(entries)) + 1
	for i, k := range keeps {
		k.Key = fmt.Sprintf("%s/%d/%d", r.s.id, seq, i)
		r.state.Pending = append(r.state.Pending, effect{Keep: &k})
	}
	rows = append(rows, ledger.RowChange{Row: ledger.Row{Kind: rowEngine, Value: encode(r.state)}})
	aerr := r.s.append(r.stepContext(), append(entries, ledger.Entry{Kind: kindStep, Value: encode(rec), Changes: rows}))
	if aerr == nil {
		r.s.status, r.s.jobs, r.s.ended = r.state.status(), r.state.jobs(), r.state.Ended
		r.s.closed = r.s.closed || r.state.Phase == phaseClosed
		r.s.mail = slices.DeleteFunc(r.s.mail, func(q queued) bool { return q.Seq <= r.state.TakenThrough })
	}
	r.s.mu.Unlock()
	if aerr != nil {
		r.exit(aerr)
	}
}

// effects carries out the effects the last entry asks for. One that
// fails stops the run, which carries them out again from its log after a
// backoff.
func (r *run) effects() {
	ctx := r.stepContext()
	for _, ef := range r.state.Pending {
		var err error
		switch {
		case ef.Start != nil:
			ident := Identity{Specialist: ef.Start.Name, Parent: r.s.id, Mounts: r.state.Mounts, Task: true}
			task := Wake{Kind: WakePrompt, Prompt: Prompt{Text: ef.Start.Task}, Trace: r.state.Span}
			err = r.e.startChild(ctx, r.s.rec.Root, session.ID(ef.Start.ID), ident, task)
		case ef.Cancel != "":
			err = r.e.wake(ctx, ef.Cancel, Wake{Kind: WakeCancel})
		case ef.Deliver != nil:
			err = r.e.wake(ctx, r.state.Parent, Wake{Kind: WakeJob, Job: *ef.Deliver})
		case ef.Clean:
			err = r.e.cleanUp(ctx, r.s.id)
		default:
			err = ef.Keep.Save(ctx, r.e.cfg.Agent.Brain)
		}
		if err != nil {
			r.exit(err)
		}
	}
	r.state.Pending = nil
}

// take takes the wakes the session takes now, in Seq order (see more),
// through the Seq of the last. With block and none there, the run
// suspends: the turn's span ends, the session keeps its state in memory
// for its next run, its harness closes once it closed and ended, and take
// reports false.
func (r *run) take(block bool) ([]Wake, session.Seq, bool) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	var ws []Wake
	var through session.Seq
	for _, q := range r.s.mail {
		ws, through = append(ws, q.Wake), q.Seq
		if !r.state.more(q.Wake) {
			break
		}
	}
	if !block || len(ws) > 0 {
		return ws, through, true
	}
	r.endTurn(r.state.outcome(), r.state.Err)
	r.s.state, r.s.st, r.s.running = r.state, r.st, false
	if r.state.Ended && r.state.Phase == phaseClosed {
		r.s.closeHarness()
	}
	return nil, 0, false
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
	if slices.ContainsFunc(r.s.mail, func(q queued) bool { return q.Wake.Kind == WakeCancel }) {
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

// attempt runs fn until it succeeds, fails for good, or ran stepAttempts
// times. A network failure and a refusal (a content filter often clears)
// run again after a backoff. A cancel of ctx during the backoff ends it
// with fn's last error, so fn never runs again on a cancelled ctx.
func (r *run) attempt(ctx context.Context, fn func(ctx context.Context) error) error {
	for n := 1; ; n++ {
		err := fn(ctx)
		retry := errors.Is(err, tacklr.ErrNetwork) || errors.Is(err, session.ErrModelRefused)
		if !retry || n >= stepAttempts || !r.e.backoff(ctx, n) {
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

// harness is the session's harness, and the turn's mounts with their
// credentials. The session keeps its harness for its life: it is built
// again only when the session's MCP servers or their credentials change.
// A job without credentials of its own uses its root session's.
func (r *run) harness(ctx context.Context) (*tacklr.Harness, []mount.Binding, error) {
	id, st, s := r.s.id, r.state, r.s
	sec, err := r.e.cfg.Secrets.Get(ctx, id)
	if err == nil && len(sec.Auth.Bindings) == 0 && s.rec.Root != id {
		sec, err = r.e.cfg.Secrets.Get(ctx, s.rec.Root)
	}
	if err != nil {
		r.stop(err)
		return nil, nil, err
	}
	servers := slices.Clone(st.MCP)
	for i, m := range servers {
		if k := slices.IndexFunc(sec.MCP, func(c session.MCPServer) bool { return c.Name == m.Name }); k >= 0 {
			servers[i].Env, servers[i].Headers = sec.MCP[k].Env, sec.MCP[k].Headers
		}
	}
	key := sha256.Sum256(encode(servers))
	if s.h == nil || s.key != key {
		s.closeHarness()
		h, err := r.e.agent.Harness(ctx, tacklr.Turn{ID: string(id), Specialist: st.Specialist, MCP: servers, MaxJobs: maxChildren})
		if err != nil {
			return nil, nil, err
		}
		s.h, s.key = h, key
	}
	return s.h, sec.Auth.Bind(st.Mounts), nil
}

// Attributes and logs of a turn's span.
const (
	attrTurnKind      = "tacklr.turn.kind"
	attrParentSession = "tacklr.session.parent"
)

// turnSpan is a turn's running invoke_agent span: the session's agent (its
// specialist's name for a child session), its kind (prompt, resume, or
// continue for a turn a run goes on with), and when it started.
type turnSpan struct {
	ctx     context.Context
	span    trace.Span
	labels  []attribute.KeyValue
	started time.Time
}

// beginTurn starts the span of the turn s, as a child of the turn's trace
// with a link to s.Link, and makes it the span the turn's steps run in.
func (r *run) beginTurn(s *starting) {
	agent, id := r.agent(), string(r.s.id)
	attrs := []attribute.KeyValue{
		attribute.String(telemetry.AttrGenAIOperationName, telemetry.OperationInvokeAgent),
		attribute.String(telemetry.AttrGenAIAgentName, agent),
		attribute.String(telemetry.AttrGenAIConversationID, id),
		attribute.String(attrTurnKind, s.Kind),
	}
	if r.state.Parent != "" {
		attrs = append(attrs, attribute.String(attrParentSession, string(r.state.Parent)))
	}
	opts := []trace.SpanStartOption{trace.WithAttributes(attrs...)}
	if l, ok := s.Link.Link(); ok {
		opts = append(opts, trace.WithLinks(l))
	}
	ctx := telemetry.ContextWithAgent(telemetry.ContextWithSessionID(r.state.Trace.Context(context.Background()), id), agent)
	ctx, span := telemetry.Tracer().Start(ctx, telemetry.SpanName(telemetry.OperationInvokeAgent, agent), opts...)
	promptLen := 0
	if s.User != nil {
		promptLen = len(s.User.Content)
	}
	telemetry.EmitEvent(ctx, "turn.started", attribute.Int("prompt.length", promptLen), attribute.Int("resumes", len(s.Resume)))
	r.span = &turnSpan{ctx: ctx, span: span, labels: []attribute.KeyValue{attribute.String(telemetry.LabelAgent, agent), attribute.String(attrTurnKind, s.Kind)}, started: time.Now()}
	active, _ := telemetry.Meter().Int64UpDownCounter("tacklr.turn.active", metric.WithDescription("Agent turns running now"))
	active.Add(ctx, 1, metric.WithAttributes(r.span.labels...))
	r.state.Span = telemetry.Inject(ctx)
}

// endTurn ends the turn's span, when this run runs it, with outcome (ok,
// error, cancelled, yield) and the error that ended it, and counts the
// turn by its outcome.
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

// steps runs the session from its state until it suspends: it carries out
// what the last entry left pending, goes on with the running turn in a
// span of its own, then runs each step the state asks for and appends it.
func (r *run) steps() {
	r.effects()
	if r.state.Phase == phaseRunning {
		r.beginTurn(&starting{Kind: turnContinue, Link: r.state.Span})
	}
	for {
		req := r.state.Next
		var in input
		var value any
		switch req.Kind {
		case reqCommit:
			in.Err = r.commit(req.Commit)
		case reqInfer:
			in.Round, in.Err = r.infer()
			value = in.Round
		case reqTools:
			in.Calls = r.tools(req.Calls)
			value = in.Calls
		case reqRun:
			in.Out, in.Err = r.job(req.Task)
			value = in.Out
		default:
			var ok bool
			if in.Wakes, in.Through, ok = r.take(req.Block); !ok {
				return
			}
		}
		for _, out := range r.state.advance(in) {
			switch {
			case out.Emit != nil:
				r.events.add(*out.Emit)
			case out.Begin != nil:
				r.beginTurn(out.Begin)
			default:
				r.endTurn(out.EndTurn, out.Err)
			}
		}
		r.write(req.Kind, value, in.Err)
		r.effects()
	}
}

// commit is a commit step; the commit metric counts how it ended. A
// cancel does not stop it.
func (r *run) commit(in tacklr.CommitIn) error {
	err := r.attempt(r.stepContext(), func(ctx context.Context) error {
		r.events.take()
		h, _, err := r.harness(ctx)
		if err == nil {
			r.st, err = h.Commit(ctx, r.st, in, r.emitter(&r.events))
		}
		return err
	})
	outcome := telemetry.OutcomeOK
	if err != nil {
		outcome = telemetry.OutcomeError
	}
	commits, _ := telemetry.Meter().Int64Counter("tacklr.commit.total", metric.WithDescription("Session commits by outcome"))
	commits.Add(r.stepContext(), 1, metric.WithAttributes(attribute.String(telemetry.LabelOutcome, outcome)))
	return err
}

// infer is a model request step. A cancel drops its reply.
func (r *run) infer() (*tacklr.Round, error) {
	var round *tacklr.Round
	err := r.wait(func(ctx context.Context) error {
		return r.attempt(ctx, func(ctx context.Context) error {
			r.events.take()
			h, _, err := r.harness(ctx)
			if err == nil {
				round, r.st, err = h.Infer(ctx, r.st, r.emitter(&r.events))
			}
			return err
		})
	})
	if errors.Is(err, context.Canceled) {
		round = nil
		r.events.take()
	}
	return round, err
}

// tools runs a round's calls as one step: one goroutine per call, at most
// maxToolCalls at once, except the calls that ended before (ran). A call
// appends its entry and its events when it ran, so a step that runs again
// runs only the calls that did not. A cancel stops the calls still
// running: each reports it.
func (r *run) tools(calls []tacklr.Call) []tacklr.Call {
	out := slices.Clone(calls)
	ended := make([]bool, len(calls))
	for i, c := range r.ran {
		out[i], ended[i] = c, true
	}
	var mu sync.Mutex
	cancelled := r.wait(func(ctx context.Context) error {
		h, bindings, err := r.harness(ctx)
		sem := make(chan struct{}, maxToolCalls)
		var wg sync.WaitGroup
		for i := range calls {
			if ended[i] {
				continue
			}
			wg.Go(func() {
				c, done := calls[i], false
				if err == nil {
					sem <- struct{}{}
					c, done = r.runCall(ctx, h, bindings, i, calls[i])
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
	r.ran = map[int]tacklr.Call{}
	for i := range calls {
		switch {
		case ended[i]:
			r.ran[i] = out[i]
		case cancelled != nil:
			out[i] = calls[i]
			out[i].Err = context.Canceled
		}
	}
	return out
}

// runCall is call i's run on the session's State with the turn's
// bindings: once it ran, it appends the call's entry, with its outcome as
// a call row, and its events. done is false for a call the turn cancelled
// meanwhile, which reports the cancel, not what its tool returned; for one
// whose run failed, which runs again with its step and fails the same way;
// and for one whose append failed, which stops the run.
func (r *run) runCall(ctx context.Context, h *tacklr.Harness, bindings []mount.Binding, i int, c tacklr.Call) (ran tacklr.Call, done bool) {
	var b buffer
	run := c
	run.In.State, run.In.Bindings = r.st, bindings
	out, err := h.RunCall(ctx, run, r.emitter(&b))
	ran = tacklr.Call{In: c.In, Out: out, Err: cmp.Or(err, ctx.Err())}
	if ran.Err != nil {
		return ran, false
	}
	row := ledger.RowChange{Row: ledger.Row{Kind: rowCall, Key: strconv.Itoa(i), Value: encode(ran)}}
	r.s.mu.Lock()
	err = r.s.append(ctx, append(b.take(), ledger.Entry{Kind: kindCall, Changes: []ledger.RowChange{row}}))
	r.s.mu.Unlock()
	if err != nil {
		r.stop(err)
		return ran, false
	}
	return ran, true
}

// job runs the session's Run specialist on task, in this process, as a
// step. A cancel drops its output.
func (r *run) job(task string) (string, error) {
	var out string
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
}
