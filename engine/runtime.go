package engine

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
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

// run is one run of a session: from the session's state, it carries out
// each step the state asks for and advances the state with the step's
// result, until the session waits on an empty mailbox.
//
// Every step is one entry in the session's log, appended as the state
// advances: the durable events the step made, the State rows it changed
// and the state after it, in one append. Nothing a run does is ever run
// again from its log: a step that ran before the process stopped and has
// no entry runs again, and a Tools step runs only the calls that have no
// entry of their own.
//
// A step that cannot go on (the ledger or a brain write failed) stops the run:
// it records why in stopped and ends the goroutine the run's steps run on,
// which logs nothing more.
type run struct {
	e *Engine
	s *sess
	// stopped is why the run cannot go on; s.mu guards it.
	stopped error
	// events are the durable events of the step that runs, and keeps the
	// brain writes it asked for.
	events buffer
	keeps  []tacklr.Keep
	// renewed are the tokens a call renewed that ended with the user's
	// credentials expired; s.mu guards it. The step's entry seals them.
	renewed []mount.Binding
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

// exit records why the run cannot go on and ends its goroutine. Call it
// only on the goroutine the run's steps run on, between steps.
func (r *run) exit(err error) {
	r.s.mu.Lock()
	r.stopped = cmp.Or(r.stopped, err)
	r.s.mu.Unlock()
	runtime.Goexit()
}

// write advances the session's state with in, and appends the step's
// entry after its durable events: with the State rows the step changed,
// and the state it advanced to, which asks for the brain writes it made,
// and the session's credentials with the tokens a call that expired
// renewed, sealed. The same write creates the jobs the step starts and logs the wakes it
// sends: a cancel to a job, its end to the parent, a close to each child;
// once it is logged, it starts the sessions it created or woke, and leaves
// one it cannot read to Recover: its work is in its log. A step that
// stopped the run, and a failed write, end the run instead: the one way a
// run fails.
func (r *run) write(in input) {
	s := r.s
	s.mu.Lock()
	if r.stopped != nil {
		s.mu.Unlock()
		runtime.Goexit()
	}
	var creates []ledger.Write
	sends := map[session.ID][]Wake{}
	var err error
	for _, out := range s.state.advance(in) {
		switch {
		case out.Emit != nil:
			r.events.add(*out.Emit)
		case out.Begin != nil:
			r.beginTurn(out.Begin)
		case out.EndTurn != "":
			r.endTurn(out.EndTurn, out.Err)
		case out.Start != nil:
			rec := ledger.Session{ID: session.ID(out.Start.ID), Root: s.rec.Root, Parent: s.id}
			ident := Identity{Specialist: out.Start.Name, Parent: s.id, Mounts: s.state.Mounts, Task: true}
			task := Wake{Kind: WakePrompt, Prompt: Prompt{Text: out.Start.Task}, Trace: s.state.Span}
			w, sealErr := r.e.newSession(r.stepContext(), rec, newState(rec.ID, ident, nil), session.Secrets{Auth: s.secrets.Auth}, task)
			creates, err = append(creates, w), cmp.Or(err, sealErr)
		case out.Cancel != "":
			sends[out.Cancel] = append(sends[out.Cancel], Wake{Kind: WakeCancel})
		case out.Deliver != nil:
			sends[s.state.Parent] = append(sends[s.state.Parent], Wake{Kind: WakeJob, Job: *out.Deliver})
		default:
			children, childrenErr := r.e.cfg.Ledger.Children(r.stepContext(), s.id)
			for _, c := range children {
				sends[c] = append(sends[c], Wake{Kind: WakeClose})
			}
			err = cmp.Or(err, childrenErr)
		}
	}
	for _, k := range r.keeps {
		s.state.Pending = append(s.state.Pending, effect{Keep: &k})
	}
	r.keeps = nil
	rows := tacklr.Rows(s.saved, s.st)
	for i := range s.ran {
		rows = append(rows, session.RowChange{Row: session.Row{Kind: rowCall, Key: strconv.Itoa(i)}, Delete: true})
	}
	rows = append(rows, session.RowChange{Row: session.Row{Kind: rowEngine, Value: encode(s.state)}})
	ctx := r.stepContext()
	step := ledger.Entry{Kind: kindStep, Changes: rows}
	secrets := s.secrets
	if len(r.renewed) > 0 && err == nil {
		secrets.Auth = secrets.Auth.Renew(r.renewed)
		step.Secrets, err = secrets.Seal(ctx, r.e.cfg.Sealer, s.id)
	}
	var start []session.ID
	if err == nil {
		start, err = s.commit(ctx, append(r.events.take(), step), creates, sends)
	}
	if err == nil {
		s.saved, s.ran, s.secrets, r.renewed = s.st, map[int]ran{}, secrets, nil
		s.mail = slices.DeleteFunc(s.mail, func(q queued) bool { return q.Seq <= s.state.TakenThrough })
	}
	s.mu.Unlock()
	if err != nil {
		r.exit(err)
	}
	for _, id := range start {
		if _, err := r.e.own(ctx, id); err != nil {
			slog.Error("session start failed", "area", telemetry.AreaRuntime, "session", id, "error", err)
		}
	}
}

// effects carries out the brain writes the last entry asks for. One that
// fails stops the run, which carries them out again from its log after a
// backoff.
func (r *run) effects() {
	ctx, s := r.stepContext(), r.s
	for _, ef := range s.state.Pending {
		var err error
		if ef.Keep != nil {
			err = r.e.agent.Save(ctx, *ef.Keep)
		} else {
			err = r.e.agent.ForgetSession(ctx, string(s.id))
		}
		if err != nil {
			r.exit(err)
		}
	}
	s.mu.Lock()
	s.state.Pending = nil
	s.mu.Unlock()
}

// take takes the wakes the session takes now, in Seq order (see more),
// through the Seq of the last. With block and none there, the run
// suspends: the turn's span ends, its harness closes once the session
// closed and ended, and take reports false.
func (r *run) take(block bool) ([]Wake, session.Seq, bool) {
	s := r.s
	s.mu.Lock()
	defer s.mu.Unlock()
	var ws []Wake
	var through session.Seq
	for _, q := range s.mail {
		ws, through = append(ws, q.Wake), q.Seq
		if !s.state.more(q.Wake) {
			break
		}
	}
	if !block || len(ws) > 0 {
		return ws, through, true
	}
	r.endTurn(s.state.outcome(), s.state.Err)
	s.running = false
	if s.state.Ended && s.state.Phase == phaseClosed {
		s.closeHarness()
	}
	return nil, 0, false
}

// stepContext is the context a step runs in: the engine's, in its turn's
// span, so the step's spans are children of the turn's span.
func (r *run) stepContext() context.Context {
	return r.s.state.Span.Context(r.e.ctx)
}

// wait runs fn in a context that a cancel the session gets stops, and so
// do one already in its mailbox and the run stopping. A step a cancel
// stopped fails with context.Canceled.
func (r *run) wait(fn func(ctx context.Context) error) error {
	ctx, cancel := context.WithCancel(r.stepContext())
	defer cancel()
	s := r.s
	s.mu.Lock()
	s.stepCancel = cancel
	if r.stopped != nil || slices.ContainsFunc(s.mail, func(q queued) bool { return q.Wake.Kind == WakeCancel }) {
		cancel()
	}
	s.mu.Unlock()
	err := fn(ctx)
	s.mu.Lock()
	s.stepCancel = nil
	s.mu.Unlock()
	return cmp.Or(ctx.Err(), err)
}

// attempt runs fn until it succeeds, fails for good, or ran stepAttempts
// times. A network failure and a refusal (a content filter often clears)
// run again after a backoff. A cancel of ctx during the backoff ends it
// with fn's last error, so fn never runs again on a cancelled ctx.
func (r *run) attempt(ctx context.Context, fn func(ctx context.Context) error) error {
	for n := 1; ; n++ {
		err := fn(ctx)
		retry := errors.Is(err, tacklr.ErrNetwork) || errors.Is(err, tacklr.ErrModelRefused)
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
// again only after a request brought MCP servers.
func (r *run) harness(ctx context.Context) (*tacklr.Harness, []mount.Binding, error) {
	s := r.s
	s.mu.Lock()
	servers, stale, bindings := s.secrets.MCP, s.stale, s.secrets.Auth.Bind(s.state.Mounts)
	s.stale = false
	s.mu.Unlock()
	if s.h == nil || stale {
		s.closeHarness()
		h, err := r.e.agent.Harness(ctx, tacklr.Turn{ID: string(s.id), Specialist: s.state.Specialist, MCP: servers, MaxJobs: maxChildren})
		if err != nil {
			return nil, nil, err
		}
		s.h = h
	}
	return s.h, bindings, nil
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
// Call it with s.mu held.
func (r *run) beginTurn(s *starting) {
	st := r.s.state
	agent, id := r.e.agent.Label(st.Specialist), string(r.s.id)
	attrs := []attribute.KeyValue{
		attribute.String(telemetry.AttrGenAIOperationName, telemetry.OperationInvokeAgent),
		attribute.String(telemetry.AttrGenAIAgentName, agent),
		attribute.String(telemetry.AttrGenAIConversationID, id),
		attribute.String(attrTurnKind, s.Kind),
	}
	if st.Parent != "" {
		attrs = append(attrs, attribute.String(attrParentSession, string(st.Parent)))
	}
	opts := []trace.SpanStartOption{trace.WithAttributes(attrs...)}
	if l, ok := s.Link.Link(); ok {
		opts = append(opts, trace.WithLinks(l))
	}
	ctx, span := telemetry.Tracer().Start(st.Trace.Context(context.Background()), telemetry.SpanName(telemetry.OperationInvokeAgent, agent), opts...)
	promptLen := 0
	if s.User != nil {
		promptLen = len(s.User.Content)
	}
	telemetry.EmitEvent(ctx, "turn.started", attribute.Int("prompt.length", promptLen))
	r.span = &turnSpan{ctx: ctx, span: span, labels: []attribute.KeyValue{attribute.String(telemetry.LabelAgent, agent), attribute.String(attrTurnKind, s.Kind)}, started: time.Now()}
	active, _ := telemetry.Meter().Int64UpDownCounter("tacklr.turn.active", metric.WithDescription("Agent turns running now"))
	active.Add(ctx, 1, metric.WithAttributes(r.span.labels...))
	st.Span = telemetry.Inject(ctx)
}

// endTurn ends the turn's span, when this run runs it, with outcome (ok,
// error, cancelled, parked, expired) and the failure that ended it, and
// counts the turn by its outcome.
func (r *run) endTurn(outcome string, f *session.Failure) {
	s := r.span
	if s == nil {
		return
	}
	r.span = nil
	switch {
	case outcome == telemetry.OutcomeCancelled:
		s.span.SetAttributes(attribute.String(telemetry.AttrErrorType, telemetry.ErrorClassCancelled))
		s.span.SetStatus(codes.Error, telemetry.OutcomeCancelled)
	case f != nil:
		s.span.SetAttributes(attribute.String(telemetry.AttrErrorType, cmp.Or(string(f.Kind), telemetry.ErrorClassOther)))
		s.span.SetStatus(codes.Error, cmp.Or(string(f.Kind), telemetry.ErrorClassOther))
		telemetry.EmitEventSeverity(s.ctx, "turn.ended", log.SeverityError, attribute.String(telemetry.EventAttrError, f.Text))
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
// span of its own, then runs each step the state asks for, on the
// session's harness, and appends it.
func (r *run) steps() {
	r.effects()
	if s := r.s; s.state.Phase == phaseRunning {
		s.mu.Lock()
		r.beginTurn(&starting{Kind: turnContinue, Link: s.state.Span})
		s.mu.Unlock()
	}
	for {
		req := r.s.state.Next
		var in input
		if req.Kind == reqTake {
			var ok bool
			if in.Wakes, in.Through, ok = r.take(req.Block); !ok {
				return
			}
		} else {
			h, bindings, err := r.harness(r.stepContext())
			switch {
			case err != nil:
				in.Err = err
			case req.Kind == reqCommit:
				in.Err = r.commit(h, req.Commit)
			case req.Kind == reqInfer:
				in.Round, in.Err = r.infer(h)
			default:
				in.Calls, in.Err = r.tools(h, bindings, req.Calls)
			}
		}
		r.write(in)
		r.effects()
	}
}

// step runs fn, a step of the harness on the session's State, in attempts
// (attempt): each attempt starts from the State and with no events or
// keeps. The State the last attempt returned is the session's.
func (r *run) step(ctx context.Context, fn func(ctx context.Context, st tacklr.State) (tacklr.State, []tacklr.Keep, error)) error {
	return r.attempt(ctx, func(ctx context.Context) error {
		r.events.take()
		st, keeps, err := fn(ctx, r.s.st)
		if err == nil {
			r.s.mu.Lock()
			r.s.st, r.keeps = st, keeps
			r.s.mu.Unlock()
		}
		return err
	})
}

// commit is a commit step; the commit metric counts how it ended. A
// cancel does not stop it.
func (r *run) commit(h *tacklr.Harness, in tacklr.CommitIn) error {
	err := r.step(r.stepContext(), func(ctx context.Context, st tacklr.State) (tacklr.State, []tacklr.Keep, error) {
		return h.Commit(ctx, st, in, r.emitter(&r.events))
	})
	outcome := telemetry.OutcomeOK
	if err != nil {
		outcome = telemetry.OutcomeError
	}
	commits, _ := telemetry.Meter().Int64Counter("tacklr.commit.total", metric.WithDescription("Session commits by outcome"))
	commits.Add(r.stepContext(), 1, metric.WithAttributes(attribute.String(telemetry.LabelOutcome, outcome)))
	return err
}

// infer is a model request step. A cancel drops its reply, and the State
// and keeps it made.
func (r *run) infer(h *tacklr.Harness) (*tacklr.Round, error) {
	var round *tacklr.Round
	prev := r.s.st
	err := r.wait(func(ctx context.Context) error {
		return r.step(ctx, func(ctx context.Context, st tacklr.State) (tacklr.State, []tacklr.Keep, error) {
			var keeps []tacklr.Keep
			var err error
			round, st, keeps, err = h.Infer(ctx, st, r.emitter(&r.events))
			return st, keeps, err
		})
	})
	if errors.Is(err, context.Canceled) {
		r.events.take()
		r.s.mu.Lock()
		r.s.st, r.keeps, round = prev, nil, nil
		r.s.mu.Unlock()
	}
	return round, err
}

// tools runs a round's calls as one step: one goroutine per call, at most
// maxToolCalls at once, except the calls that ran before. A call appends
// its entry and its events when it ran, so a step that runs again runs
// only the calls that did not. It returns the calls that ran, and why the
// others did not: the turn's cancel, or a call's failure.
func (r *run) tools(h *tacklr.Harness, bindings []mount.Binding, calls []tacklr.CallIn) ([]ran, error) {
	s := r.s
	var mu sync.Mutex
	var failed error
	err := r.wait(func(ctx context.Context) error {
		sem := make(chan struct{}, maxToolCalls)
		var wg sync.WaitGroup
		for i, in := range calls {
			s.mu.Lock()
			_, done := s.ran[i]
			s.mu.Unlock()
			if done || ctx.Err() != nil {
				continue
			}
			wg.Go(func() {
				sem <- struct{}{}
				defer func() { <-sem }()
				if err := r.runCall(ctx, h, bindings, i, in); err != nil {
					mu.Lock()
					failed = cmp.Or(failed, err)
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		return failed
	})
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]ran, 0, len(s.ran))
	for i := range calls {
		if c, ok := s.ran[i]; ok {
			out = append(out, c)
		}
	}
	return out, err
}

// runCall runs call i on the session's State with the turn's bindings,
// and once it ran appends its entry, with its input and outcome as a call
// row, and its events; the tokens its tool renewed are sealed with the
// session's credentials in the same entry. The tokens a call that ended
// with the user's credentials expired renewed go to the step's entry
// (renewed), which records the wait. It fails for a call the turn cancelled meanwhile,
// which reports the cancel, not what its tool returned, and for one whose
// run failed, which runs again with its step and fails the same way. A
// failed append stops the run.
func (r *run) runCall(ctx context.Context, h *tacklr.Harness, bindings []mount.Binding, i int, in tacklr.CallIn) error {
	var b buffer
	out, err := h.RunCall(ctx, r.s.st, bindings, in, r.emitter(&b))
	if err := cmp.Or(ctx.Err(), err); err != nil {
		if errors.Is(err, tacklr.ErrAuthExpired) {
			r.s.mu.Lock()
			r.renewed = append(r.renewed, out.Renewed...)
			r.s.mu.Unlock()
		}
		return err
	}
	c := ran{In: in, Out: out}
	entry := ledger.Entry{Kind: kindCall, Changes: []session.RowChange{{Row: session.Row{Kind: rowCall, Key: strconv.Itoa(i), Value: encode(c)}}}}
	s := r.s
	s.mu.Lock()
	defer s.mu.Unlock()
	secrets := s.secrets
	if len(out.Renewed) > 0 {
		secrets.Auth = secrets.Auth.Renew(out.Renewed)
		entry.Secrets, err = secrets.Seal(ctx, r.e.cfg.Sealer, s.id)
	}
	if err == nil {
		_, err = s.append(ctx, append(b.take(), entry))
	}
	if err != nil {
		r.stopped = cmp.Or(r.stopped, err)
		if s.stepCancel != nil {
			s.stepCancel()
		}
		return err
	}
	s.ran[i], s.secrets = c, secrets
	return nil
}
