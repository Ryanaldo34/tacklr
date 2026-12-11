package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/harness"
	"github.com/ryanaldo34/tacklr/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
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
// no entry runs again, a Tools step runs only the calls that have no
// entry of their own, and a call that runs again gets back the side
// effects it logged (SideEffect).
//
// A step that cannot go on (the ledger or a brain write failed, or the
// engine shut down) stops the run: steps returns why, and logs nothing
// more.
type run struct {
	e *Engine
	s *sess
	// events are the durable events of the step that runs, and keeps the
	// brain writes it asked for.
	events buffer
	keeps  []harness.Keep
	// span is the turn's span when this run runs it, and spanMoved says
	// the step started it: its entry logs its context (rowSpan).
	span      *turnSpan
	spanMoved bool
	// st is the session's State as the step that runs staged it; its entry
	// logs the rows it changed.
	st harness.State
	// done are the calls of the Tools step that ran, by id, under s.mu:
	// the step runs the others, and its entry deletes their call rows.
	done map[string]harness.Call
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

// write advances a copy of the session's state with in, and appends the
// step's entry after its durable events: with the State rows the step
// changed, its turn span's context when it started one, and the state it
// advanced to, which asks for the brain writes it made. The same write
// creates the specialists the step starts, a forked one with a copy of the
// session's window and user state, and logs the wakes it sends: a cancel
// to a specialist, its end to the parent, a close or a renewal to each
// child, a renewal to the root. Once it is logged, the state and the
// State it staged are the session's, the turn's span ends when the step
// ended the turn, the jobs the step cancels stop and the sessions it
// created or woke start. It fails with the ledger's error, which stops
// the run.
func (r *run) write(in input) error {
	s := r.s
	s.mu.Lock()
	next := s.state.clone()
	var creates []ledger.Write
	var stops []session.ID
	var children *wake
	var ended *output
	sends := map[session.ID][]wake{}
	for _, out := range next.advance(in) {
		switch {
		case out.Emit != nil:
			r.events.add(*out.Emit)
		case out.Begin != nil:
			r.beginTurn(next, out.Begin)
		case out.EndTurn != "":
			ended = &out
		case out.Start != nil:
			ident := identity{Agent: next.Agent, Specialist: out.Start.Name, Parent: s.id, Mounts: next.Mounts, Task: true}
			task := wake{Kind: wakePrompt, Prompt: session.Prompt{Text: out.Start.Task}, Trace: s.span}
			var rows []session.RowChange
			if out.Start.Fork {
				rows = harness.Rows(harness.State{}, r.st.Fork())
			}
			id := session.ID(out.Start.ID)
			creates = append(creates, r.e.newSession(id, ledger.Session{Root: s.rec.Root, Parent: s.id}, newState(id, ident, nil), rows, task))
		case out.Cancel != nil && out.Cancel.Kind == jobQueued:
			stops = append(stops, out.Cancel.ID)
		case out.Cancel != nil:
			sends[out.Cancel.ID] = append(sends[out.Cancel.ID], wake{Kind: wakeInterrupt, Interrupt: session.Interrupt{Cancel: true, StopJobs: true}})
		case out.Deliver != nil:
			sends[next.Parent] = append(sends[next.Parent], wake{Kind: wakeJob, Job: *out.Deliver})
		case out.Root != nil:
			sends[s.rec.Root] = append(sends[s.rec.Root], *out.Root)
		case out.Children != nil:
			children = out.Children
		}
	}
	for _, k := range r.keeps {
		next.Writes = append(next.Writes, brainWrite{Keep: &k})
	}
	rows := harness.Rows(s.st, r.st)
	for id := range r.done {
		rows = append(rows, session.RowChange{Row: session.Row{Kind: rowCall, Key: id}, Delete: true})
	}
	var drop []effectScope
	for sc, recs := range s.records {
		open := next.Round != nil && slices.ContainsFunc(next.Round.Calls, func(c harness.Call) bool { return c.In.Tool.ID == sc.Call && !c.Out.Done() })
		if open || slices.ContainsFunc(next.Jobs, func(j jobRef) bool { return j.Kind == jobQueued && j.Call.ID == sc.Call }) {
			continue
		}
		drop = append(drop, sc)
		for key := range recs {
			rows = append(rows, session.RowChange{Row: session.Row{Kind: rowEffect, Key: sc.key(key)}, Delete: true})
		}
	}
	if r.spanMoved {
		rows = append(rows, session.RowChange{Row: session.Row{Kind: rowSpan, Value: encode(s.span)}})
	}
	rows = append(rows, session.RowChange{Row: session.Row{Kind: rowEngine, Value: encode(next)}})
	ctx := r.stepContext()
	var err error
	if children != nil {
		s.mu.Unlock()
		var ids []session.ID
		ids, err = r.e.cfg.Ledger.Children(ctx, s.id)
		s.mu.Lock()
		for _, c := range ids {
			sends[c] = append(sends[c], *children)
		}
	}
	var start []session.ID
	var events []ledger.Entry
	if err == nil {
		w := ledger.Write{Entries: append(r.events.take(), ledger.Entry{Kind: kindStep, Changes: rows}), End: next.Ended}
		start, events, err = s.commit(ctx, w, creates, sends)
	}
	if err == nil {
		next.Mail = slices.DeleteFunc(s.state.Mail, func(q queued) bool { return q.Seq <= next.TakenThrough })
		s.state, s.st, r.keeps, r.done, r.spanMoved = next, r.st, nil, map[string]harness.Call{}, false
		for _, sc := range drop {
			delete(s.records, sc)
		}
		for _, id := range stops {
			s.stopJob(id)
		}
		if ended != nil {
			r.endTurn(ended.EndTurn, ended.Err)
		}
		if len(events) > 0 {
			s.logged(events)
		}
	}
	s.mu.Unlock()
	if err != nil {
		return err
	}
	for _, id := range start {
		if t, err := r.e.own(ctx, id); err != nil {
			slog.Error("session start failed", "area", telemetry.AreaRuntime, "session", id, "error", err)
		} else {
			t.mu.Unlock()
		}
	}
	return nil
}

// carryOut carries out the brain writes the last entry asks for, in the
// brain of the active registration, which it waits for: the messages a
// step keeps. A registration with no brain keeps none. It fails with the error of one that failed, which stops
// the run: the next carries them out again from its log after a backoff.
func (r *run) carryOut() error {
	ctx, s := r.stepContext(), r.s
	if len(s.state.Writes) == 0 {
		return nil
	}
	reg, err := r.registered(ctx)
	if err != nil || reg.Brain == nil {
		return err
	}
	for _, w := range s.state.Writes {
		if err := reg.Brain.SaveSessionMessages(ctx, w.Keep.Scope.Namespace, w.Keep.Session, w.Keep.ID, w.Keep.Messages); err != nil {
			return err
		}
	}
	return nil
}

// forget erases the messages the closed session kept in the brain, under
// the scope its last turn logged; none for a session that kept none. It
// stops with the brain's error, and registered's, which run it again
// before the close is told.
func (r *run) forget(ctx context.Context) error {
	ns := r.s.st.Scope.Namespace
	if len(ns) == 0 {
		return nil
	}
	reg, err := r.registered(ctx)
	if err != nil || reg.Brain == nil {
		return err
	}
	return reg.Brain.Erase(ctx, brain.Scope{Namespace: ns.ForSession(string(r.s.id))})
}

// take reports whether the state can take from its mailbox. With block
// and none there, the run suspends unless a job was lost meanwhile: the
// turn's span ends, and the session leaves memory once nothing keeps it
// (sess.evict); take reports false.
func (r *run) take(block bool) bool {
	s := r.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if !block || len(s.state.Mail) > 0 || len(s.lost()) > 0 {
		return true
	}
	r.endTurn(s.state.outcome(), s.state.Err)
	s.running = false
	s.evict()
	return false
}

// stepContext is the context a step runs in: the engine's, in its turn's
// span, so the step's spans are children of the turn's span.
func (r *run) stepContext() context.Context {
	return r.s.span.Context(r.e.ctx)
}

// wait runs fn in a step's context, which a wake that interrupts stops
// with harness.ErrInterrupted as its cause, and so does one already in the
// mailbox; a call whose append failed stops it with the ledger's error,
// and the engine's shutdown with context.Canceled. It returns fn's error,
// harness.ErrInterrupted for a step the user interrupted, and any other
// cause, which stops the run.
func (r *run) wait(fn func(ctx context.Context) error) (err, stop error) {
	ctx, cancel := context.WithCancelCause(r.stepContext())
	defer cancel(nil)
	s := r.s
	s.mu.Lock()
	s.stepCancel = cancel
	if slices.ContainsFunc(s.state.Mail, func(q queued) bool { return q.Wake.interrupts() }) {
		cancel(harness.ErrInterrupted)
	}
	s.mu.Unlock()
	err = fn(ctx)
	s.mu.Lock()
	s.stepCancel = nil
	s.mu.Unlock()
	if err := stopped(ctx); err != nil {
		return nil, err
	}
	return cmp.Or(context.Cause(ctx), err), nil
}

// stopped is why ctx, a step's, ended, unless the user interrupted it:
// the run stops then.
func stopped(ctx context.Context) error {
	if cause := context.Cause(ctx); !errors.Is(cause, harness.ErrInterrupted) {
		return cause
	}
	return nil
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

// registered is the active registration, which it waits for, with what
// the engine built for it (live). It fails with ctx's error, and with why
// what the registration configures could not be built, which it logs and
// counts: the step runs again after a backoff.
func (r *run) registered(ctx context.Context) (*harness.Registered, error) {
	reg, err := r.e.cfg.Registry.Current(ctx)
	if err != nil {
		return nil, err
	}
	out, err := r.e.live.registered(ctx, reg)
	if err != nil {
		err = fmt.Errorf("%w: %w", errUnbuilt, err)
		failed(ctx, r.s.id, "build", err)
	}
	return out, err
}

// errUnbuilt is a step that stopped because what its registration
// configures could not be built.
var errUnbuilt = errors.New("engine: the agent host's registration could not be built")

// errHook is a step that stopped because its agent host's host hook
// failed.
var errHook = errors.New("engine: the agent host's host hook failed")

// scope asks the knowledge scope of the session's turn, which the step's
// entry logs (harness.State.Scope), at the turn's first step: that of the
// registration its harness was built of (harness.TurnScope). It stops with
// the hook's error, which runs the step again.
func (r *run) scope(ctx context.Context) error {
	s := r.s
	s.mu.Lock()
	parent, ident := s.state.Parent, s.state.identity
	s.mu.Unlock()
	scope, err := harness.TurnScope(ctx, s.reg, harness.Turn{ID: string(s.id), Root: string(s.rec.Root), Parent: string(parent), Agent: ident.Agent, Specialist: ident.Specialist})
	if err != nil {
		failed(ctx, s.id, "scope", err)
		return fmt.Errorf("%w: %w", errHook, err)
	}
	r.st.Scope = scope
	return nil
}

// failed logs and counts a failure of the agent host a step needed: its
// stream was lost, or what its registration configures could not be
// built. The step runs again.
func failed(ctx context.Context, id session.ID, reason string, err error) {
	slog.Warn("the step's agent host failed; the step runs again", "area", telemetry.AreaRuntime, "session", id, "reason", reason, "error", err)
	failures, _ := telemetry.Meter().Int64Counter(telemetry.MetricAgentHostFailures, metric.WithDescription("Steps the agent host failed, which run again, by reason"))
	failures.Add(ctx, 1, metric.WithAttributes(attribute.String(telemetry.LabelReason, reason)))
}

// harness is the session's harness, in the session's tree with the
// engine's credentials, of the active registration, which it waits for,
// and the turn's mounts. The session keeps its harness while it is in
// memory: it is built again only once its MCP servers or the active
// registration changed. It fails with the harness's error, which fails
// the step, or lapses it for an expiry, and stops with registered's, and
// with an agent host that failed to give a credential, which run it
// again.
func (r *run) harness(ctx context.Context) (h *harness.Harness, bindings []mount.Binding, err, stop error) {
	s := r.s
	s.mu.Lock()
	servers, bindings, parent, ident := s.state.MCP, s.state.Mounts, s.state.Parent, s.state.identity
	s.mu.Unlock()
	registered, err := r.registered(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	if s.h == nil || registered.Registration != s.reg || !slices.EqualFunc(servers, s.mcp, func(a, b session.MCPServer) bool { return reflect.DeepEqual(a, b) }) {
		s.closeHarness()
		h, err := registered.Harness(ctx, harness.Turn{ID: string(s.id), Root: string(s.rec.Root), Parent: string(parent), Agent: ident.Agent, Specialist: ident.Specialist, MCP: servers, Credentials: r.e.creds})
		_, host := errors.AsType[*fault.EffectError](err)
		switch {
		case host || errors.Is(err, registry.ErrLost):
			failed(ctx, s.id, "credentials", err)
			return nil, nil, nil, fmt.Errorf("%w: %w", errHook, err)
		case err != nil:
			return nil, nil, err, nil
		}
		s.h, s.mcp, s.reg = h, servers, registered.Registration
	}
	return s.h, bindings, nil, nil
}

// Attributes of a turn's span.
const (
	attrTurnKind      = "tacklr.turn.kind"
	attrParentSession = "tacklr.session.parent"
)

// outcomeStopped is the outcome of a turn's span whose run stopped: the
// ledger or a brain write failed, or the engine shut down.
const outcomeStopped = "stopped"

// The engine's metrics.
const (
	metricTurnActive   = "tacklr.turn.active"
	metricTurnTotal    = "tacklr.turn.total"
	metricTurnDuration = "tacklr.turn.duration"
	metricCommitTotal  = "tacklr.commit.total"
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

// beginTurn starts the span of the turn s of the session in state st, as
// a child of the turn's trace with a link to s.Link, and makes it the
// span the turn's steps run in. Call it with s.mu held.
func (r *run) beginTurn(st *sessionState, s *starting) {
	agent, id := cmp.Or(st.Specialist, st.Agent), string(r.s.id)
	attrs := []attribute.KeyValue{
		attribute.String(telemetry.AttrGenAIOperationName, telemetry.OperationInvokeAgent),
		attribute.String(telemetry.AttrGenAIAgentName, agent),
		attribute.String(telemetry.AttrGenAIConversationID, id),
		attribute.String(attrTurnKind, string(s.Kind)),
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
	r.span = &turnSpan{ctx: ctx, span: span, labels: []attribute.KeyValue{attribute.String(telemetry.LabelAgent, agent), attribute.String(attrTurnKind, string(s.Kind))}, started: time.Now()}
	active, _ := telemetry.Meter().Int64UpDownCounter(metricTurnActive, metric.WithDescription("Agent turns running now"))
	active.Add(ctx, 1, metric.WithAttributes(r.span.labels...))
	r.s.span, r.spanMoved = telemetry.Inject(ctx), true
}

// endTurn ends the turn's span, when this run runs it, with outcome (ok,
// error, cancelled, parked, expired, stopped) and the failure that ended
// it, and counts the turn by its outcome.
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
	active, _ := telemetry.Meter().Int64UpDownCounter(metricTurnActive, metric.WithDescription("Agent turns running now"))
	active.Add(s.ctx, -1, metric.WithAttributes(s.labels...))
	ended := metric.WithAttributes(append(s.labels, attribute.String(telemetry.LabelOutcome, outcome))...)
	total, _ := telemetry.Meter().Int64Counter(metricTurnTotal, metric.WithDescription("Agent turns by outcome"))
	total.Add(s.ctx, 1, ended)
	duration, _ := telemetry.Meter().Float64Histogram(metricTurnDuration, metric.WithDescription("Agent turn duration, from its start to its end or park"), metric.WithUnit("s"))
	duration.Record(s.ctx, time.Since(s.started).Seconds(), ended)
}

// steps runs the session from its state until it suspends: it carries out
// what the last entry left pending, goes on with the running turn in a
// span of its own, then runs each step the state asks for, on the
// session's harness, and appends it; before each, it runs again the jobs
// a restart stopped, which the step that logs a call that queued them
// can bring. It returns nil once the session suspends, and why the run
// cannot go on: the ledger's or a brain write's error, or errStopped once
// the engine shuts down; then the turn's span ends as stopped, and the
// next run goes on with the turn in a span of its own.
func (r *run) steps() (err error) {
	defer func() {
		if err != nil {
			r.endTurn(outcomeStopped, nil)
		}
	}()
	if err := r.carryOut(); err != nil {
		return err
	}
	if s := r.s; s.state.Phase == phaseRunning {
		s.mu.Lock()
		r.beginTurn(s.state, &starting{Kind: turnContinue, Link: s.span})
		s.mu.Unlock()
	}
	for {
		if err := r.resume(); err != nil {
			return err
		}
		req := r.s.state.Next
		var in input
		var stop error
		switch req.Kind {
		case reqTake:
			if !r.take(req.Block) {
				return nil
			}
		case reqForget:
			if err := r.forget(r.stepContext()); err != nil {
				return err
			}
		default:
			h, bindings, err, stopped := r.harness(r.stepContext())
			if stopped == nil && err == nil && r.s.state.AskScope {
				in.Scoped, stopped = true, r.scope(r.stepContext())
			}
			switch {
			case stopped != nil:
				return stopped
			case err != nil:
				in.Err = err
			case req.Kind == reqCommit:
				in.Err = r.commit(h, req.Commit)
			case req.Kind == reqInfer:
				in.Round, in.Err = r.infer(h)
			default:
				in.Calls, in.Err, stop = r.tools(h, bindings, req.Calls)
			}
		}
		if stop != nil {
			return stop
		}
		if err := r.write(in); err != nil {
			return err
		}
		if err := r.carryOut(); err != nil {
			return err
		}
	}
}

// commit is a commit step; the commit metric counts how it ended. A
// cancel does not stop it.
func (r *run) commit(h *harness.Harness, in harness.CommitIn) error {
	st, keeps, err := h.Commit(r.stepContext(), r.st, in, r.emitter(&r.events))
	outcome := telemetry.OutcomeOK
	if err != nil {
		outcome = telemetry.OutcomeError
	} else {
		r.st, r.keeps = st, keeps
	}
	commits, _ := telemetry.Meter().Int64Counter(metricCommitTotal, metric.WithDescription("Session commits by outcome"))
	commits.Add(r.stepContext(), 1, metric.WithAttributes(attribute.String(telemetry.LabelOutcome, outcome)))
	return err
}

// infer is a model request step. An interrupt drops its reply and the
// events it made.
func (r *run) infer(h *harness.Harness) (*harness.Round, error) {
	var round *harness.Round
	var st harness.State
	var keeps []harness.Keep
	err, _ := r.wait(func(ctx context.Context) error {
		var err error
		round, st, keeps, err = h.Infer(ctx, r.st, r.emitter(&r.events))
		return err
	})
	switch {
	case errors.Is(err, harness.ErrInterrupted):
		r.events.take()
		return nil, err
	case err == nil:
		r.st, r.keeps = st, keeps
	}
	return round, err
}

// tools runs a round's calls as one step: one goroutine per call, at most
// maxToolCalls at once, except the calls that ran before. A call appends
// its entry and its events when it ran, so a step that runs again runs
// only the calls that did not; once the user interrupted it, each call
// that did not end ends interrupted (harness.Harness.RunCall). It
// returns the calls that ran, why the others did not (the interrupt, or
// the failure of the first call of the reply that failed), and why the
// run stops: the ledger's error when a call's append failed, or the
// shutdown.
func (r *run) tools(h *harness.Harness, bindings []mount.Binding, calls []harness.CallIn) ([]harness.Call, error, error) {
	s := r.s
	errs := make([]error, len(calls))
	err, stop := r.wait(func(ctx context.Context) error {
		sem := make(chan struct{}, maxToolCalls)
		var wg sync.WaitGroup
		for i, in := range calls {
			s.mu.Lock()
			_, done := r.done[in.Tool.ID]
			s.mu.Unlock()
			if done || stopped(ctx) != nil {
				continue
			}
			wg.Go(func() {
				sem <- struct{}{}
				defer func() { <-sem }()
				errs[i] = r.runCall(ctx, h, bindings, in)
			})
		}
		wg.Wait()
		return cmp.Or(errs...)
	})
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]harness.Call, 0, len(r.done))
	for _, in := range calls {
		if c, ok := r.done[in.Tool.ID]; ok {
			out = append(out, c)
		}
	}
	return out, err, stop
}

// runCall runs the call in on the session's State with the turn's
// bindings and the records of its side effects, each of which it appends
// as its own entry as the call goes, and once it ran appends its entry,
// with its input and outcome as a call row, and its events, and starts
// the jobs it queued. A call the user interrupted is logged with its
// interrupted result. It fails for a call whose step stopped meanwhile,
// which reports why, not what its tool returned, and for one whose run
// failed, which runs again with its step and fails the same way; a call
// whose agent host was lost stops the step, which runs again from its log.
func (r *run) runCall(ctx context.Context, h *harness.Harness, bindings []mount.Binding, in harness.CallIn) error {
	s := r.s
	s.mu.Lock()
	effects := s.sideEffects(effectScope{Call: in.Tool.ID}, r.appendCall)
	s.mu.Unlock()
	var b buffer
	out, logged, err := h.RunCall(ctx, r.st, bindings, in, effects, r.emitter(&b))
	if err := cmp.Or(stopped(ctx), err); err != nil {
		logged(false)
		if errors.Is(err, registry.ErrLost) {
			failed(ctx, s.id, "lost", err)
			s.mu.Lock()
			s.stepCancel(err)
			s.mu.Unlock()
		}
		return err
	}
	c := harness.Call{In: in, Out: out}
	entry := ledger.Entry{Kind: kindCall, Changes: []session.RowChange{{Row: session.Row{Kind: rowCall, Key: in.Tool.ID, Value: encode(c)}}}}
	if err := r.appendCall(ctx, append(b.take(), entry), func() { r.done[in.Tool.ID] = c }); err != nil {
		logged(false)
		return err
	}
	runs := logged(true)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, j := range out.Queued {
		s.startJob(jobRef{ID: session.ID(j.ID), Name: j.Name, Kind: jobQueued, Call: &in.Tool}, runs[j.ID])
	}
	return nil
}

// appendCall appends entries of a call, then runs appended, under s.mu.
// A failed append stops the step, and the run with it (wait).
func (r *run) appendCall(ctx context.Context, entries []ledger.Entry, appended func()) error {
	s := r.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.append(ctx, ledger.Write{Entries: entries}); err != nil {
		s.stepCancel(err)
		return err
	}
	appended()
	return nil
}
