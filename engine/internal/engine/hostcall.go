package engine

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/internal/wire/hostapi"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"

	"github.com/ryanaldo34/tacklr/engine/internal/brain"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/engine/internal/sandbox"
	"github.com/ryanaldo34/tacklr/internal/telemetry"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// hosted is what the engine serves the runs of an agent host's tools with,
// for one session: the registration whose agent host runs them, the
// session as its calls get it, the brain its knowledge hooks reach (nil:
// none), and the session's warm sandbox worker, which its scripts run on
// (nil: none).
type hosted struct {
	reg     *registry.Registration
	info    agenthost.Session
	brain   *brain.Engine
	sandbox *sandbox.Warm
}

// tools are the tools of the agent host that spec, the agent or specialist
// the session runs, calls, built-ins included: each runs in the agent host
// (tool).
func (h *hosted) tools(spec agenthost.Specialist) []*tool {
	var tools []*tool
	for _, name := range spec.Tools {
		i := slices.IndexFunc(h.reg.Manifest.Tools, func(t agenthost.Tool) bool { return t.QualifiedName() == name })
		if i >= 0 {
			tools = append(tools, h.tool(h.reg.Manifest.Tools[i]))
		}
	}
	return tools
}

// hostedServers are the MCP servers of reg's agent host that agent lists,
// with their static headers from its secrets, for the sessions of its
// tree, and how each one's tools' calls run again, by the server's name.
func hostedServers(reg *registry.Registration, agent agenthost.Agent) ([]session.MCPServer, map[string]agenthost.Retry) {
	var servers []session.MCPServer
	retries := map[string]agenthost.Retry{}
	for _, name := range agent.MCP {
		i := slices.IndexFunc(reg.Manifest.MCP, func(m agenthost.MCP) bool { return m.Server.Name == name })
		m := reg.Manifest.MCP[i]
		servers = append(servers, m.Config(reg.Secrets.MCP[name]))
		if m.Retry != nil {
			retries[name] = *m.Retry
		}
	}
	return servers, retries
}

// tool is the agent host's tool def: each run of a call opens a call
// stream to the agent host, which runs the tool's handler and reaches the
// call's state, plan, side effects, asks, children, jobs, knowledge and
// sandbox through its hooks (call); its middleware runs in the
// agent host too (invoke).
func (h *hosted) tool(def agenthost.Tool) *tool {
	t := &tool{
		name:        def.Name,
		namespace:   def.Namespace,
		displayName: def.Title,
		description: def.Description,
		category:    message.ToolCategory(def.Category),
		writes:      slices.Contains(def.Access, agenthost.AccessWrite),
		timeout:     agenthost.Duration(def.TimeoutMS),
		alone:       !def.Parallel,
		middleware:  def.Middleware,
		host:        h,
		parameters:  def.Schema,
		strict:      def.Strict,
	}
	t.handler = func(ctx context.Context, _ json.RawMessage, cc *callContext) (string, error) {
		return h.call(ctx, cc, def.Sandbox)
	}
	return t
}

// operationMiddleware names the span of one middleware invocation.
const operationMiddleware = "middleware"

// invoke runs one invocation of the agent host's middleware, typ with inv
// in the session, on a middleware stream of its own, in its span, and
// decodes the result into out. It fails as exchange does.
func (h *hosted) invoke(ctx context.Context, typ string, inv agenthost.Invocation, out any) error {
	inv.Session = h.info
	ctx, span := telemetry.Tracer().Start(ctx, telemetry.SpanName(operationMiddleware, typ), trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attribute.String(telemetry.AttrGenAIToolName, inv.Tool)))
	err := exchange(ctx, h.reg, agenthost.EndpointMiddleware, typ, inv, out)
	endExchange(span, err)
	return err
}

// operationHostHook names the span of one host hook request.
const operationHostHook = "host_hook"

// hostHook asks reg's agent host the host hook typ with body, on a host
// stream, in its span, and decodes the result into out. It fails as
// exchange does.
func hostHook(ctx context.Context, reg *registry.Registration, typ string, body, out any) error {
	ctx, span := telemetry.Tracer().Start(ctx, telemetry.SpanName(operationHostHook, typ), trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attribute.String(telemetry.AttrHookType, typ)))
	err := exchange(ctx, reg, agenthost.EndpointHost, typ, body, out)
	endExchange(span, err)
	return err
}

// endExchange ends the span of an exchange that ended with err.
func endExchange(span trace.Span, err error) {
	outcome := telemetry.OutcomeOK
	if err != nil {
		outcome = telemetry.OutcomeError
		span.SetStatus(codes.Error, err.Error())
	}
	span.SetAttributes(attribute.String(telemetry.AttrOutcome, outcome))
	span.End()
}

// exchange sends one request, typ with body, on a new stream of reg's at
// endpoint, and decodes the agent host's result into out. It fails with
// the error of the request's send, frame.ErrTooLarge among them, the
// error the agent host answered, ctx's error once ctx ends, and
// registry.ErrLost for a stream that cannot open or ends before its
// answer; an answer that is neither is a protocol violation, which fails
// with ErrFailed.
func exchange(ctx context.Context, reg *registry.Registration, endpoint agenthost.Endpoint, typ string, body, out any) error {
	stream, err := reg.Open(ctx, endpoint)
	if err != nil {
		return cmp.Or(ctx.Err(), err)
	}
	defer context.AfterFunc(ctx, stream.Reset)()
	defer stream.Close()
	req := agenthost.New(typ, telemetry.Inject(ctx), body)
	req.ID = 1
	if err := stream.Send(req); err != nil {
		return cmp.Or(ctx.Err(), err)
	}
	got, err := stream.Recv()
	var failed agenthost.Error
	switch {
	case err != nil:
		return cmp.Or(ctx.Err(), err)
	case got.Type == agenthost.TypeError && got.Decode(&failed) == nil:
		return failed.Err()
	case got.Type != agenthost.TypeResult || got.Re != req.ID || got.Decode(out) != nil:
		return violate(ctx, stream, fmt.Sprintf("the agent host answered %s with %q", typ, got.Type))
	}
	return nil
}

// call runs cc's call, of a tool that may use the sandbox or not, in the
// agent host: it opens a call stream, sends the call, serves the hooks of
// its run until the agent host ends it (a call of a tool the agent host
// refused is the unknown-tool correction), and returns how it ended; the
// stream then waits for the call's outcome to be logged
// (callContext.logged). A ctx that ends resets the stream and returns
// ctx's error; an open that cannot be sent fails with the send's error,
// and a stream that ends before the call does fails as its Recv.
func (h *hosted) call(ctx context.Context, cc *callContext, sandbox bool) (string, error) {
	stream, err := h.reg.Open(ctx, agenthost.EndpointCall)
	if err != nil {
		return "", cmp.Or(ctx.Err(), err)
	}
	r := newRoute()
	l := &callStream{hosted: h, callRun: &cc.runContext, tool: message.QualifiedName(cc.in.Tool.Namespace, cc.in.Tool.Name), sandboxed: sandbox, scope: cc.st.Scope, stream: stream, gone: make(chan struct{}), routes: map[string]*route{"": r}}
	go l.read()
	if err := stream.Send(agenthost.New(agenthost.TypeOpen, telemetry.Inject(ctx), opening(ctx, h.info, cc))); err != nil {
		r.stop()
		l.finish(true)
		return "", err
	}
	return l.call(ctx, cc, r)
}

// opening is the open of cc's call in the session info: run, or replay
// for a call that runs again from its log, with the user's answer to the
// question it asked, and by ctx's deadline.
func opening(ctx context.Context, info agenthost.Session, cc *callContext) agenthost.Open {
	info.AutoApprove, info.Mounts = cc.in.AutoApprove, cc.mounts()
	open := agenthost.Open{Mode: agenthost.ModeRun, Session: info, Call: agenthost.Call{ID: cc.in.Tool.ID, Tool: cc.in.Tool.Name, Namespace: cc.in.Tool.Namespace, Arguments: cc.in.Tool.Arguments}}
	if a := cc.in.Answer; a != nil && a.Option == "" {
		open.Answer = &agenthost.Answer{Choice: a.Choice, Text: a.Text}
	}
	if cc.replay {
		open.Mode = agenthost.ModeReplay
	}
	if deadline, ok := ctx.Deadline(); ok {
		open.Deadline = &deadline
	}
	return open
}

// callStream is the engine's side of a call stream of hosted, for the run
// of a call (callRun) of tool, by its qualified name, whose runs may use
// the sandbox or not (sandboxed), in a turn whose knowledge scope is
// scope, which the call's jobs use too: the agent host's frames, which
// read routes by the job they belong to (the call's own under ""), until
// the stream ends (gone, and lost says why), and the id of the call's
// end, which logged answers.
type callStream struct {
	*hosted
	callRun   *runContext
	tool      string
	sandboxed bool
	scope     brain.Scope
	stream    *registry.Stream
	gone      chan struct{}
	lost      error

	mu     sync.Mutex
	routes map[string]*route
	end    uint64
}

// route is where the frames of the call, or of one of its jobs, go until
// done closes; the hooks of the run in flight, and the side effects it
// runs, by key.
type route struct {
	frames chan agenthost.Envelope
	done   chan struct{}
	hooks  sync.WaitGroup

	mu      sync.Mutex
	effects map[string]effectRun
}

// effectRun is a side effect a run began: how it runs again, and how many
// of its attempts failed.
type effectRun struct {
	retry  agenthost.Retry
	failed int
}

func newRoute() *route {
	return &route{frames: make(chan agenthost.Envelope), done: make(chan struct{}), effects: map[string]effectRun{}}
}

// stop takes no more frames of the route, and waits for its hooks.
func (r *route) stop() {
	close(r.done)
	r.hooks.Wait()
}

// read reads the agent host's frames and gives each to its route, until the
// stream ends. A frame of no route is dropped: its run ended.
func (l *callStream) read() {
	defer close(l.gone)
	for {
		e, err := l.stream.Recv()
		if err != nil {
			l.lost = err
			return
		}
		l.mu.Lock()
		r := l.routes[e.Job]
		l.mu.Unlock()
		if r != nil {
			select {
			case r.frames <- e:
			case <-r.done:
			}
		}
	}
}

// finish ends the stream, with a reset for reset, and waits for its read.
func (l *callStream) finish(reset bool) {
	if reset {
		l.stream.Reset()
	} else {
		l.stream.Close()
	}
	<-l.gone
}

// violate tells the agent host on stream, in ctx's trace, that it broke
// the protocol and why, and logs it. It is the error the run fails with.
func violate(ctx context.Context, stream *registry.Stream, text string) error {
	_ = stream.Send(agenthost.New(agenthost.TypeViolation, telemetry.Inject(ctx), agenthost.Violation{Text: text}))
	slog.WarnContext(ctx, "the agent host broke the protocol", "area", telemetry.AreaAgentHost, "violation", text)
	return fmt.Errorf("%w: protocol violation: %s", fault.ErrFailed, text)
}

// call serves the frames of cc's call, which come to r, until the agent host
// ends it.
func (l *callStream) call(ctx context.Context, cc *callContext, r *route) (string, error) {
	for {
		select {
		case <-ctx.Done():
			r.stop()
			l.finish(true)
			return "", ctx.Err()
		case <-l.gone:
			r.stop()
			l.finish(true)
			return "", l.lost
		case e := <-r.frames:
			var end agenthost.End
			switch {
			case e.Type == agenthost.TypeEnd && e.Decode(&end) == nil:
				r.stop()
				l.mu.Lock()
				delete(l.routes, "")
				l.end = e.ID
				l.mu.Unlock()
				cc.host = l
				return end.Output, end.Error.Err()
			case e.Type == agenthost.TypeRefused:
				r.stop()
				l.finish(false)
				return "", errNoTool
			case !l.take(ctx, &cc.runContext, cc, r, e):
				err := violate(ctx, l.stream, fmt.Sprintf("a call cannot send %q", e.Type))
				r.stop()
				l.finish(false)
				return "", err
			}
		}
	}
}

// logged answers the call's end, in ctx's trace, once its outcome is
// logged (ok): with the keys of the jobs it queued, which run on the
// stream from now on, or it ends the stream when there are none. An
// outcome that is not logged, or an answer that cannot be sent, resets
// it, and the jobs then fail as their stream is gone.
func (l *callStream) logged(ctx context.Context, ok bool, queued []hostapi.Job) {
	if !ok {
		l.finish(true)
		return
	}
	start := make([]string, len(queued))
	l.mu.Lock()
	for i, j := range queued {
		start[i] = j.Name
		l.routes[j.Name] = newRoute()
	}
	l.mu.Unlock()
	reply := agenthost.New(agenthost.TypeResult, telemetry.Inject(ctx), agenthost.Logged{Start: start})
	reply.Re = l.end
	if err := l.stream.Send(reply); err != nil || len(start) == 0 {
		l.finish(err != nil)
	}
}

// job is the run of the job key of the stream's call, once the call's
// outcome is logged, in ctx, which stop stops once the ledger refuses a
// record of the job's side effects: it serves the job's frames until the
// job ends, which it logs with end before it answers, and returns end's
// error; an answer to the end that cannot be sent resets the stream. A
// cancel of ctx cancels the job on the stream. A run of a job
// whose stream is gone, or that ran before, fails with registry.ErrLost,
// without ending the job: the job runs again from its call
// (harness.replay).
func (l *callStream) job(ctx context.Context, key string, stop context.CancelCauseFunc, end func(string, error) error) error {
	c := l.callRun
	id := c.scope + "/" + key
	l.mu.Lock()
	r := l.routes[key]
	l.mu.Unlock()
	if r == nil {
		return fmt.Errorf("%w: job %s ran before, and its stream ended", registry.ErrLost, id)
	}
	jc := &runContext{ctx: ctx, sessionID: c.sessionID, root: c.root, bindings: c.bindings, callID: c.callID, emit: c.s.publish, scope: id, s: c.s, sc: effectScope{Call: c.callID, Job: key}, stop: stop}
	for {
		select {
		case <-ctx.Done():
			l.leave(ctx, key, r, true)
			return context.Cause(ctx)
		case <-l.gone:
			l.leave(ctx, key, r, false)
			return l.lost
		case e := <-r.frames:
			var body agenthost.End
			switch {
			case e.Type == agenthost.TypeJobEnd && e.Decode(&body) == nil:
				r.hooks.Wait()
				if err := end(jc.result(body.Output, body.Error.Err())); err != nil {
					l.leave(ctx, key, r, true)
					return err
				}
				reply := agenthost.New(agenthost.TypeResult, telemetry.Inject(ctx), struct{}{})
				reply.Re, reply.Job = e.ID, key
				l.leave(ctx, key, r, l.stream.Send(reply) != nil)
				return nil
			case !l.take(ctx, jc, nil, r, e):
				err := end("", violate(ctx, l.stream, fmt.Sprintf("job %s cannot send %q", key, e.Type)))
				l.leave(ctx, key, r, false)
				return err
			}
		}
	}
}

// leave ends the job key's route r, of the job's run in ctx: the last one
// ends the stream, reset when the job was cancelled; else a cancelled job
// is cancelled on the stream alone, in ctx's trace.
func (l *callStream) leave(ctx context.Context, key string, r *route, cancelled bool) {
	r.stop()
	l.mu.Lock()
	delete(l.routes, key)
	last := len(l.routes) == 0
	l.mu.Unlock()
	switch {
	case last:
		l.finish(cancelled)
	case cancelled:
		cancel := agenthost.New(agenthost.TypeJobCancel, telemetry.Inject(ctx), struct{}{})
		cancel.Job = key
		_ = l.stream.Send(cancel)
	}
}

// The hooks a run may use, the ones only a call may, and the ones the
// agent host's knowledge and sandbox turn on.
var (
	runHooks  = []string{agenthost.TypeEffectBegin, agenthost.TypeEffectEnd, agenthost.TypeEffectFail}
	callHooks = []string{
		agenthost.TypeStateGet, agenthost.TypeStateSet, agenthost.TypeStateDelete, agenthost.TypePlanGet, agenthost.TypePlanSet,
		agenthost.TypeAsk, agenthost.TypeChildrenSpawn, agenthost.TypeChildrenList, agenthost.TypeChildrenCancel, agenthost.TypeJobQueue,
	}
	knowledgeHooks = []string{agenthost.TypeKnowledgeSearch, agenthost.TypeKnowledgeOpen, agenthost.TypeKnowledgeRelated, agenthost.TypeKnowledgeSave, agenthost.TypeKnowledgeLink}
)

// allows reports whether the call's tool may use the hook typ: the
// knowledge hooks with the agent host's knowledge, and sandbox.run with
// the tool's sandbox.
func (l *callStream) allows(typ string) bool {
	return l.reg.Manifest.Knowledge != nil && slices.Contains(knowledgeHooks, typ) || l.sandboxed && typ == agenthost.TypeSandboxRun
}

// take takes frame e of run rc, which is cc's call or, with a nil cc, a
// job of it: an update goes to the subscribers, and a hook runs in the
// background, answered once it is done unless ctx, the run's, ended
// meanwhile: the run's stream is then reset, or its job cancelled, which
// ends the hook's wait in the agent host. A result larger than the link
// takes is answered with that error. It reports false for a frame the run
// may not send.
func (l *callStream) take(ctx context.Context, rc *runContext, cc *callContext, r *route, e agenthost.Envelope) bool {
	var update agenthost.Update
	switch {
	case e.Type == agenthost.TypeUpdate && e.Decode(&update) == nil:
		rc.emitUpdate(update.Message)
	case e.ID != 0 && (slices.Contains(runHooks, e.Type) || l.allows(e.Type) || cc != nil && slices.Contains(callHooks, e.Type)):
		r.hooks.Go(func() {
			body, err := l.hook(ctx, rc, cc, r, e)
			if ctx.Err() != nil {
				return
			}
			_ = agenthost.Reply(l.stream.Send, telemetry.Inject(ctx), e, body, err)
		})
	default:
		return false
	}
	return true
}

// hook runs hook request e of run rc (cc's call, or a job of it) and is
// its result. The engine owns each rule: the call's writes and its view of
// the session's state and plan, its ask, the children it starts and stops,
// the side effects' records, verdicts and backoffs, the jobs' queue, the
// knowledge scope and its rests, and the session's sandbox. A backoff
// stops once ctx ends.
func (l *callStream) hook(ctx context.Context, rc *runContext, cc *callContext, r *route, e agenthost.Envelope) (any, error) {
	switch e.Type {
	case agenthost.TypeStateGet:
		return hookOf(e, func(b agenthost.Key) (any, error) {
			raw, ok := cc.view().Values[b.Key]
			return agenthost.Value{Found: ok, Value: raw}, nil
		})
	case agenthost.TypeStateSet:
		return hookOf(e, func(b agenthost.StateSet) (any, error) {
			cc.write(stateWrite{Key: b.Key, Value: b.Value})
			return struct{}{}, nil
		})
	case agenthost.TypeStateDelete:
		return hookOf(e, func(b agenthost.Key) (any, error) {
			cc.write(stateWrite{Key: b.Key, Deleted: true})
			return struct{}{}, nil
		})
	case agenthost.TypePlanGet:
		return hookOf(e, func(struct{}) (any, error) {
			v := cc.view()
			return agenthost.Plan{Todos: v.Todos, Document: v.Document}, nil
		})
	case agenthost.TypePlanSet:
		return hookOf(e, func(b agenthost.PlanSet) (any, error) {
			return struct{}{}, cc.setPlan(b.Plan, b.Effect)
		})
	case agenthost.TypeAsk:
		return hookOf(e, func(b agenthost.Question) (any, error) {
			return struct{}{}, cc.ask(session.QuestionAsk{Text: b.Text, Choices: b.Choices})
		})
	case agenthost.TypeChildrenSpawn:
		return hookOf(e, func(b agenthost.Spawn) (any, error) {
			return cc.spawn(b)
		})
	case agenthost.TypeChildrenList:
		return hookOf(e, func(struct{}) (any, error) {
			return agenthost.Children{Running: append([]hostapi.Job{}, cc.in.Running...)}, nil
		})
	case agenthost.TypeChildrenCancel:
		return hookOf(e, func(b agenthost.ChildID) (any, error) {
			return struct{}{}, cc.cancelChild(b.ID)
		})
	case agenthost.TypeJobQueue:
		return hookOf(e, func(b agenthost.Key) (any, error) {
			j, ended, err := cc.queue(b.Key)
			return agenthost.Queued{ID: j.ID, Ended: ended}, err
		})
	case agenthost.TypeEffectBegin:
		return hookOf(e, func(b agenthost.EffectBegin) (any, error) {
			start, err := rc.startEffect(b.Key, b.Retry)
			switch {
			case err != nil:
				return nil, err
			case start.Ended != nil:
				return agenthost.EffectStart{Record: &agenthost.Record{Value: start.Ended.Value, Error: agenthost.EffectErrorOf(start.Ended.Err)}}, nil
			}
			r.mu.Lock()
			r.effects[b.Key] = effectRun{retry: b.Retry, failed: start.Failed}
			r.mu.Unlock()
			return agenthost.EffectStart{Go: &agenthost.Go{StableKey: start.Stable, TimeoutMS: int(start.Timeout / time.Millisecond), Refresh: start.Refresh}}, nil
		})
	case agenthost.TypeKnowledgeSearch:
		return scoped(l, e, func(scope brain.Scope, b agenthost.Search) (any, error) { return l.search(ctx, cc, scope, b) })
	case agenthost.TypeKnowledgeOpen:
		return scoped(l, e, func(scope brain.Scope, b agenthost.Ref) (any, error) { return l.open(ctx, scope, b) })
	case agenthost.TypeKnowledgeRelated:
		return scoped(l, e, func(scope brain.Scope, b agenthost.Related) (any, error) { return l.related(ctx, cc, scope, b) })
	case agenthost.TypeKnowledgeSave:
		return scoped(l, e, func(scope brain.Scope, b agenthost.Save) (any, error) { return l.save(ctx, scope, b) })
	case agenthost.TypeKnowledgeLink:
		return scoped(l, e, func(scope brain.Scope, b agenthost.Link) (any, error) { return l.link(ctx, scope, b) })
	case agenthost.TypeSandboxRun:
		return hookOf(e, func(b agenthost.Script) (any, error) { return l.run(ctx, rc, b) })
	case agenthost.TypeEffectFail:
		return hookOf(e, func(b agenthost.EffectFail) (any, error) {
			r.mu.Lock()
			run := r.effects[b.Key]
			run.failed++
			r.effects[b.Key] = run
			r.mu.Unlock()
			v, wait, ended, err := rc.failEffect(ctx, b.Key, run.retry, run.failed, fault.Kind(b.Kind), b.Text)
			if err == nil && v == agenthost.VerdictRetry {
				err = fault.Sleep(ctx, wait)
			}
			if err != nil {
				return nil, err
			}
			return agenthost.Verdict{Verdict: v, Error: agenthost.EffectErrorOf(ended)}, nil
		})
	}
	return hookOf(e, func(b agenthost.EffectEnd) (any, error) {
		return struct{}{}, rc.record(ctx, effect{Key: b.Key, Value: b.Value})
	})
}

// knowledgeRequest is the body of a knowledge hook.
type knowledgeRequest interface {
	agenthost.Search | agenthost.Ref | agenthost.Related | agenthost.Save | agenthost.Link
}

// scoped is fn's result on the knowledge request of e, a T, in the
// session's scope that the request's namespace narrows.
func scoped[T knowledgeRequest](l *callStream, e agenthost.Envelope, fn func(brain.Scope, T) (any, error)) (any, error) {
	return hookOf(e, func(b T) (any, error) {
		var narrowing knowledge.Namespace
		switch b := any(b).(type) {
		case agenthost.Search:
			narrowing = b.Namespace
		case agenthost.Ref:
			narrowing = b.Namespace
		case agenthost.Related:
			narrowing = b.Namespace
		case agenthost.Save:
			narrowing = b.Namespace
		case agenthost.Link:
			narrowing = b.Namespace
		}
		scope, err := l.knowledge(narrowing)
		if err != nil {
			return nil, err
		}
		return fn(scope, b)
	})
}

// hookOf is fn's result on the body of e, which must decode as a T.
func hookOf[T any](e agenthost.Envelope, fn func(T) (any, error)) (any, error) {
	var body T
	if err := e.Decode(&body); err != nil {
		return nil, fmt.Errorf("%w: %s: %w", fault.ErrInvalid, e.Type, err)
	}
	return fn(body)
}
