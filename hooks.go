package tacklr

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// serveCall runs the call the engine opens on stream s with the agent host's
// tools, by qualified name, and its source of credentials: a call of a
// tool it does not have is refused; else the tool's handler runs with a
// CallContext whose state, plan, side effects, asks, children and jobs are
// hooks on the stream, and which has the user's answer when the call runs
// again with it; the call's end goes back to the engine, and once
// the engine logged it, the jobs the call queued run on the stream. A
// reset of the stream cancels every run's context, and nothing more is
// sent; so does the call's deadline, which the engine enforces too.
func serveCall(ctx context.Context, tools map[string]*Tool, creds credential.Credentials, s *hostStream) {
	first, err := s.Recv()
	var open agenthost.Open
	if err != nil || first.Type != agenthost.TypeOpen || first.Decode(&open) != nil {
		return
	}
	ctx, cancel := context.WithCancel(telemetry.Carrier(first.Trace).Context(ctx))
	defer cancel()
	h := &hookClient{stream: s, waiting: map[uint64]chan agenthost.Envelope{}, queued: map[string]func(context.Context, *JobContext) (string, error){}, cancels: map[string]context.CancelFunc{}}
	read := make(chan struct{})
	go func() {
		defer close(read)
		h.read(cancel)
	}()
	defer func() { <-read }()
	call, info := open.Call, open.Session
	tool := tools[message.QualifiedName(call.Namespace, call.Tool)]
	if tool == nil {
		h.notify(ctx, "", agenthost.TypeRefused, agenthost.Refused{Reason: agenthost.RefusedTool})
		return
	}
	h.notify(ctx, "", agenthost.TypeOpened, struct{}{})

	runCtx, stop := ctx, context.CancelFunc(func() {})
	if open.Deadline != nil {
		runCtx, stop = context.WithDeadline(ctx, *open.Deadline)
	}
	defer stop()
	runCtx, span := telemetry.StartToolSpan(runCtx, telemetry.Tool{Name: call.Tool, Namespace: call.Namespace, CallID: call.ID, Type: telemetry.ToolTypeFunction, Session: info.ID, Agent: cmp.Or(info.Specialist, info.Agent)})
	cc := &CallContext{runContext: runContext{ctx: runCtx, sessionID: info.ID, root: info.Root, creds: creds, bindings: info.Mounts, callID: call.ID, hooks: h}}
	if a := open.Answer; a != nil {
		cc.in.Answer = &session.Answer{Choice: a.Choice, Text: a.Text}
	}
	out, err := cc.ended(protect(func() (string, error) { return tool.handler(runCtx, []byte(call.Arguments), cc) }))
	if runCtx.Err() != nil {
		span.End(telemetry.OutcomeCancelled, nil)
		return
	}
	end := agenthost.End{Output: out}
	if err != nil {
		span.End(telemetry.OutcomeError, err)
		end = agenthost.End{Error: wireError(err)}
	} else {
		span.End(telemetry.OutcomeOK, nil)
	}
	var logged agenthost.Logged
	if h.request(ctx, "", agenthost.TypeEnd, end, &logged) != nil {
		return
	}
	var jobs sync.WaitGroup
	for _, key := range logged.Start {
		jobs.Go(func() { h.runJob(ctx, cc, key) })
	}
	jobs.Wait()
}

// serveMiddleware runs the invocation the engine sends on stream s with
// the middleware of the agent host's tool it names, of tools by qualified
// name: every Before of the tool for before, else each of its Afters in
// order, and answers with what they gave, or with the error of the first
// that failed. The engine then ends the stream.
func serveMiddleware(ctx context.Context, tools map[string]*Tool, s *hostStream) {
	e, err := s.Recv()
	var inv agenthost.Invocation
	if err != nil || e.Decode(&inv) != nil {
		return
	}
	ctx = telemetry.Carrier(e.Trace).Context(ctx)
	name := message.QualifiedName(inv.Namespace, inv.Tool)
	var mws []Middleware
	if t := tools[name]; t != nil {
		mws = t.middleware
	}
	call := ToolInvocation{Tool: name, ID: inv.CallID, Arguments: inv.Arguments, State: State{Values: inv.Values, Todos: todosOf(inv.Todos)}, AutoApprove: inv.AutoApprove}
	var body any
	if e.Type == agenthost.TypeBefore {
		var ins []Instruction
		ins, err = befores(ctx, mws, call)
		got := agenthost.Instructions{Instructions: make([]agenthost.Instruction, len(ins))}
		for i, in := range ins {
			got.Instructions[i] = agenthost.Instruction{Kind: in.Kind.String(), Reason: in.Reason}
		}
		body = got
	} else {
		var out string
		out, err = afters(ctx, mws, call, inv.Output)
		body = agenthost.Output{Output: out}
	}
	reply := agenthost.New(agenthost.TypeResult, telemetry.Inject(ctx), body)
	if err != nil {
		reply = agenthost.New(agenthost.TypeError, telemetry.Inject(ctx), wireError(err))
	}
	reply.Re = e.ID
	_ = s.Send(reply)
	_, _ = s.Recv()
}

// protect is run's result, or a failure for a run that panicked.
func protect(run func() (string, error)) (out string, err error) {
	defer func() {
		if p := recover(); p != nil {
			out, err = "", fmt.Errorf("%w: the tool panicked: %v", ErrFailed, p)
		}
	}()
	return run()
}

// hookClient is an agent host's side of one call stream: the requests its runs
// wait answers for, by id, and the jobs the call queued, by key, with the
// cancels of the ones that run.
type hookClient struct {
	stream *hostStream

	mu      sync.Mutex
	sent    uint64
	waiting map[uint64]chan agenthost.Envelope
	queued  map[string]func(context.Context, *JobContext) (string, error)
	cancels map[string]context.CancelFunc
}

// read takes the engine's frames: an answer goes to the request that waits
// for it, and job.cancel cancels its job. Once the stream ends it cancels
// the call's context.
func (h *hookClient) read(cancel context.CancelFunc) {
	defer cancel()
	for {
		e, err := h.stream.Recv()
		if err != nil {
			return
		}
		h.mu.Lock()
		if answer, ok := h.waiting[e.Re]; ok {
			answer <- e
			delete(h.waiting, e.Re)
		}
		if stop := h.cancels[e.Job]; e.Type == agenthost.TypeJobCancel && stop != nil {
			stop()
		}
		h.mu.Unlock()
	}
}

// notify sends a notification of typ for the job (empty: the call).
func (h *hookClient) notify(ctx context.Context, job, typ string, body any) {
	e := agenthost.New(typ, telemetry.Inject(ctx), body)
	e.Job = job
	_ = h.stream.Send(e)
}

// request sends a request of typ for the job (empty: the call) and decodes
// the engine's result into out. It fails with the error the engine
// answers, and with ctx's once ctx ends first.
func (h *hookClient) request(ctx context.Context, job, typ string, body, out any) error {
	answer := make(chan agenthost.Envelope, 1)
	h.mu.Lock()
	h.sent++
	id := h.sent
	h.waiting[id] = answer
	h.mu.Unlock()
	e := agenthost.New(typ, telemetry.Inject(ctx), body)
	e.ID, e.Job = id, job
	_ = h.stream.Send(e)
	select {
	case <-ctx.Done():
		h.mu.Lock()
		delete(h.waiting, id)
		h.mu.Unlock()
		return ctx.Err()
	case got := <-answer:
		var failed agenthost.Error
		if got.Type == agenthost.TypeError && got.Decode(&failed) == nil {
			return errorOf(&failed)
		}
		return got.Decode(out)
	}
}

// begin is effect.begin of side effect key of run r under retry.
func (h *hookClient) begin(r *runContext, key string, retry Retry) (effectStart, error) {
	var got agenthost.EffectStart
	err := h.request(r.ctx, r.job, agenthost.TypeEffectBegin, agenthost.EffectBegin{Key: key, Retry: wireRetry(retry)}, &got)
	switch {
	case err != nil:
		return effectStart{}, err
	case got.Record != nil:
		return effectStart{Ended: &Effect{Key: key, Value: got.Record.Value, Err: effectErrorOf(got.Record.Error)}}, nil
	}
	return effectStart{Stable: got.Go.StableKey, Timeout: duration(got.Go.TimeoutMS), Refresh: got.Go.Refresh}, nil
}

// fail is effect.fail of side effect key of run r, whose attempt failed
// with err: the engine logs it and decides what follows (verdict.then),
// after the backoff when it runs again.
func (h *hookClient) fail(r *runContext, key string, err error) (time.Duration, error) {
	w := wireError(err)
	var got agenthost.Verdict
	if reqErr := h.request(r.ctx, r.job, agenthost.TypeEffectFail, agenthost.EffectFail{Key: key, Kind: w.Kind, Text: w.Text, Expired: w.Expired}, &got); reqErr != nil {
		return 0, reqErr
	}
	return verdict(slices.Index(verdicts[:], got.Verdict)).then(0, effectErrorOf(got.Error), err)
}

// queue is job.queue of the job key of cc's call, which runs fn once the
// call's outcome is logged, unless it ended already.
func (h *hookClient) queue(cc *CallContext, key string, fn func(context.Context, *JobContext) (string, error)) (Job, error) {
	var got agenthost.Queued
	err := h.request(cc.ctx, "", agenthost.TypeJobQueue, agenthost.Key{Key: key}, &got)
	if err == nil && !got.Ended {
		h.mu.Lock()
		h.queued[key] = fn
		h.mu.Unlock()
	}
	return Job{ID: got.ID, Name: key}, err
}

// runJob runs the job key of cc's call, which the engine started, and
// sends its end, unless the engine cancelled it or reset the stream.
func (h *hookClient) runJob(ctx context.Context, cc *CallContext, key string) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	h.mu.Lock()
	fn := h.queued[key]
	h.cancels[key] = cancel
	h.mu.Unlock()
	jc := &JobContext{runContext{ctx: ctx, sessionID: cc.sessionID, root: cc.root, creds: cc.creds, bindings: cc.bindings, callID: cc.callID, hooks: h, job: key}}
	out, err := jc.result(protect(func() (string, error) { return fn(ctx, jc) }))
	if ctx.Err() != nil {
		return
	}
	end := agenthost.End{Output: out}
	if err != nil {
		end = agenthost.End{Error: wireError(err)}
	}
	_ = h.request(ctx, key, agenthost.TypeJobEnd, end, new(struct{}))
}
