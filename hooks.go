package tacklr

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/wire/bundle"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// serveCall runs the call the engine opens on stream s with the bundle's
// tools, by qualified name, and its source of credentials: a call of a
// tool it does not have is refused; else the tool's
// handler runs with a CallContext whose state, side effects and jobs are
// hooks on the stream; the call's end goes back to the engine, and once
// the engine logged it, the jobs the call queued run on the stream. A
// reset of the stream cancels every run's context, and nothing more is
// sent; so does the call's deadline, which the engine enforces too.
func serveCall(ctx context.Context, tools map[string]*Tool, creds credential.Credentials, s *bundleStream) {
	first, err := s.Recv()
	var open bundle.Open
	if err != nil || first.Type != bundle.TypeOpen || first.Decode(&open) != nil {
		return
	}
	ctx, cancel := context.WithCancel(telemetry.Carrier(first.Trace).Context(ctx))
	defer cancel()
	h := &hookClient{stream: s, waiting: map[uint64]chan bundle.Envelope{}, queued: map[string]func(context.Context, *JobContext) (string, error){}, cancels: map[string]context.CancelFunc{}}
	read := make(chan struct{})
	go func() {
		defer close(read)
		h.read(cancel)
	}()
	defer func() { <-read }()
	call, info := open.Call, open.Session
	tool := tools[message.QualifiedName(call.Namespace, call.Tool)]
	if tool == nil {
		h.notify(ctx, "", bundle.TypeRefused, bundle.Refused{Reason: bundle.RefusedTool})
		return
	}
	h.notify(ctx, "", bundle.TypeOpened, struct{}{})

	runCtx, stop := ctx, context.CancelFunc(func() {})
	if open.Deadline != nil {
		runCtx, stop = context.WithDeadline(ctx, *open.Deadline)
	}
	defer stop()
	runCtx, span := telemetry.StartToolSpan(runCtx, telemetry.Tool{Name: call.Tool, Namespace: call.Namespace, CallID: call.ID, Type: telemetry.ToolTypeFunction, Session: info.ID, Agent: cmp.Or(info.Specialist, info.Agent)})
	cc := &CallContext{runContext: runContext{ctx: runCtx, sessionID: info.ID, root: info.Root, creds: creds, bindings: info.Mounts, callID: call.ID, hooks: h}}
	out, err := cc.result(protect(func() (string, error) { return tool.handler(runCtx, []byte(call.Arguments), cc) }))
	if runCtx.Err() != nil {
		span.End(telemetry.OutcomeCancelled, nil)
		return
	}
	end := bundle.End{Output: out}
	if err != nil {
		span.End(telemetry.OutcomeError, err)
		end = bundle.End{Error: wireError(err)}
	} else {
		span.End(telemetry.OutcomeOK, nil)
	}
	var logged bundle.Logged
	if h.request(ctx, "", bundle.TypeEnd, end, &logged) != nil {
		return
	}
	var jobs sync.WaitGroup
	for _, key := range logged.Start {
		jobs.Go(func() { h.runJob(ctx, cc, key) })
	}
	jobs.Wait()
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

// hookClient is a bundle's side of one call stream: the requests its runs
// wait answers for, by id, and the jobs the call queued, by key, with the
// cancels of the ones that run.
type hookClient struct {
	stream *bundleStream

	mu      sync.Mutex
	sent    uint64
	waiting map[uint64]chan bundle.Envelope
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
		if stop := h.cancels[e.Job]; e.Type == bundle.TypeJobCancel && stop != nil {
			stop()
		}
		h.mu.Unlock()
	}
}

// notify sends a notification of typ for the job (empty: the call).
func (h *hookClient) notify(ctx context.Context, job, typ string, body any) {
	e := bundle.New(typ, telemetry.Inject(ctx), body)
	e.Job = job
	_ = h.stream.Send(e)
}

// request sends a request of typ for the job (empty: the call) and decodes
// the engine's result into out. It fails with the error the engine
// answers, and with ctx's once ctx ends first.
func (h *hookClient) request(ctx context.Context, job, typ string, body, out any) error {
	answer := make(chan bundle.Envelope, 1)
	h.mu.Lock()
	h.sent++
	id := h.sent
	h.waiting[id] = answer
	h.mu.Unlock()
	e := bundle.New(typ, telemetry.Inject(ctx), body)
	e.ID, e.Job = id, job
	_ = h.stream.Send(e)
	select {
	case <-ctx.Done():
		h.mu.Lock()
		delete(h.waiting, id)
		h.mu.Unlock()
		return ctx.Err()
	case got := <-answer:
		var failed bundle.Error
		if got.Type == bundle.TypeError && got.Decode(&failed) == nil {
			return errorOf(&failed)
		}
		return got.Decode(out)
	}
}

// begin is effect.begin of side effect key of run r under retry.
func (h *hookClient) begin(r *runContext, key string, retry Retry) (effectStart, error) {
	var got bundle.EffectStart
	err := h.request(r.ctx, r.job, bundle.TypeEffectBegin, bundle.EffectBegin{Key: key, Retry: wireRetry(retry)}, &got)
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
	var got bundle.Verdict
	if reqErr := h.request(r.ctx, r.job, bundle.TypeEffectFail, bundle.EffectFail{Key: key, Kind: w.Kind, Text: w.Text, Expired: w.Expired}, &got); reqErr != nil {
		return 0, reqErr
	}
	return verdict(slices.Index(verdicts[:], got.Verdict)).then(0, effectErrorOf(got.Error), err)
}

// queue is job.queue of the job key of cc's call, which runs fn once the
// call's outcome is logged, unless it ended already.
func (h *hookClient) queue(cc *CallContext, key string, fn func(context.Context, *JobContext) (string, error)) (Job, error) {
	var got bundle.Queued
	err := h.request(cc.ctx, "", bundle.TypeJobQueue, bundle.Key{Key: key}, &got)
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
	end := bundle.End{Output: out}
	if err != nil {
		end = bundle.End{Error: wireError(err)}
	}
	_ = h.request(ctx, key, bundle.TypeJobEnd, end, new(struct{}))
}
