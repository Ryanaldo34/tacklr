package tacklr

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/telemetry"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/frame"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// serveCall runs the call the engine opens on stream s with the agent host's
// tools, by qualified name, and its source of credentials: a call of a
// tool it does not have is refused; else the tool's handler runs with a
// CallContext whose state, plan, side effects, asks, children and jobs are
// hooks on the stream, and which has the user's answer when the call runs
// again with it; the call's end goes back to the engine, and once
// the engine logged it, the jobs the call queued run on the stream. A
// reset of the stream cancels every run's context, and nothing more is
// sent; so does the call's deadline, which the engine enforces too. An
// end larger than the link takes ends the call with that error.
func serveCall(ctx context.Context, tools map[string]*Tool, creds credential.Credentials, s *hostStream) {
	first, err := s.Recv(ctx)
	if err != nil {
		return
	}
	ctx, cancel := context.WithCancel(telemetry.Carrier(first.Trace).Context(ctx))
	defer cancel()
	var open agenthost.Open
	if first.Type != agenthost.TypeOpen || first.Decode(&open) != nil {
		s.violate(ctx, fmt.Sprintf("a call stream must start with an open, not %q", first.Type))
		_, _ = s.Recv(ctx)
		return
	}
	h := &hookClient{ctx: ctx, stream: s, waiting: map[uint64]chan agenthost.Envelope{}, jobs: map[string]queuedJob{}}
	read := make(chan struct{})
	go func() {
		defer close(read)
		h.read(ctx, cancel)
	}()
	defer func() { <-read }()
	call, info := open.Call, open.Session
	tool := tools[message.QualifiedName(call.Namespace, call.Tool)]
	if tool == nil {
		_ = h.notify(ctx, "", agenthost.TypeRefused, agenthost.Refused{Reason: agenthost.RefusedTool})
		return
	}

	runCtx, stop := ctx, context.CancelFunc(func() {})
	if open.Deadline != nil {
		runCtx, stop = context.WithDeadline(ctx, *open.Deadline)
	}
	defer stop()
	runCtx, span := telemetry.StartToolSpan(runCtx, telemetry.Tool{Name: call.Tool, Namespace: call.Namespace, CallID: call.ID, Type: telemetry.ToolTypeFunction, Session: info.ID, Agent: cmp.Or(info.Specialist, info.Agent)})
	cc := &CallContext{runContext: runContext{ctx: runCtx, sessionID: info.ID, root: info.Root, creds: creds, bindings: info.Mounts, callID: call.ID, hooks: h}}
	if a := open.Answer; a != nil {
		cc.answer = &session.Answer{Choice: a.Choice, Text: a.Text}
	}
	out, err := cc.ended(protect(func() (string, error) { return tool.handler(runCtx, []byte(call.Arguments), cc) }))
	if runCtx.Err() != nil {
		span.End(telemetry.OutcomeCancelled, nil)
		return
	}
	end := agenthost.End{Output: out}
	if err != nil {
		span.End(telemetry.OutcomeError, err)
		end = agenthost.End{Error: agenthost.ErrorOf(err)}
	} else {
		span.End(telemetry.OutcomeOK, nil)
	}
	var logged agenthost.Logged
	if h.end(ctx, "", agenthost.TypeEnd, end, &logged) != nil {
		return
	}
	var jobs sync.WaitGroup
	for _, key := range logged.Start {
		jobs.Go(func() { h.runJob(cc, key) })
	}
	jobs.Wait()
}

// serveMiddleware runs the invocation the engine sends on stream s with
// the middleware of the agent host's tool it names, of tools by qualified
// name: every Before of the tool for before, else each of its Afters in
// order, and answers with what they gave, or with the error of the first
// that failed. The engine then ends the stream. A first frame that is
// no invocation is a protocol violation.
func serveMiddleware(ctx context.Context, tools map[string]*Tool, s *hostStream) {
	e, err := s.Recv(ctx)
	if err != nil {
		return
	}
	ctx = telemetry.Carrier(e.Trace).Context(ctx)
	var inv agenthost.Invocation
	if e.Type != agenthost.TypeBefore && e.Type != agenthost.TypeAfter || e.Decode(&inv) != nil {
		s.violate(ctx, fmt.Sprintf("a middleware stream must start with before or after, not %q", e.Type))
		_, _ = s.Recv(ctx)
		return
	}
	name := message.QualifiedName(inv.Namespace, inv.Tool)
	var mws []Middleware
	if t := tools[name]; t != nil {
		mws = t.middleware
	}
	call := ToolInvocation{Tool: name, ID: inv.CallID, Arguments: inv.Arguments, Values: inv.Values, Todos: inv.Todos, AutoApprove: inv.AutoApprove}
	body, err := protect(func() (any, error) {
		if e.Type == agenthost.TypeAfter {
			out, err := afters(ctx, mws, call, inv.Output)
			return agenthost.Output{Output: out}, err
		}
		ins, err := befores(ctx, mws, call)
		got := agenthost.Instructions{Instructions: make([]agenthost.Instruction, len(ins))}
		for i, in := range ins {
			got.Instructions[i] = agenthost.Instruction{Kind: in.Kind.String(), Reason: in.Reason}
		}
		return got, err
	})
	_ = agenthost.Reply(s.Send, telemetry.Inject(ctx), e, body, err)
	_, _ = s.Recv(ctx)
}

// protect is run's result, or a failure for a run that panicked.
func protect[T any](run func() (T, error)) (out T, err error) {
	defer func() {
		if p := recover(); p != nil {
			var zero T
			out, err = zero, fmt.Errorf("%w: panicked: %v", ErrFailed, p)
		}
	}()
	return run()
}

// hookClient is an agent host's side of one call stream, whose context is
// ctx: the requests its runs wait answers for, by id, and the jobs the
// call queued, by key.
type hookClient struct {
	ctx    context.Context
	stream *hostStream

	mu      sync.Mutex
	sent    uint64
	waiting map[uint64]chan agenthost.Envelope
	jobs    map[string]queuedJob
}

// queuedJob is a job a call queued: its function, and the context it runs
// in from the moment it is queued, so job.cancel stops it whenever it
// comes.
type queuedJob struct {
	run    func(context.Context, *JobContext) (string, error)
	ctx    context.Context
	cancel context.CancelFunc
}

// read takes the engine's frames until the stream ends, and then cancels
// the call's context, ctx: an answer goes to the request that waits for
// it, job.cancel cancels its job, and the engine's violation cancels the
// call. Any other frame, an answer to no request or a second answer to
// one included, is a protocol violation, which cancels the call too.
func (h *hookClient) read(ctx context.Context, cancel context.CancelFunc) {
	defer cancel()
	for {
		e, err := h.stream.Recv(ctx)
		if err != nil {
			return
		}
		h.mu.Lock()
		answer, waiting := h.waiting[e.Re]
		delete(h.waiting, e.Re)
		job, queued := h.jobs[e.Job]
		h.mu.Unlock()
		var violation agenthost.Violation
		switch {
		case waiting && (e.Type == agenthost.TypeResult || e.Type == agenthost.TypeError):
			answer <- e
		case e.Type == agenthost.TypeJobCancel:
			if queued {
				job.cancel()
			}
		case e.Type == agenthost.TypeViolation && e.Decode(&violation) == nil:
			slog.WarnContext(ctx, "the engine found the agent host broke the protocol", "area", telemetry.AreaAgentHost, "violation", violation.Text)
			cancel()
		default:
			cancel()
			h.stream.violate(ctx, fmt.Sprintf("a call stream cannot take %q answering request %d", e.Type, e.Re))
		}
	}
}

// notify sends a notification of typ for the job (empty: the call). It
// fails as the stream's Send does.
func (h *hookClient) notify(ctx context.Context, job, typ string, body any) error {
	e := agenthost.New(typ, telemetry.Inject(ctx), body)
	e.Job = job
	return h.stream.Send(e)
}

// request sends a request of typ for the job (empty: the call) and decodes
// the engine's result into out. It fails with the error of its send, the
// error the engine answers, and with ctx's once ctx ends first; the
// engine's answer that comes after that is dropped.
func (h *hookClient) request(ctx context.Context, job, typ string, body, out any) error {
	answer := make(chan agenthost.Envelope, 1)
	h.mu.Lock()
	h.sent++
	id := h.sent
	h.waiting[id] = answer
	h.mu.Unlock()
	e := agenthost.New(typ, telemetry.Inject(ctx), body)
	e.ID, e.Job = id, job
	if err := h.stream.Send(e); err != nil {
		h.mu.Lock()
		delete(h.waiting, id)
		h.mu.Unlock()
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case got := <-answer:
		var failed agenthost.Error
		if got.Type == agenthost.TypeError && got.Decode(&failed) == nil {
			return failed.Err()
		}
		return got.Decode(out)
	}
}

// end sends end, the end of typ of the job (empty: the call), as request
// does; an end larger than the link takes ends the run with that error
// instead.
func (h *hookClient) end(ctx context.Context, job, typ string, end agenthost.End, out any) error {
	err := h.request(ctx, job, typ, end, out)
	if errors.Is(err, frame.ErrTooLarge) {
		err = h.request(ctx, job, typ, agenthost.End{Error: agenthost.ErrorOf(err)}, out)
	}
	return err
}

// queue is job.queue of the job key of cc's call, which runs fn once the
// call's outcome is logged, unless it ended already.
func (h *hookClient) queue(cc *CallContext, key string, fn func(context.Context, *JobContext) (string, error)) (Job, error) {
	var got agenthost.Queued
	err := h.request(cc.ctx, "", agenthost.TypeJobQueue, agenthost.Key{Key: key}, &got)
	if err == nil && !got.Ended {
		ctx, cancel := context.WithCancel(h.ctx)
		h.mu.Lock()
		h.jobs[key] = queuedJob{run: fn, ctx: ctx, cancel: cancel}
		h.mu.Unlock()
	}
	return Job{ID: got.ID, Name: key}, err
}

// runJob runs the job key of cc's call, which the engine started, and
// sends its end, unless the engine cancelled it or reset the stream. A
// start of a job the call did not queue is a protocol violation.
func (h *hookClient) runJob(cc *CallContext, key string) {
	h.mu.Lock()
	job, queued := h.jobs[key]
	h.mu.Unlock()
	if !queued {
		h.stream.violate(h.ctx, fmt.Sprintf("the engine started job %q, which the call did not queue", key))
		return
	}
	ctx, fn := job.ctx, job.run
	defer job.cancel()
	jc := &JobContext{runContext{ctx: ctx, sessionID: cc.sessionID, root: cc.root, creds: cc.creds, bindings: cc.bindings, callID: cc.callID, hooks: h, job: key}}
	out, err := jc.result(protect(func() (string, error) { return fn(ctx, jc) }))
	if ctx.Err() != nil {
		return
	}
	end := agenthost.End{Output: out}
	if err != nil {
		end = agenthost.End{Error: agenthost.ErrorOf(err)}
	}
	_ = h.end(ctx, key, agenthost.TypeJobEnd, end, new(struct{}))
}
