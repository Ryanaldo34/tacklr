package tacklr

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/ryanaldo34/tacklr/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/wire/bundle"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// bundleTools are the tools of reg's bundle that a session of its default
// agent runs, for the session info: user tools, each run in the bundle
// (newBundleTool).
func bundleTools(reg *registry.Registration, info bundle.Session) []*Tool {
	m := reg.Manifest
	agent := m.DefaultAgent()
	info.Agent = agent.Name
	var tools []*Tool
	for _, name := range agent.Tools {
		i := slices.IndexFunc(m.Tools, func(t bundle.Tool) bool { return t.QualifiedName() == name && t.Builtin == "" })
		if i >= 0 {
			tools = append(tools, newBundleTool(m.Tools[i], reg, info))
		}
	}
	return tools
}

// newBundleTool is the tool def of reg's bundle, run for the session info:
// each run of a call opens a call stream to the bundle, which runs the
// tool's handler and reaches the call's state, side effects and jobs
// through its hooks (callBundle).
func newBundleTool(def bundle.Tool, reg *registry.Registration, info bundle.Session) *Tool {
	t := &Tool{
		name:        def.Name,
		namespace:   def.Namespace,
		displayName: def.Title,
		description: def.Description,
		category:    message.ToolCategory(def.Category),
		access:      accessOf(def.Access),
		timeout:     time.Duration(def.TimeoutMS) * time.Millisecond,
		alone:       !def.Parallel,
		parameters:  def.Schema,
		strict:      def.Strict,
	}
	t.handler = func(ctx context.Context, _ json.RawMessage, cc *CallContext) (string, error) {
		return callBundle(ctx, reg, info, cc)
	}
	return t
}

// callBundle runs cc's call in reg's bundle: it opens a call stream, sends
// the call, serves the hooks of its run until the bundle ends it (a call
// of a tool the bundle refused is the unknown-tool correction), and
// returns how it ended; the stream then waits for the call's outcome to be
// logged (CallContext.logged). A ctx that ends resets the stream and
// returns ctx's error; a stream that ends before the call does fails with
// registry.ErrLost.
func callBundle(ctx context.Context, reg *registry.Registration, info bundle.Session, cc *CallContext) (string, error) {
	stream, err := reg.Open(ctx, bundle.EndpointCall)
	if err != nil {
		return "", cmp.Or(ctx.Err(), err)
	}
	r := newRoute()
	l := &callStream{stream: stream, gone: make(chan struct{}), routes: map[string]*route{"": r}}
	go l.read()
	info.AutoApprove, info.Mounts = cc.in.AutoApprove, cc.Bindings()
	open := bundle.Open{Mode: bundle.ModeRun, Session: info, Call: bundle.Call{ID: cc.in.Tool.ID, Tool: cc.in.Tool.Name, Namespace: cc.in.Tool.Namespace, Arguments: cc.in.Tool.Arguments}}
	if cc.replay {
		open.Mode = bundle.ModeReplay
	}
	if deadline, ok := ctx.Deadline(); ok {
		open.Deadline = &deadline
	}
	_ = stream.Send(bundle.New(bundle.TypeOpen, telemetry.Inject(ctx), open))
	return l.call(ctx, cc, r)
}

// callStream is the engine's side of a call stream: the bundle's frames,
// which read routes by the job they belong to (the call's own under ""),
// until the stream ends (gone, and lost says why), and the id of the
// call's end, which logged answers.
type callStream struct {
	stream *registry.Stream
	gone   chan struct{}
	lost   error

	mu     sync.Mutex
	routes map[string]*route
	end    uint64
}

// route is where the frames of the call, or of one of its jobs, go until
// done closes; the hooks of the run in flight, and the side effects it
// runs, by key.
type route struct {
	frames chan bundle.Envelope
	done   chan struct{}
	hooks  sync.WaitGroup

	mu      sync.Mutex
	effects map[string]effectRun
}

// effectRun is a side effect a run began: how it runs again, and how many
// of its attempts failed.
type effectRun struct {
	retry  Retry
	failed int
}

func newRoute() *route {
	return &route{frames: make(chan bundle.Envelope), done: make(chan struct{}), effects: map[string]effectRun{}}
}

// stop takes no more frames of the route, and waits for its hooks.
func (r *route) stop() {
	close(r.done)
	r.hooks.Wait()
}

// read reads the bundle's frames and gives each to its route, until the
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

// violate tells the bundle it broke the protocol, and ends the stream. It
// is the error the run fails with.
func (l *callStream) violate(text string) error {
	_ = l.stream.Send(bundle.New(bundle.TypeViolation, nil, bundle.Violation{Text: text}))
	slog.Warn("the bundle broke the protocol", "area", telemetry.AreaBundle, "violation", text)
	return fmt.Errorf("%w: protocol violation: %s", ErrFailed, text)
}

// call serves the frames of cc's call, which come to r, until the bundle
// ends it.
func (l *callStream) call(ctx context.Context, cc *CallContext, r *route) (string, error) {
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
			var end bundle.End
			switch {
			case e.Type == bundle.TypeEnd && e.Decode(&end) == nil:
				r.stop()
				l.mu.Lock()
				delete(l.routes, "")
				l.end = e.ID
				l.mu.Unlock()
				cc.bundle = l
				return end.Output, errorOf(end.Error)
			case e.Type == bundle.TypeOpened:
			case e.Type == bundle.TypeRefused:
				r.stop()
				l.finish(false)
				return "", errNoTool
			case !l.take(ctx, &cc.runContext, cc, r, e):
				err := l.violate(fmt.Sprintf("a call cannot send %q", e.Type))
				r.stop()
				l.finish(false)
				return "", err
			}
		}
	}
}

// logged answers the call's end once its outcome is logged (ok): with the
// keys of the jobs it queued, which run on the stream from now on, or it
// ends the stream when there are none. An outcome that is not logged
// resets it.
func (l *callStream) logged(ok bool, queued []Job) {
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
	reply := bundle.New(bundle.TypeResult, nil, bundle.Logged{Start: start})
	reply.Re = l.end
	_ = l.stream.Send(reply)
	if len(start) == 0 {
		l.finish(false)
	}
}

// job is the run of the job key of cc's call, whose id is id: once the
// call's outcome is logged it serves the job's frames until the job ends,
// which it logs with end before it answers. A cancel of ctx cancels the job
// on the stream. A run of a job whose stream is gone, or that ran before,
// fails with registry.ErrLost.
func (l *callStream) job(cc *CallContext, key, id string) JobRun {
	return func(ctx context.Context, effects Effects, emit func(session.Event), end func(string, error) error) error {
		l.mu.Lock()
		r := l.routes[key]
		l.mu.Unlock()
		if r == nil {
			return fmt.Errorf("%w: job %s ran before, and its stream ended", registry.ErrLost, id)
		}
		jc := &runContext{ctx: ctx, sessionID: cc.sessionID, root: cc.root, bindings: cc.bindings, callID: cc.callID, emit: emit, scope: id, effects: effects}
		for {
			select {
			case <-ctx.Done():
				l.leave(key, r, true)
				return context.Cause(ctx)
			case <-l.gone:
				l.leave(key, r, false)
				return l.lost
			case e := <-r.frames:
				var body bundle.End
				switch {
				case e.Type == bundle.TypeJobEnd && e.Decode(&body) == nil:
					r.hooks.Wait()
					if err := end(jc.result(body.Output, errorOf(body.Error))); err != nil {
						l.leave(key, r, true)
						return err
					}
					reply := bundle.New(bundle.TypeResult, telemetry.Inject(ctx), struct{}{})
					reply.Re, reply.Job = e.ID, key
					_ = l.stream.Send(reply)
					l.leave(key, r, false)
					return nil
				case !l.take(ctx, jc, nil, r, e):
					err := end("", l.violate(fmt.Sprintf("job %s cannot send %q", key, e.Type)))
					l.leave(key, r, false)
					return err
				}
			}
		}
	}
}

// leave ends the job key's route r: the last one ends the stream, reset
// when the job was cancelled; else a cancelled job is cancelled on the
// stream alone.
func (l *callStream) leave(key string, r *route, cancelled bool) {
	r.stop()
	l.mu.Lock()
	delete(l.routes, key)
	last := len(l.routes) == 0
	l.mu.Unlock()
	switch {
	case last:
		l.finish(cancelled)
	case cancelled:
		cancel := bundle.New(bundle.TypeJobCancel, nil, struct{}{})
		cancel.Job = key
		_ = l.stream.Send(cancel)
	}
}

// The hooks a run may use, and the ones only a call may.
var (
	runHooks  = []string{bundle.TypeEffectBegin, bundle.TypeEffectEnd, bundle.TypeEffectFail}
	callHooks = []string{bundle.TypeStateGet, bundle.TypeStateSet, bundle.TypeStateDelete, bundle.TypeJobQueue}
)

// take takes frame e of run rc, which is cc's call or, with a nil cc, a
// job of it: an update goes to the subscribers, and a hook runs in the
// background, answered once it is done. It reports false for a frame the
// run may not send.
func (l *callStream) take(ctx context.Context, rc *runContext, cc *CallContext, r *route, e bundle.Envelope) bool {
	var update bundle.Update
	switch {
	case e.Type == bundle.TypeUpdate && e.Decode(&update) == nil:
		rc.EmitUpdate(update.Message)
	case e.ID != 0 && (slices.Contains(runHooks, e.Type) || cc != nil && slices.Contains(callHooks, e.Type)):
		r.hooks.Go(func() {
			body, err := l.hook(ctx, rc, cc, r, e)
			reply := bundle.New(bundle.TypeResult, telemetry.Inject(ctx), body)
			if err != nil {
				reply = bundle.New(bundle.TypeError, telemetry.Inject(ctx), wireError(err))
			}
			reply.Re, reply.Job = e.ID, e.Job
			_ = l.stream.Send(reply)
		})
	default:
		return false
	}
	return true
}

// hook runs hook request e of run rc (cc's call, or a job of it) and is
// its result. The engine owns each rule: the call's writes and its view of
// the session's state, the side effects' records, verdicts and backoffs,
// and the jobs' queue. A backoff that ctx ends answers ctx's error, so the
// side effect runs no further attempt.
func (l *callStream) hook(ctx context.Context, rc *runContext, cc *CallContext, r *route, e bundle.Envelope) (any, error) {
	switch e.Type {
	case bundle.TypeStateGet:
		return hookOf(e, func(b bundle.Key) (any, error) {
			raw, ok := cc.view().Values[b.Key]
			return bundle.Value{Found: ok, Value: raw}, nil
		})
	case bundle.TypeStateSet:
		return hookOf(e, func(b bundle.StateSet) (any, error) {
			return struct{}{}, cc.StateSet(b.Key, b.Value)
		})
	case bundle.TypeStateDelete:
		return hookOf(e, func(b bundle.Key) (any, error) {
			cc.StateDelete(b.Key)
			return struct{}{}, nil
		})
	case bundle.TypeJobQueue:
		return hookOf(e, func(b bundle.Key) (any, error) {
			j, ended, err := cc.queue(b.Key, func(id string) JobRun { return l.job(cc, b.Key, id) })
			return bundle.Queued{ID: j.ID, Ended: ended}, err
		})
	case bundle.TypeEffectBegin:
		return hookOf(e, func(b bundle.EffectBegin) (any, error) {
			retry := retryOf(b.Retry)
			start, err := rc.startEffect(b.Key, retry)
			switch {
			case err != nil:
				return nil, err
			case start.Ended != nil:
				return bundle.EffectStart{Record: &bundle.Record{Value: start.Ended.Value, Error: wireEffect(start.Ended.Err)}}, nil
			}
			r.mu.Lock()
			r.effects[b.Key] = effectRun{retry: retry, failed: start.Failed}
			r.mu.Unlock()
			return bundle.EffectStart{Go: &bundle.Go{StableKey: start.Stable, TimeoutMS: ms(start.Timeout), Refresh: start.Refresh}}, nil
		})
	case bundle.TypeEffectFail:
		return hookOf(e, func(b bundle.EffectFail) (any, error) {
			r.mu.Lock()
			run := r.effects[b.Key]
			run.failed++
			r.effects[b.Key] = run
			r.mu.Unlock()
			v, wait, ended, err := rc.failEffect(ctx, b.Key, run.retry, run.failed, ErrorKind(b.Kind), b.Text)
			if err == nil && v == verdictRetry {
				err = sleep(ctx, wait)
			}
			if err != nil {
				return nil, err
			}
			return bundle.Verdict{Verdict: verdicts[v], Error: wireEffect(ended)}, nil
		})
	}
	return hookOf(e, func(b bundle.EffectEnd) (any, error) {
		return struct{}{}, rc.effects.Record(ctx, Effect{Key: b.Key, Value: b.Value})
	})
}

// hookOf is fn's result on the body of e, which must decode as a T.
func hookOf[T any](e bundle.Envelope, fn func(T) (any, error)) (any, error) {
	var body T
	if err := e.Decode(&body); err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrInvalid, e.Type, err)
	}
	return fn(body)
}
