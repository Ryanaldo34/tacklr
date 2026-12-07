package tacklr

import (
	"cmp"
	"context"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"slices"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/engine/registry"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
	"github.com/ryanaldo34/tacklr/telemetry/credtrace"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// ToolRunner runs one session's tool calls: its tools with their
// middleware, the turn they run for (the session, its root and the host's
// Credentials) and the resources its tools keep open for the session. It
// holds no State and no model: each RunCall takes the session's State.
// A Harness is a ToolRunner with the session's model; NewToolRunner
// builds one alone.
type ToolRunner struct {
	turn Turn
	// label names the session's agent in telemetry.
	label       string
	tools       []*Tool
	specialists []string
	resources   *resources
}

// NewToolRunner is the runner of turn's session with tools, whose
// spawn_specialist may start specialists, by name; label names the
// session's agent in telemetry. Root defaults to the session.
func NewToolRunner(turn Turn, label string, tools []*Tool, specialists ...string) *ToolRunner {
	turn.Root, turn.Credentials = cmp.Or(turn.Root, turn.ID), credtrace.Credentials(turn.Credentials)
	return &ToolRunner{turn: turn, label: label, tools: tools, specialists: specialists, resources: &resources{}}
}

// Close closes the resources the session's tools keep open.
func (r *ToolRunner) Close() {
	r.resources.close()
}

func (r *ToolRunner) findTool(tc message.ToolCall) *Tool {
	i := slices.IndexFunc(r.tools, func(t *Tool) bool { return t.name == tc.Name && t.namespace == tc.Namespace })
	if i < 0 {
		return nil
	}
	return r.tools[i]
}

// present is tc as clients see it: with its tool's Category and Title.
// Name stays programmatic.
func (r *ToolRunner) present(tc message.ToolCall) message.ToolCall {
	if tool := r.findTool(tc); tool != nil {
		tc.Category, tc.Title = tool.category, tool.title(tc.Arguments)
	}
	return tc
}

// result streams the result content of tc, failed or not, and returns
// its message for the round.
func (r *ToolRunner) result(emit func(session.Event), tc message.ToolCall, content string, failed bool) *message.Message {
	presented := r.present(tc)
	presented.Failed = failed
	emit(session.Event{Type: session.EventToolResult, MessageID: tc.ID, Content: content, ToolCalls: []message.ToolCall{presented}})
	return &message.Message{Role: message.RoleTool, ToolCallID: tc.ID, Content: content}
}

// failure streams err as the failed result of tc, named by its tool, and
// returns its message for the round. Every failed result the model sees
// is named here.
func (r *ToolRunner) failure(emit func(session.Event), tc message.ToolCall, err error) *message.Message {
	return r.result(emit, tc, message.QualifiedName(tc.Namespace, tc.Name)+": "+err.Error(), true)
}

// RunCall is the Tool step: the run of the call in, on the session's State
// st with the turn's mounts, and with its side effects as the session's
// log holds them (SideEffect). A call whose specialist ended (in.JobEnd)
// is done with its output. Any other call runs once its middleware lets
// it (Middleware): one it asks permission for, or ask_user's, asks its
// user first, and runs again with the answer (in.Answer). The outcome is
// how the run ended: the call's result, its ask, or the specialist it
// waits on, with the instruction its middleware gave it, and what it
// writes, starts, queues and stops; and its Logged, which the runtime
// calls once it logged the outcome, or will not, for the runs of the jobs
// it queued. A call that fails did none of it: its outcome keeps only the
// user's always-answer (a permission write), which comes from the user,
// not the tool. It changes no State: Commit applies the writes once the
// call is done. A call whose ctx the user interrupted (ErrInterrupted)
// fails with it, without running when it was interrupted before it ran.
// It fails, and the call has no outcome, with credential.ErrExpired for a
// tool that ended with the user's credentials lapsed, and with
// registry.ErrLost for a bundle tool whose bundle was lost: the call runs
// again on a new stream.
func (r *ToolRunner) RunCall(ctx context.Context, st State, bindings []mount.Binding, in CallIn, effects Effects, emit func(session.Event)) (CallOut, Logged, error) {
	tc := in.Tool
	if end := in.JobEnd; end != nil {
		return CallOut{Result: r.result(emit, tc, end.Output, end.Failed)}, noJobs, nil
	}
	toolType := telemetry.ToolTypeFunction
	if tc.Namespace != "" {
		toolType = telemetry.ToolTypeExtension
	}
	ctx, span := telemetry.StartToolSpan(ctx, telemetry.Tool{Name: tc.Name, Namespace: tc.Namespace, CallID: tc.ID, Type: toolType, Session: r.turn.ID, Agent: r.label})
	tool := r.findTool(tc)
	callCtx := ctx
	if tool != nil && tool.timeout > 0 {
		var cancel context.CancelFunc
		callCtx, cancel = context.WithTimeout(ctx, tool.timeout)
		defer cancel()
	}
	cc := r.callContext(callCtx, in, st, bindings, effects, emit)
	output, rewritten, err := "", false, interrupted(ctx)
	if err == nil {
		output, rewritten, err = r.runTool(callCtx, tool, cc)
		err = cmp.Or(interrupted(ctx), err)
	}
	if err != nil && ctx.Err() == nil && errors.Is(callCtx.Err(), context.DeadlineExceeded) {
		err = Correctionf(ErrInvalid, "timed out after %s. Retry with a smaller request, fewer URLs, or a narrower search", tool.timeout)
	}
	out := cc.out
	attrs := []attribute.KeyValue{attribute.Bool(telemetry.AttrToolRewritten, rewritten), attribute.String(telemetry.AttrToolInstruction, out.Instruction.Kind.String())}
	if out.Instruction.Reason != "" {
		telemetry.EmitEvent(ctx, telemetry.EventToolInstruction, attribute.String(telemetry.EventAttrReason, out.Instruction.Reason))
	}
	switch {
	case errors.Is(err, credential.ErrExpired):
		span.End(telemetry.OutcomeExpired, err, attrs...)
		return CallOut{}, cc.logged(nil), err
	case errors.Is(err, registry.ErrLost):
		span.End(telemetry.OutcomeLost, err, attrs...)
		return CallOut{}, cc.logged(nil), err
	case err != nil:
		span.End(telemetry.OutcomeError, err, attrs...)
		return CallOut{Result: r.failure(emit, tc, err), Instruction: out.Instruction, Writes: callWrites{Permissions: out.Writes.Permissions}}, cc.logged(nil), nil
	case out.Ask != nil:
		out.Ask.CallID = tc.ID
		parks, _ := telemetry.Meter().Int64Counter("tacklr.park.total", metric.WithDescription("Tool calls that asked their user, by the kind of ask"))
		parks.Add(ctx, 1, metric.WithAttributes(attribute.String(telemetry.LabelAgent, r.label), attribute.String("kind", out.Ask.Kind())))
		span.End(telemetry.OutcomeParked, nil, attrs...)
	case out.Await != "":
		span.End(telemetry.OutcomeOK, nil, attrs...)
	default:
		span.End(telemetry.OutcomeOK, nil, attrs...)
		out.Result = r.result(emit, tc, output, false)
	}
	return out, cc.logged(out.Queued), nil
}

// errNoTool is the correction of a call to a tool the agent does not
// have, or whose bundle refused it.
var errNoTool = Correctionf(ErrNotFound, "not found. That is not a registered tool. Use a name from the available tools")

// interrupted is ErrInterrupted once the user interrupted ctx, else nil.
func interrupted(ctx context.Context) error {
	if errors.Is(context.Cause(ctx), ErrInterrupted) {
		return ErrInterrupted
	}
	return nil
}

// callContext is the CallContext of a run of the call in on st, in ctx,
// with the turn's bindings and the call's side effects.
func (r *ToolRunner) callContext(ctx context.Context, in CallIn, st State, bindings []mount.Binding, effects Effects, emit func(session.Event)) *CallContext {
	return &CallContext{
		runContext:  runContext{ctx: ctx, sessionID: r.turn.ID, root: r.turn.Root, creds: r.turn.Credentials, bindings: bindings, callID: in.Tool.ID, emit: emit, scope: r.turn.ID + "/" + in.Tool.ID, resources: r.resources, effects: effects},
		in:          in,
		st:          st,
		specialists: r.specialists,
	}
}

// Replay runs the tool of the call tc again, after a restart or a lost
// bundle stream stopped jobs it queued (CallContext.Queue), on st with the
// turn's bindings and the records of the call's side effects as the
// session's log holds them: each side effect returns its record, one
// without a record fails with ErrInvalid without running, and the tool's
// result, writes and events are dropped. It is the runs of the jobs the
// tool queued, by id; none for a tool the agent no longer has. It fails
// with registry.ErrLost when a bundle tool's bundle was lost.
func (r *ToolRunner) Replay(ctx context.Context, st State, bindings []mount.Binding, tc message.ToolCall, recorded map[string]Effect) (map[string]JobRun, error) {
	tool := r.findTool(tc)
	if tool == nil {
		return nil, nil
	}
	cc := r.callContext(ctx, CallIn{Tool: tc}, st, bindings, Effects{Recorded: recorded}, func(session.Event) {})
	cc.replay = true
	if _, err := tool.handler(ctx, []byte(tc.Arguments), cc); errors.Is(err, registry.ErrLost) {
		return nil, err
	}
	return cc.logged(cc.out.Queued)(true), nil
}

// runTool runs cc's call of tool once the harness's rules and the tool's
// middleware let it, and is its output and whether an After rewrote it.
// A call to no tool, and a write before the session has a plan (the
// planning lock, which specialist sessions skip), fail for the model to
// correct. A call its user answered skips the Befores, and an
// always-answer is remembered with the call's writes; any other call runs
// each Before, and decide gives what the harness does with it. A call
// that asks has its ask on cc's outcome; the instruction is kept there.
// A side effect that failed the call (SideEffect) makes its error the
// call's, whatever the tool returned. Once the tool returned its output,
// each After runs on it, in order.
func (r *ToolRunner) runTool(ctx context.Context, tool *Tool, cc *CallContext) (string, bool, error) {
	tc := cc.in.Tool
	switch {
	case tool == nil:
		return "", false, errNoTool
	case r.turn.Specialist == "" && tool.access.Allows(WritePermission) && len(cc.st.Todos) == 0:
		return "", false, Correctionf(ErrInvalid, "write tools are locked until create_plan establishes a todo list")
	}
	name := tool.qualifiedName()
	call := ToolInvocation{Tool: name, ID: tc.ID, Arguments: tc.Arguments, State: cc.st, AutoApprove: cc.in.AutoApprove}
	answer, note := cc.st.Permissions[name], ""
	var ins []Instruction
	if ans := cc.in.Answer; ans != nil {
		answer, note = ans.Option, ans.Text
		if answer == session.AllowAlways || answer == session.RejectAlways {
			cc.out.Writes.Permissions = append(cc.out.Writes.Permissions, permissionWrite{Tool: name, Option: answer})
		}
		if answer != "" {
			cc.out.Instruction = Ask("")
		}
	} else if answer != session.RejectAlways {
		for _, m := range tool.middleware {
			if m.Before == nil {
				continue
			}
			got, err := m.Before(ctx, call)
			if err != nil {
				return "", false, err
			}
			ins = append(ins, got)
		}
	}
	won, err := decide(ins, answer, note)
	if cc.in.Answer == nil {
		cc.out.Instruction = won
	}
	switch {
	case err != nil:
		return "", false, err
	case won.Kind == InstructAsk:
		cc.out.Ask = &session.Ask{Permission: &session.PermissionAsk{Tool: name, Title: tool.title(tc.Arguments), Reason: won.Reason}}
		return "", false, nil
	}
	output, err := tool.handler(ctx, []byte(tc.Arguments), cc)
	if fatal := cc.failure(); fatal != nil {
		return "", false, fatal
	}
	if err != nil || cc.out.Await != "" || cc.out.Ask != nil {
		return "", false, err
	}
	call.State = cc.view()
	rewritten := false
	for _, m := range tool.middleware {
		if m.After == nil {
			continue
		}
		next, err := m.After(ctx, call, output)
		if err != nil {
			return "", false, err
		}
		rewritten, output = rewritten || next != output, next
	}
	return output, rewritten, nil
}

// resources are what a session's tools keep open for the session's life,
// by key and type; the runner closes them when it closes. The sandbox
// tools' warm sandbox is the first.
type resources struct {
	mu   sync.Mutex
	open map[resourceKey]io.Closer
}

// resourceKey names a resource: its key and its type.
type resourceKey struct {
	name string
	typ  reflect.Type
}

// Resource is what the session's tools keep open as a T under key: the one
// open already, else the one open makes, which stays open until the
// session's runner closes. It fails with open's error, and keeps nothing
// then.
func Resource[T io.Closer](rc RunContext, key string, open func() (T, error)) (T, error) {
	r := rc.run().resources
	r.mu.Lock()
	defer r.mu.Unlock()
	k := resourceKey{name: key, typ: reflect.TypeFor[T]()}
	if c, ok := r.open[k].(T); ok {
		return c, nil
	}
	c, err := open()
	if err != nil {
		return c, err
	}
	if r.open == nil {
		r.open = map[resourceKey]io.Closer{}
	}
	r.open[k] = c
	return c, nil
}

// close closes every resource, and forgets them.
func (r *resources) close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, c := range r.open {
		if err := c.Close(); err != nil {
			slog.Warn("session resource close failed", "area", telemetry.AreaHarness, "resource", key.name, "error", err)
		}
	}
	r.open = nil
}
