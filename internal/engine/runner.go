package engine

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

func (r *harness) findTool(tc message.ToolCall) *tool {
	i := slices.IndexFunc(r.tools, func(t *tool) bool { return t.name == tc.Name && t.namespace == tc.Namespace })
	if i < 0 {
		return nil
	}
	return r.tools[i]
}

// present is tc as clients see it: with its tool's Category and Title.
// Name stays programmatic.
func (r *harness) present(tc message.ToolCall) message.ToolCall {
	if tool := r.findTool(tc); tool != nil {
		tc.Category, tc.Title = tool.category, tool.title(tc.Arguments)
	}
	return tc
}

// result streams the result content of tc, failed or not, and returns
// its message for the round.
func (r *harness) result(emit func(session.Event), tc message.ToolCall, content string, failed bool) *message.Message {
	presented := r.present(tc)
	presented.Failed = failed
	emit(session.Event{Type: session.EventToolResult, MessageID: tc.ID, Content: content, ToolCalls: []message.ToolCall{presented}})
	return &message.Message{Role: message.RoleTool, ToolCallID: tc.ID, Content: content}
}

// failure streams err as the failed result of tc, named by its tool, and
// returns its message for the round. Every failed result the model sees
// is named here.
func (r *harness) failure(emit func(session.Event), tc message.ToolCall, err error) *message.Message {
	return r.result(emit, tc, message.QualifiedName(tc.Namespace, tc.Name)+": "+err.Error(), true)
}

// runCall is the Tool step: the run of the call in, on the session's
// State st with the turn's mounts, and with the records of its side
// effects that s keeps, which it logs as they end (SideEffect); stop
// stops the step once the ledger refuses one. A call whose specialist
// ended (in.JobEnd) is done with its output. Any other call runs once its
// middleware lets it (middleware): one it asks permission for, or
// ask_user's, asks its user first, and runs again with the answer
// (in.Answer). The outcome is how the run ended: the call's result, its
// ask, or the specialist it waits on, with the instruction its middleware
// gave it, and what it writes, starts, queues and stops; and the agent
// host's call stream once the agent host ended the call, which waits for
// the outcome to be logged and then runs the jobs it queued
// (callStream.logged); nil for any other call. A call that fails did none
// of it: its outcome keeps only the user's always-answer (a permission
// write), which comes from the user, not the tool. It changes no State:
// Commit applies the writes once the call is done. A call whose ctx the
// user interrupted (errInterrupted) fails with it, without running when it
// was interrupted before it ran. It fails, and the call has no outcome,
// with credential.ErrExpired for a tool that ended with the user's
// credentials lapsed, and with registry.ErrLost for an agent host tool
// whose agent host was lost: the call runs again on a new stream.
func (r *harness) runCall(ctx context.Context, s *sess, stop context.CancelCauseFunc, st state, bindings []mount.Binding, in callIn, emit func(session.Event)) (callOut, *callStream, error) {
	tc := in.Tool
	if end := in.JobEnd; end != nil {
		return callOut{Result: r.result(emit, tc, end.Output, end.Failed)}, nil, nil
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
	cc := r.callContext(callCtx, s, stop, in, st, bindings, emit)
	output, rewritten, err := "", false, interrupted(ctx)
	if err == nil {
		output, rewritten, err = r.runTool(callCtx, tool, cc)
		err = cmp.Or(interrupted(ctx), err)
	}
	if err != nil && ctx.Err() == nil && errors.Is(callCtx.Err(), context.DeadlineExceeded) {
		err = fault.Correctionf(fault.ErrInvalid, "timed out after %s. Retry with a smaller request, fewer URLs, or a narrower search", tool.timeout)
	}
	out := cc.out
	attrs := []attribute.KeyValue{attribute.Bool(telemetry.AttrToolRewritten, rewritten), attribute.String(telemetry.AttrToolInstruction, out.Instruction.Kind.String())}
	if out.Instruction.Reason != "" {
		telemetry.EmitEvent(ctx, telemetry.EventToolInstruction, attribute.String(telemetry.EventAttrReason, out.Instruction.Reason))
	}
	switch {
	case errors.Is(err, credential.ErrExpired):
		span.End(telemetry.OutcomeExpired, err, attrs...)
		return callOut{}, cc.host, err
	case errors.Is(err, registry.ErrLost):
		span.End(telemetry.OutcomeLost, err, attrs...)
		return callOut{}, cc.host, err
	case err != nil:
		span.End(telemetry.OutcomeError, err, attrs...)
		return callOut{Result: r.failure(emit, tc, err), Instruction: out.Instruction, Writes: callWrites{Permissions: out.Writes.Permissions}}, cc.host, nil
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
	return out, cc.host, nil
}

// callContext is the callContext of a run of the call in on st, in ctx,
// with the turn's bindings and the records of the call's side effects
// that s keeps.
func (r *harness) callContext(ctx context.Context, s *sess, stop context.CancelCauseFunc, in callIn, st state, bindings []mount.Binding, emit func(session.Event)) *callContext {
	return &callContext{
		runContext:  runContext{ctx: ctx, sessionID: r.turn.ID, root: r.turn.Root, bindings: bindings, callID: in.Tool.ID, emit: emit, scope: r.turn.ID + "/" + in.Tool.ID, s: s, sc: effectScope{Call: in.Tool.ID}, stop: stop},
		in:          in,
		st:          st,
		specialists: r.specialists,
	}
}

// replay runs the tool of the call tc again, after a restart or a lost
// agent host stream stopped jobs it queued (job.queue), on st with the
// turn's bindings and the records of the call's side effects that s
// keeps: each side effect returns its record, one without a record fails
// with ErrInvalid without running, and the tool's result, writes and
// events are dropped. It is the agent host's call stream, which runs the
// jobs the tool queued again (callStream.logged), and those jobs; none
// for a tool the agent no longer has. It fails with registry.ErrLost when
// an agent host tool's agent host was lost.
func (r *harness) replay(ctx context.Context, s *sess, stop context.CancelCauseFunc, st state, bindings []mount.Binding, tc message.ToolCall) (*callStream, []Job, error) {
	tool := r.findTool(tc)
	if tool == nil {
		return nil, nil, nil
	}
	cc := r.callContext(ctx, s, stop, callIn{Tool: tc}, st, bindings, func(session.Event) {})
	cc.replay = true
	if _, err := tool.handler(ctx, []byte(tc.Arguments), cc); errors.Is(err, registry.ErrLost) {
		return nil, nil, err
	}
	return cc.host, cc.out.Queued, nil
}

// runTool runs cc's call of tool once the harness's rules and the tool's
// middleware let it, and is its output and whether an After rewrote it.
// A call to no tool, and a write before the session has a plan (the
// planning lock of an agent host's agent with create_plan), fail for the model to
// correct. A call its user answered skips the Befores, and an
// always-answer is remembered with the call's writes; any other call runs
// each Before, and decide gives what the harness does with it. A call
// that asks has its ask on cc's outcome; the instruction is kept there.
// A side effect that failed the call (SideEffect) makes its error the
// call's, whatever the tool returned. Once the tool returned its output,
// each After runs on it, in order.
func (r *harness) runTool(ctx context.Context, tool *tool, cc *callContext) (string, bool, error) {
	tc := cc.in.Tool
	switch {
	case tool == nil:
		return "", false, errNoTool
	case r.planLock && tool.writes && len(cc.st.Todos) == 0:
		return "", false, fault.Correctionf(fault.ErrInvalid, "write tools are locked until create_plan establishes a todo list")
	}
	name := tool.qualifiedName()
	call := toolInvocation{Tool: name, ID: tc.ID, Arguments: tc.Arguments, State: cc.st, AutoApprove: cc.in.AutoApprove}
	answer, note := cc.st.Permissions[name], ""
	var ins []instruction
	if ans := cc.in.Answer; ans != nil {
		answer, note = ans.Option, ans.Text
		if answer == session.AllowAlways || answer == session.RejectAlways {
			cc.out.Writes.Permissions = append(cc.out.Writes.Permissions, permissionWrite{Tool: name, Option: answer})
		}
		if answer != "" {
			cc.out.Instruction = instruction{Kind: instructAsk}
		}
	} else if answer != session.RejectAlways {
		var err error
		if ins, err = befores(ctx, tool.middleware, call); err != nil {
			return "", false, err
		}
	}
	won, err := decide(ins, answer, note)
	if cc.in.Answer == nil {
		cc.out.Instruction = won
	}
	switch {
	case err != nil:
		return "", false, err
	case won.Kind == instructAsk:
		cc.out.Ask = &session.Ask{Permission: &session.PermissionAsk{Tool: name, Title: tool.title(tc.Arguments), Reason: won.Reason}}
		return "", false, nil
	}
	output, err := cc.ended(tool.handler(ctx, []byte(tc.Arguments), cc))
	if err != nil || cc.out.Await != "" || cc.out.Ask != nil {
		return "", false, err
	}
	call.State = cc.view()
	rewritten, err := afters(ctx, tool.middleware, call, output)
	if err != nil {
		return "", false, err
	}
	return rewritten, rewritten != output, nil
}
