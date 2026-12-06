package tacklr

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// Commit is the Commit step: it applies in to st (host state, then a
// round: each done call's state writes in call order, then the round's
// messages; then each user message as a round of its own) and returns the
// next State and the brain writes it asks for. A call of the round without
// its result is cancelled. A Commit that fails returns st as it was.
func (a *Harness) Commit(ctx context.Context, st State, in CommitIn, emit func(session.Event)) (State, []Keep, error) {
	var host callWrites
	for k, v := range in.State {
		host.State = append(host.State, stateWrite{Key: k, Value: encode(v)})
	}
	next := st.apply(host)
	var keeps, more []Keep
	var err error
	if in.Round != nil {
		if next, keeps, err = a.commitReplyRound(ctx, next, in.Round, emit); err != nil {
			return st, nil, err
		}
	}
	for _, user := range in.Users {
		if bad := UnsupportedMIMEs(a.opts.Model, user.MIMETypes()); len(bad) > 0 {
			return st, nil, fmt.Errorf("unsupported content type(s): %s", strings.Join(bad, ", "))
		}
		if next, more, err = a.commitRound(ctx, next, []*message.Message{user}, EffectNone, 0); err != nil {
			return st, nil, err
		}
		keeps = append(keeps, more...)
	}
	return next, keeps, nil
}

// commitReplyRound commits a reply and its calls' results to st, applying
// each done call's writes in call order. A call without its result is
// cancelled. A specialist's result a call waited on is kept as an
// Episode.
func (a *Harness) commitReplyRound(ctx context.Context, st State, r *Round, emit func(session.Event)) (State, []Keep, error) {
	msgs := slices.Clone(r.Messages)
	effect := EffectNone
	var keeps []Keep
	for _, c := range r.Calls {
		if !c.Out.Done() {
			result, _ := a.toolResultMessage(c.In.Tool, CancelledToolResultContent, "error")
			msgs = append(msgs, result)
			continue
		}
		st = st.apply(c.Out.Writes)
		if c.Out.Writes.Plan != nil {
			emit(session.Event{Type: session.EventPlanUpdate, Data: encode(st.Todos)})
		}
		if end := c.In.JobEnd; end != nil && !end.Failed {
			keeps = append(keeps, a.keepSpecialistResult(end.Output)...)
		}
		msgs = append(msgs, c.Out.Result)
		effect = max(effect, c.Out.Effect)
	}
	st, more, err := a.commitRound(ctx, st, msgs, effect, r.InputTokens)
	return st, append(keeps, more...), err
}

// Infer is the Infer step: one model request on st's window, whose reply
// and calls are the round it returns. The round commits once its calls
// have their results. A request the provider refuses as over the context
// window collapses the window (refit) and is made once more: the State it
// returns has the collapse, whether the second request succeeds or not,
// and the brain writes the collapse asks for.
func (a *Harness) Infer(ctx context.Context, st State, emit func(session.Event)) (*Round, State, []Keep, error) {
	round, err := a.infer(ctx, st, emit)
	if !errors.Is(err, ErrContextLength) {
		return round, st, nil, err
	}
	st, keeps, err := a.refit(ctx, st)
	if err != nil {
		return nil, st, keeps, err
	}
	round, err = a.infer(ctx, st, emit)
	return round, st, keeps, err
}

func (a *Harness) infer(ctx context.Context, st State, emit func(session.Event)) (*Round, error) {
	req := a.request(st.Window, st.prefix())
	reply, err := a.call(ctx, phaseTurn, req, func(d Delta) {
		ev := session.Event{Type: session.EventMessage, MessageID: d.MessageID, Content: d.Content, Delta: true}
		if d.Kind == DeltaReasoning {
			ev.Type = session.EventReasoning
		}
		emit(ev)
	})
	if err != nil {
		return nil, err
	}
	r := &Round{Messages: reply.Messages, InputTokens: reply.Usage.Input, Fingerprint: req.fingerprint()}
	var text string
	for _, m := range reply.Messages {
		emit(a.messageEvent(m))
		for _, tc := range m.ToolCalls {
			r.Calls = append(r.Calls, Call{In: CallIn{Tool: tc}})
		}
		if m.Role == message.RoleAssistant && m.Content != "" {
			text = m.Content
		}
	}
	if len(r.Calls) == 0 {
		r.Result = text
	}
	if len(r.Calls) < 2 {
		return r, nil
	}
	for i, c := range r.Calls {
		if tool := a.findTool(c.In.Tool.Name, c.In.Tool.Namespace); tool != nil && tool.alone {
			msg := Correctionf(ErrInvalid, "%s cannot run in parallel with other calls. Call it alone, in a reply of its own", tool.QualifiedName()).Error()
			r.Calls[i].Out.Result = a.emitToolResult(emit, c.In.Tool, msg, "error")
		}
	}
	return r, nil
}

// RunCall is the Tool step: the run of the call in, on the session's State
// st with the turn's mounts and their credentials, and with its side
// effects as the session's log holds them (SideEffect). A call whose
// specialist ended (in.JobEnd) is done with its output. Any other call runs once it
// may (runTool): an ask_user call, or one its middleware asks permission
// for, asks its user first, and runs again with the answer (in.Answer).
// The outcome is how the run ended: the call's result, its ask, or the
// specialist it waits on; with the instruction its middleware gave it, and
// what it writes, starts, queues and stops. It changes no State: Commit applies the writes
// once the call is done. It fails only with ErrAuthExpired, for a tool
// that ended with the user's credentials expired: the call has no
// outcome. Once it returns, the run's CallContext changes nothing: a tool
// goroutine that outlived the run writes, emits and records nothing.
func (a *Harness) RunCall(ctx context.Context, st State, bindings []mount.Binding, in CallIn, effects Effects, emit func(session.Event)) (CallOut, error) {
	tc := in.Tool
	if end := in.JobEnd; end != nil {
		status := "success"
		if end.Failed {
			status = "error"
		}
		return CallOut{Result: a.emitToolResult(emit, tc, end.Output, status)}, nil
	}
	cc := a.callContext(in, st, bindings, effects, emit)
	toolType := telemetry.ToolTypeFunction
	if tc.Namespace != "" {
		toolType = telemetry.ToolTypeExtension
	}
	toolCtx, toolSpan := telemetry.StartToolSpan(ctx, telemetry.Tool{Name: tc.Name, Namespace: tc.Namespace, CallID: tc.ID, Type: toolType, Session: a.turn.ID, Agent: a.agent})
	cc.ctx = toolCtx
	outcome, ask, err := a.runTool(toolCtx, cc, toolSpan)
	out := cc.seal()
	switch {
	case ask != nil:
		ask.CallID = tc.ID
		a.parks.Add(toolCtx, 1, metric.WithAttributes(attribute.String(telemetry.LabelAgent, a.agent), attribute.String("kind", ask.Kind())))
		toolSpan.Finish(telemetry.OutcomeParked, nil)
		out.Ask = ask
		return out, nil
	case errors.Is(err, ErrAuthExpired):
		toolSpan.Finish(telemetry.OutcomeExpired, err)
		return CallOut{Renewed: out.Renewed}, err
	case err != nil:
		toolSpan.Finish("error", err)
		if !errors.Is(err, ErrCorrection) && !errors.Is(err, context.Canceled) {
			slog.ErrorContext(ctx, "tool failed", "area", telemetry.AreaHarness, "tool", tc.Name, "error", err)
		}
		out.Result = a.emitToolResult(emit, tc, err.Error(), "error")
		return out, nil
	case out.Await != "":
		toolSpan.Finish("success", nil)
		return out, nil
	}
	toolSpan.Finish("success", nil)
	out.Result, out.Effect = a.emitToolResult(emit, tc, outcome.Output, "success"), outcome.Effect
	return out, nil
}

// callContext is the CallContext of a run of the call in on st, with the
// turn's bindings and the call's side effects.
func (a *Harness) callContext(in CallIn, st State, bindings []mount.Binding, effects Effects, emit func(session.Event)) *CallContext {
	return &CallContext{in: in, st: st, bindings: bindings, emit: emit, sessionID: a.turn.ID, scope: a.turn.ID + "/" + in.Tool.ID, specialists: a.opts.Specialists, resources: a.resources, effects: effects}
}

// Replay runs the tool of the call tc again, after a restart stopped jobs
// it queued (CallContext.Queue), on st with the turn's bindings and the
// call's side effects as the session's log holds them: its side effects
// return their records, and its result, writes and events are dropped. It
// is the runs of the jobs the tool queued, by id; none for a tool the
// agent no longer has.
func (a *Harness) Replay(ctx context.Context, st State, bindings []mount.Binding, tc message.ToolCall, effects Effects) map[string]JobRun {
	tool := a.findTool(tc.Name, tc.Namespace)
	if tool == nil {
		return nil
	}
	cc := a.callContext(CallIn{Tool: tc}, st, bindings, effects, func(session.Event) {})
	cc.ctx = ctx
	_, _ = tool.invoke(ctx, tc.Arguments, cc)
	return cc.seal().Runs
}

// runTool runs cc's call once it may, or is the ask it waits on. The
// harness's rules come first: a call to no tool, and a write before the
// session has a plan (the planning lock, which specialist sessions skip),
// fail for the model to correct; ask_user asks its question, and the
// answer is its output; a tool the user rejected always is denied. Then
// each Before of the tool's middleware runs and the strongest instruction wins;
// the user's allow-always for the tool turns an ask into a run. A call
// its user answered skips them: it runs once allowed, and an
// always-answer is remembered with the call's writes. The instruction is
// kept on cc's outcome and span. A side effect that failed the call
// (SideEffect) makes its error the call's, whatever the tool returned.
// Once the tool returned its output, each After runs on it, in order.
func (a *Harness) runTool(ctx context.Context, cc *CallContext, span *telemetry.ToolSpan) (ToolOutcome, *session.Ask, error) {
	tc := cc.in.Tool
	tool := a.findTool(tc.Name, tc.Namespace)
	switch {
	case tool == nil:
		return ToolOutcome{}, nil, Correctionf(ErrNotFound, "%s: not found. That is not a registered tool. Use a name from the available tools", tc.Name)
	case tool == askUserTool:
		q, err := question(tc.Arguments)
		switch {
		case err != nil:
			return ToolOutcome{}, nil, err
		case cc.in.Answer == nil:
			return ToolOutcome{}, &session.Ask{Question: q}, nil
		case cc.in.Answer.Choice != nil:
			return ToolOutcome{Output: fmt.Sprintf("The user chose %q", q.Choices[*cc.in.Answer.Choice])}, nil, nil
		}
		return ToolOutcome{Output: "The user answered: " + cc.in.Answer.Text}, nil, nil
	case a.turn.Specialist == "" && tool.access.Allows(WritePermission) && len(cc.st.Todos) == 0:
		return ToolOutcome{}, nil, Correctionf(ErrToolPermissionDenied, "%s: write tools are locked until create_plan establishes a todo list", tc.Name)
	}
	name := tool.QualifiedName()
	call := ToolInvocation{Tool: name, ID: tc.ID, Arguments: tc.Arguments, State: cc.st, AutoApprove: cc.in.AutoApprove}
	opt, note := cc.st.permissions[name], ""
	switch {
	case cc.in.Answer != nil:
		span.Instruction = InstructAsk.String()
		opt, note = cc.in.Answer.Option, cc.in.Answer.Text
		if opt == session.AllowAlways || opt == session.RejectAlways {
			cc.out.Writes.Permissions = append(cc.out.Writes.Permissions, permissionWrite{Tool: name, Option: opt})
		}
	case opt != session.RejectAlways:
		var ins Instruction
		for _, m := range tool.middleware {
			if m.Before == nil {
				continue
			}
			got, err := m.Before(ctx, call)
			switch {
			case err != nil:
				return ToolOutcome{}, nil, err
			case got.Kind > ins.Kind:
				ins = got
			case got.Kind == ins.Kind && got.Reason != "":
				ins.Reason = strings.TrimPrefix(ins.Reason+"; "+got.Reason, "; ")
			}
		}
		if ins.Kind == InstructAsk && opt == session.AllowAlways {
			ins = Instruction{}
		}
		cc.out.Instruction, span.Instruction, span.Reason = ins, ins.Kind.String(), ins.Reason
		switch ins.Kind {
		case InstructAsk:
			return ToolOutcome{}, &session.Ask{Permission: &session.PermissionAsk{Tool: name, Title: ResolveToolTitle(tool.displayName, name, tc.Arguments), Reason: ins.Reason}}, nil
		case InstructDeny:
			msg := name + " was denied"
			if ins.Reason != "" {
				msg += ": " + ins.Reason
			}
			return ToolOutcome{}, nil, Correction(ErrToolPermissionDenied, msg+". Do not retry this tool unless the task can proceed another way")
		}
	}
	if opt == session.RejectOnce || opt == session.RejectAlways {
		msg := fmt.Sprintf("%s was rejected by the user. Do not retry this tool unless the task can proceed another way", name)
		if note != "" {
			msg += ". The user said: " + note
		}
		return ToolOutcome{}, nil, Correction(ErrToolPermissionDenied, msg)
	}
	outcome, err := tool.invoke(ctx, tc.Arguments, cc)
	if fatal := cc.failure(); fatal != nil {
		return ToolOutcome{}, nil, fatal
	}
	if err != nil || cc.out.Await != "" {
		return outcome, nil, err
	}
	call.State = cc.view()
	for _, m := range tool.middleware {
		if m.After == nil {
			continue
		}
		next, err := m.After(ctx, call, outcome)
		if err != nil {
			return ToolOutcome{}, nil, err
		}
		span.Rewritten = span.Rewritten || next != outcome
		outcome = next
	}
	return outcome, nil, nil
}
