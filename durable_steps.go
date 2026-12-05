package tacklr

import (
	"context"
	"encoding/json"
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
)

// Commit is the Commit step: it applies in to st (host state, then a
// round: each done call's state writes in call order, then the round's
// messages; then each user message as a round of its own) and returns the
// next State. A call of the round without its result is cancelled. A
// Commit that fails returns st as it was.
func (a *Harness) Commit(ctx context.Context, st State, in CommitIn, emit func(session.Event)) (State, error) {
	var host callWrites
	for k, v := range in.State {
		host.State = append(host.State, stateWrite{Key: k, Value: encode(v)})
	}
	next := st.apply(host)
	var err error
	if in.Round != nil {
		if next, err = a.commitReplyRound(ctx, next, in.Round, emit); err != nil {
			return st, err
		}
	}
	for _, user := range in.Users {
		if bad := UnsupportedMIMEs(a.opts.Model, user.MIMETypes()); len(bad) > 0 {
			return st, fmt.Errorf("unsupported content type(s): %s", strings.Join(bad, ", "))
		}
		if next, err = a.commitRound(ctx, next, []*message.Message{user}, EffectNone, 0); err != nil {
			return st, err
		}
	}
	return next, nil
}

// commitReplyRound commits a reply and its calls' results to st, applying
// each done call's writes in call order. A call without its result is
// cancelled. A model specialist's result a call waited on is kept as an
// Episode.
func (a *Harness) commitReplyRound(ctx context.Context, st State, r *Round, emit func(session.Event)) (State, error) {
	msgs := slices.Clone(r.Messages)
	effect := EffectNone
	for _, c := range r.Calls {
		if !c.Out.Done() {
			result, _ := a.toolResultMessage(c.In.Tool, CancelledToolResultContent, "error")
			msgs = append(msgs, result)
			continue
		}
		st = st.apply(c.Out.Writes)
		if len(c.Out.Writes.Plan) > 0 {
			emit(session.Event{Type: session.EventPlanUpdate, Data: encode(st.Todos)})
		}
		if end := c.In.JobEnd; end != nil && !end.Failed {
			if spec := a.specialists[end.Name]; spec != nil && spec.Model != nil {
				a.keepSpecialistResult(ctx, end.Output)
			}
		}
		msgs = append(msgs, c.Out.Result)
		effect = max(effect, c.Out.Effect)
	}
	return a.commitRound(ctx, st, msgs, effect, r.InputTokens)
}

// Infer is the Infer step: one model request on st's window, whose reply
// and calls are the round it returns. The round commits once its calls
// have their results. A request the provider refuses as over the context
// window collapses the window (refit) and is made once more: the State it
// returns has the collapse, whether the second request succeeds or not.
func (a *Harness) Infer(ctx context.Context, st State, emit func(session.Event)) (*Round, State, error) {
	round, err := a.infer(ctx, st.Window, emit)
	if !errors.Is(err, session.ErrContextLength) {
		return round, st, err
	}
	if st, err = a.refit(ctx, st); err != nil {
		return nil, st, err
	}
	round, err = a.infer(ctx, st.Window, emit)
	return round, st, err
}

func (a *Harness) infer(ctx context.Context, window []*message.Message, emit func(session.Event)) (*Round, error) {
	r := &Round{}
	usage, err := a.call(ctx, phaseTurn, window, func(chunk LLMResponseChunk) {
		a.streamChunk(chunk, emit)
		if !chunk.IsComplete {
			return
		}
		for _, tc := range chunk.ToolCalls {
			r.Calls = append(r.Calls, Call{In: CallIn{Tool: tc}})
		}
		switch {
		case isText(chunk.Type):
			r.Messages = append(r.Messages, messageFromComplete(chunk))
		case len(chunk.ToolCalls) > 0:
			r.Messages = append(r.Messages, &message.Message{Role: message.RoleAssistant, ToolCalls: slices.Clone(chunk.ToolCalls)})
		}
	})
	if err != nil {
		return nil, err
	}
	for _, m := range r.Messages {
		if len(r.Calls) == 0 && m.Role == message.RoleAssistant && m.Content != "" {
			r.Result = m.Content
		}
	}
	r.InputTokens = usage.Input
	return r, nil
}

// RunCall is the Tool step: one run of a call on in. The call's tool runs
// through the interceptor chain, its parks taking in's answers in order,
// and the outcome is how the run ended: the call's result, its park, or the
// job it waits on; with what it writes, starts and stops. It changes no
// State: Commit applies the writes once the call is done. It fails only for
// an answer a park refuses.
func (a *Harness) RunCall(ctx context.Context, in CallIn, emit func(session.Event)) (CallOut, error) {
	cc := &CallContext{in: in, emit: emit, sessionID: a.turn.ID, specialists: a.specialists, maxJobs: a.turn.MaxJobs}
	tc := in.Tool
	toolType := telemetry.ToolTypeFunction
	if tc.Namespace != "" {
		toolType = telemetry.ToolTypeExtension
	}
	toolCtx, toolSpan := telemetry.StartToolSpan(ctx, telemetry.Tool{Name: tc.Name, Namespace: tc.Namespace, CallID: tc.ID, Type: toolType})
	finish := func(content, status string, effect ToolResultEffect) (CallOut, error) {
		cc.out.Result, cc.out.Effect = a.emitToolResult(emit, tc, content, status), effect
		return cc.out, nil
	}
	tool := a.findTool(tc.Name, tc.Namespace)
	if tool == nil {
		toolErr := Correctionf(ErrNotFound, "%s: not found. That is not a registered tool. Use a name from the available tools", tc.Name)
		toolSpan.Finish("error", toolErr)
		return finish(toolErr.Error(), "error", EffectNone)
	}
	outcome, err := a.toolRunner.Run(toolCtx, ToolInvocation{Tool: tool, ArgsJSON: tc.Arguments, CallContext: cc})
	if _, isParked := errors.AsType[Interrupt](err); err != nil && !isParked && errors.Is(err, ErrAuthExpired) {
		if perr := cc.ask(&AuthExpired{Tool: tc.Name}); perr != nil {
			err = perr
		}
	}
	if cc.answerErr != nil {
		toolSpan.Finish("error", cc.answerErr)
		return CallOut{}, cc.answerErr
	}
	parked, isParked := errors.AsType[Interrupt](err)
	switch {
	case isParked:
		serialized, _ := parked.Serialize()
		data, _ := json.Marshal(map[string]any{
			"interruptId": tc.ID,
			"type":        parked.TypeName(),
			"data":        json.RawMessage(serialized),
		})
		interrupts, _ := telemetry.Meter().Int64Counter("tacklr.interrupt.total", metric.WithDescription("Interrupts raised (human-in-the-loop)"))
		interrupts.Add(toolCtx, 1, metric.WithAttributes(
			attribute.String(telemetry.LabelAgent, telemetry.AgentFromContext(ctx)),
			attribute.String("kind", parked.TypeName()),
		))
		toolSpan.Finish("interrupt", nil)
		cc.out.Park = &Park{InterruptID: tc.ID, Data: data}
		return cc.out, nil
	case err != nil:
		toolSpan.Finish("error", err)
		if !errors.Is(err, ErrCorrection) && !errors.Is(err, context.Canceled) {
			slog.ErrorContext(ctx, "tool failed", "area", telemetry.AreaHarness, "tool", tc.Name, "error", err)
		}
		return finish(err.Error(), "error", EffectNone)
	case cc.ended != nil:
		status := "success"
		if cc.ended.Failed {
			status = "error"
		}
		toolSpan.Finish(status, nil)
		return finish(cc.ended.Output, status, EffectNone)
	case cc.out.Await != "":
		toolSpan.Finish("success", nil)
		return cc.out, nil
	}
	toolSpan.Finish("success", nil)
	return finish(outcome.Output, "success", outcome.Effect)
}
