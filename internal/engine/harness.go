package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/model"
	"github.com/ryanaldo34/tacklr/internal/sandbox"
	"github.com/ryanaldo34/tacklr/internal/telemetry"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// harness is an agent as one session runs it: the turn it runs for (the
// session and its root), the agent's label in telemetry, its tools, its
// agent host's and the MCP servers', the specialists it may spawn, and
// whether its agent locks write tools until the session has a plan; with
// the session's model, which keeps its window (Infer and Commit), and
// runs its tool calls (runCall). It holds no State: each step takes the
// session's. registered.harness builds one per session, and the engine
// keeps it while the session is in memory.
type harness struct {
	turn        turn
	label       string
	tools       []*tool
	specialists []string
	planLock    bool
	profile     profile
	// prompt, defs, prefixSize and fingerprint are the system prompt and
	// the tool definitions every request sends, their encoded size, and a
	// hash of both.
	prompt      string
	defs        []model.ToolDef
	prefixSize  int
	fingerprint string
	mcpClose    func()
	// sandbox is the session's warm worker, which its agent host's
	// scripts run on; nil: none.
	sandbox *sandbox.Warm
	// cannotCount is set once the model's CountTokens said it cannot
	// count: requests are then sized from the window's count alone.
	cannotCount atomic.Bool
}

// newHarness is the harness of turn's session, labeled label, with tools,
// whose calls may start specialists, on profile with its system
// prompt. The prompt is the same for every request and every build from
// the same inputs, so a provider's prompt cache holds across requests and
// rebuilds: it computes the request prefix once.
func newHarness(turn turn, label string, tools []*tool, specialists []string, profile profile, prompt string) *harness {
	h := &harness{turn: turn, label: label, tools: tools, specialists: specialists, profile: profile, prompt: prompt}
	sum := sha256.New()
	_, _ = io.WriteString(sum, h.prompt)
	h.prefixSize = len(h.prompt)
	for _, t := range tools {
		def := t.def()
		params, _ := json.Marshal(def.Parameters)
		h.defs = append(h.defs, def)
		h.prefixSize += len(def.Name) + len(def.Description) + len(params)
		_, _ = fmt.Fprintf(sum, "\x00%s\x00%s\x00%s", def.Name, def.Description, params)
	}
	h.fingerprint = hex.EncodeToString(sum.Sum(nil))
	return h
}

// close releases the harness's MCP connections and the session's sandbox
// worker.
func (a *harness) close() {
	if a.mcpClose != nil {
		a.mcpClose()
		a.mcpClose = nil
	}
	if a.sandbox != nil {
		_ = a.sandbox.Close()
		a.sandbox = nil
	}
}

// request is a model request on msgs, whose first prefix messages are the
// window's protected prefix, with the session's tools, system prompt and
// cache key, so a token count measures exactly what a request sends.
func (a *harness) request(msgs []*message.Message, prefix int) model.Request {
	return model.Request{Messages: msgs, Tools: a.defs, SystemPrompt: a.prompt, CacheKey: a.turn.ID, CachePrefix: prefix}
}

// encodedSize is the size in bytes of a request with msgs: its system
// prompt, its tools' definitions and its messages as JSON. A byte-level
// tokenizer gives every token at least one byte, and the encoding is
// larger than a message's framing tokens, so it bounds the request's
// input tokens from above.
func (a *harness) encodedSize(msgs []*message.Message) int {
	return a.prefixSize + messagesSize(msgs)
}

// commitRound appends one complete round to st's window. A round with a
// window effect goes in as it is, and the effect then replaces the window.
// Any other round is fitted; counted is the provider's count of the
// request its reply answered. It also gives the brain writes it asks for.
func (a *harness) commitRound(ctx context.Context, st state, round []*message.Message, effect planEffect, counted int) (state, []keep, error) {
	if err := ctx.Err(); err != nil {
		return st, nil, err
	}
	switch effect {
	case planEffectNone:
		return a.fit(ctx, st, round, counted)
	case planEffectHandoff:
		next, keeps := a.handoff(ctx, st.withWindow(slices.Concat(st.Window, round), st.Count))
		return next, keeps, nil
	}
	telemetry.EmitEvent(ctx, "plan.installed", attribute.Int("todos", len(st.Todos)), attribute.Int(eventAttrOpenTodos, openTodos(st.Todos)))
	return st.withWindow([]*message.Message{slices.Concat(st.Window, round)[0], planDocument(st.Document)}, tokenCount{}), nil, nil
}

// keepsHistory reports whether messages that leave the window are saved
// for search in the turn's scope: it has a namespace, and the session an
// id.
func (a *harness) keepsHistory(scope brain.Scope) bool {
	return len(scope.Namespace) > 0 && strings.TrimSpace(a.turn.ID) != ""
}

// archive is the brain write that keeps the messages that leave the window
// (a collapse or a handoff) as this session's messages in the turn's
// scope, so search finds them and open reads one exactly; none when the
// session keeps none.
func (a *harness) archive(scope brain.Scope, window []*message.Message) []keep {
	if !a.keepsHistory(scope) || len(window) == 0 {
		return nil
	}
	msgs := make([]brain.SessionMessage, 0, len(window))
	for _, m := range window {
		raw, _ := json.Marshal(m)
		msgs = append(msgs, brain.SessionMessage{
			ID:         uuid.New(),
			Role:       string(m.Role),
			Body:       raw,
			SearchText: messageSearchText(m),
		})
	}
	return []keep{{ID: uuid.New(), Scope: scope, Session: a.turn.ID, Messages: msgs}}
}

func messageSearchText(m *message.Message) string {
	var b strings.Builder
	b.WriteString(string(m.Role))
	b.WriteByte('\n')
	if m.Content != "" {
		b.WriteString(m.Content)
		b.WriteByte('\n')
	}
	for _, p := range m.ContentParts {
		if p.Type != message.ContentTypeOutputText && p.Type != message.ContentTypeInputText {
			continue
		}
		if p.Text == "" {
			continue
		}
		b.WriteString(p.Text)
		b.WriteByte('\n')
	}
	for _, tc := range m.ToolCalls {
		if tc.Name != "" {
			b.WriteString(tc.Name)
			b.WriteByte('\n')
		}
		if tc.Arguments != "" {
			b.WriteString(tc.Arguments)
			b.WriteByte('\n')
		}
	}
	return b.String()
}

// messageEvent is the event of a reply's complete message m: its
// reasoning, its text, or its tool calls as clients see them.
func (a *harness) messageEvent(m *message.Message) session.Event {
	ev := session.Event{Type: session.EventMessage, MessageID: m.MessageID, Content: m.Content}
	switch {
	case m.Role == message.RoleReasoning:
		ev.Type = session.EventReasoning
	case len(m.ToolCalls) > 0:
		ev.Type = session.EventFunctionCall
		for _, tc := range m.ToolCalls {
			ev.ToolCalls = append(ev.ToolCalls, a.present(tc))
		}
	}
	return ev
}

// commit is the commit step: it applies in to st (host state, then a
// round: each done call's state writes in call order, then the round's
// messages; then each user message as a round of its own) and returns the
// next State and the brain writes it asks for. A call of the round without
// its result ends interrupted (errInterrupted): the user went on without
// it. A commit that fails returns st as it was.
func (a *harness) commit(ctx context.Context, st state, in commitIn, emit func(session.Event)) (state, []keep, error) {
	var host callWrites
	for k, v := range in.State {
		host.State = append(host.State, stateWrite{Key: k, Value: encode(v)})
	}
	next := st.apply(host)
	var keeps, more []keep
	var err error
	if in.Round != nil {
		if next, keeps, err = a.commitReplyRound(ctx, next, in.Round, emit); err != nil {
			return st, nil, err
		}
	}
	for _, user := range in.Users {
		mimes, err := model.MIMETypes(user)
		if err != nil {
			return st, nil, fmt.Errorf("%w: %w", fault.ErrInvalid, err)
		}
		bad := slices.DeleteFunc(mimes, a.profile.Model.SupportsMIME)
		if len(bad) > 0 {
			return st, nil, fmt.Errorf("%w: unsupported content type(s): %s", fault.ErrInvalid, strings.Join(bad, ", "))
		}
		if next, more, err = a.commitRound(ctx, next, []*message.Message{user}, planEffectNone, 0); err != nil {
			return st, nil, err
		}
		keeps = append(keeps, more...)
	}
	return next, keeps, nil
}

// commitReplyRound commits a reply and its calls' results to st, applying
// each done call's writes in call order. A call without its result ends
// interrupted.
func (a *harness) commitReplyRound(ctx context.Context, st state, r *round, emit func(session.Event)) (state, []keep, error) {
	msgs := slices.Clone(r.Messages)
	effect := planEffectNone
	for _, c := range r.Calls {
		if !c.Out.done() {
			msgs = append(msgs, a.failure(func(session.Event) {}, c.In.Tool, errInterrupted))
			continue
		}
		st = st.apply(c.Out.Writes)
		if plan := c.Out.Writes.Plan; plan != nil {
			emit(session.Event{Type: session.EventPlanUpdate, Data: encode(st.Todos)})
			effect = plan.Effect
		}
		msgs = append(msgs, c.Out.Result)
	}
	return a.commitRound(ctx, st, msgs, effect, r.InputTokens)
}

// infer is the infer step: one model request on st's window, whose reply
// and calls are the round it returns. The round commits once its calls
// have their results. A request the provider refuses as over the context
// window collapses the window (refit) and is made once more: the State it
// returns has the collapse, whether the second request succeeds or not,
// and the brain writes the collapse asks for.
func (a *harness) infer(ctx context.Context, st state, emit func(session.Event)) (*round, state, []keep, error) {
	round, err := a.inferOnce(ctx, st, emit)
	if !errors.Is(err, model.ErrContextLength) {
		return round, st, nil, err
	}
	st, keeps, err := a.refit(ctx, st)
	if err != nil {
		return nil, st, keeps, err
	}
	round, err = a.inferOnce(ctx, st, emit)
	return round, st, keeps, err
}

// inferOnce is one model request on st's window and the round of its reply.
// In a reply of more than one call, a call of a tool that runs alone
// fails at once, for the model to make it alone.
func (a *harness) inferOnce(ctx context.Context, st state, emit func(session.Event)) (*round, error) {
	reply, err := a.call(ctx, phaseTurn, a.request(st.Window, st.prefix()), func(d model.Delta) {
		ev := session.Event{Type: session.EventMessage, MessageID: d.MessageID, Content: d.Content, Delta: true}
		if d.Kind == model.DeltaReasoning {
			ev.Type = session.EventReasoning
		}
		emit(ev)
	})
	if err != nil {
		return nil, err
	}
	r := &round{Messages: reply.Messages, InputTokens: reply.Usage.Input, Fingerprint: a.fingerprint}
	for _, m := range reply.Messages {
		emit(a.messageEvent(m))
		for _, tc := range m.ToolCalls {
			r.Calls = append(r.Calls, roundCall{In: callIn{Tool: tc}})
		}
		if m.Role == message.RoleAssistant && m.Content != "" && len(r.Calls) == 0 {
			r.Result = m.Content
		}
	}
	if len(r.Calls) == 0 {
		return r, nil
	}
	r.Result = ""
	for i, c := range r.Calls {
		if tool := a.findTool(c.In.Tool); len(r.Calls) > 1 && tool != nil && tool.alone {
			r.Calls[i].Out.Result = a.failure(emit, c.In.Tool, fault.Correctionf(fault.ErrInvalid, "cannot run in parallel with other calls. Call it alone, in a reply of its own"))
		}
	}
	return r, nil
}
