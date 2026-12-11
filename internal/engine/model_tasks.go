package engine

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/internal/model"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// The phases of a model request (tacklr.model.phase): a turn's reply, a
// handoff, or the summary of a collapse.
const (
	phaseTurn     = "turn"
	phaseHandoff  = "handoff"
	phaseCompress = "compress"
)

// eventAttrOpenTodos is how many todos of the plan are open, on the logs of
// a handoff and of a plan's install.
const eventAttrOpenTodos = "todos.open"

// call is the model request req for phase, run again as ModelRetry says,
// each attempt in its chat span: emit gets
// each delta of the reply as it streams (nil: none), and the reply, with
// the usage the provider reported, is its own. Only a turn's request may
// call tools: the others keep them on the wire, so the request prefix
// matches a turn's.
func (a *harness) call(ctx context.Context, phase string, req model.Request, emit func(model.Delta)) (model.Reply, error) {
	msgs := req.Messages
	pairs := 0
	for _, m := range msgs {
		if m.Role == message.RoleAssistant && len(m.ToolCalls) > 0 {
			pairs++
		}
	}
	if emit == nil {
		emit = func(model.Delta) {}
	}
	req.ToolChoiceNone = phase != phaseTurn
	var reply model.Reply
	id := a.profile.Model.Identity()
	err := a.profile.retry().Run(ctx, func(ctx context.Context) error {
		ctx, span := model.StartSpan(ctx, model.Call{Provider: id.Provider, Model: id.Model, Phase: phase, Session: a.turn.ID, Agent: a.label})
		telemetry.EmitEvent(ctx, "gen_ai.request",
			attribute.Int("context.messages", len(msgs)),
			attribute.Int("context.tool_pairs", pairs),
			attribute.Bool("after_tools", phase == phaseTurn && len(msgs) > 0 && msgs[len(msgs)-1].Role == message.RoleTool),
		)
		var err error
		reply, err = a.profile.Model.Invoke(ctx, req, emit)
		span.End(err, reply.Usage)
		return err
	})
	return reply, err
}

// replyText is the text of reply's assistant messages, in order.
func replyText(reply model.Reply) string {
	var b strings.Builder
	for _, m := range reply.Messages {
		if m.Role == message.RoleAssistant {
			b.WriteString(m.Content)
		}
	}
	return b.String()
}

// openTodos is how many todos of plan are not completed.
func openTodos(plan []agenthost.Todo) int {
	open := 0
	for i := range plan {
		if plan[i].Status != agenthost.TodoCompleted {
			open++
		}
	}
	return open
}

// handoff hands off st's remaining todos: the window after the first user
// message is archived, then replaced with that message, the plan document
// (when there is one), the handoff the model writes of the window
// (handoffText), and, while todos are open, a nudge to continue.
func (a *harness) handoff(ctx context.Context, st state) (state, []keep) {
	open := openTodos(st.Todos)
	ctx, span := telemetry.Tracer().Start(ctx, "tacklr.context.handoff", trace.WithAttributes(
		attribute.String(telemetry.AttrGenAIConversationID, a.turn.ID),
		attribute.String(telemetry.AttrGenAIAgentName, a.label),
	))
	telemetry.EmitEvent(ctx, "tacklr.context.handoff", attribute.Int(eventAttrOpenTodos, open))
	outcome := "ok"
	msgs := st.Window
	text, fallback := a.handoffText(ctx, st)
	if fallback {
		outcome = "fallback"
	}
	span.SetAttributes(attribute.String(telemetry.AttrOutcome, outcome))
	span.End()
	handoffs, _ := telemetry.Meter().Int64Counter("tacklr.context.handoff.total", metric.WithDescription("Context handoffs after plan progress"))
	handoffs.Add(ctx, 1, metric.WithAttributes(
		attribute.String(telemetry.LabelAgent, a.label),
		attribute.String(telemetry.LabelOutcome, outcome),
	))
	keeps := a.archive(st.Scope, msgs[1:])
	next := []*message.Message{msgs[0]}
	if st.Document != "" {
		next = append(next, planDocument(st.Document))
	}
	next = append(next, &message.Message{Role: message.RoleDeveloper, Content: text})
	if open > 0 {
		next = append(next, &message.Message{Role: message.RoleDeveloper, Content: continuePlanNudge})
	}
	return st.withWindow(next, tokenCount{}), keeps
}

// summarize is the model's summary of window, whose first prefix messages
// are the protected prefix, for a collapse. Tools and the live system
// prompt stay so the request prefix matches a normal turn;
// tool_choice=none prevents calls.
func (a *harness) summarize(ctx context.Context, window []*message.Message, prefix int) (string, error) {
	compressions, _ := telemetry.Meter().Int64Counter("tacklr.context.compress.total", metric.WithDescription("Context window compressions under pressure"))
	compressions.Add(ctx, 1, metric.WithAttributes(attribute.String(telemetry.LabelAgent, a.label)))
	reply, err := a.call(ctx, phaseCompress, a.request(slices.Concat(window, []*message.Message{{Role: message.RoleDeveloper, Content: summaryInstruction}}), prefix), nil)
	if err != nil {
		return "", fmt.Errorf("context compress stream failed: %w", err)
	}
	return replyText(reply), nil
}

// summaryInstruction asks for the summary that replaces a collapsed window.
const summaryInstruction = "<instructions>\nSummarize the entire message history into a single, concise summary including key items for your current and past tasks, with a primary focus on the most recent user request.\n</instructions>"

// handoffText is the model's handoff of st's window for the plan's
// remaining todos, or a handoff made from the plan when the model fails or
// writes nothing (fallback reports it).
func (a *harness) handoffText(ctx context.Context, st state) (text string, fallback bool) {
	const handoffPreamble = `<instructions>
Your task is to produce a handoff for someone to complete the remaining todo items in the plan, not a summary of the completed work, but rather, an informative overview of the process that has completed the work so far. You will ensure to inform the handoff recipient that this is a work in progress and that they should expect to complete the remaining todo items. This is your only task, and you will not add any additional commentary, thoughts, etc. This is not a generic summary.
</instructions>
<required_sections>
Objective: Overall mission and success criteria (brief; a durable PROJECT PLAN document will remain in context — do not restate the full blueprint).
Completed Work: What is now true because of the completed todo(s) and an overview of the current state of the plan & implementation. Someone should know exactly what was done & what work is remaining and be able to pick up the remaining work seamlessly.
Key Decisions: Architectural or implementation choices that should not be revisited.
State Changes: Files changed, APIs added/removed, new abstractions, configuration changes, etc.
Discoveries: Facts learned that affect remaining work (including anything that forced a plan revision).
Constraints: Requirements, assumptions, and invariants that future todos must respect.
Remaining Work: Newly discovered tasks, blockers, or dependencies.
Validation: What was verified and what still requires verification.
Relevant Context for Remaining Todos: Only information the next todos are likely to need which was gathered or observed in the completed work.
</required_sections>
<current_plan>
`
	plan := formatPlan(st.Todos)
	reply, streamErr := a.call(ctx, phaseHandoff, a.request(append(slices.Clone(st.Window), &message.Message{Role: message.RoleDeveloper, Content: handoffPreamble + plan + "\n</current_plan>"}), st.prefix()), nil)
	handoff := replyText(reply)
	if streamErr != nil || strings.TrimSpace(handoff) == "" {
		slog.WarnContext(ctx, "the model gave no handoff; using plan-derived fallback text",
			"area", telemetry.AreaModelTasks, "error", streamErr)
		return "Handoff (fallback — model handoff stream failed or was empty).\nThis is work in progress; complete the remaining todos of the plan document and this list.\n\n" + plan, true
	}
	return handoff, false
}

// formatPlan is todos as a handoff quotes them: numbered, each todo with
// its status and description.
func formatPlan(todos []agenthost.Todo) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Active plan (%d todos):\n", len(todos))
	for i, todo := range todos {
		fmt.Fprintf(&b, "%d. [%s] %s\n", i+1, todo.Status, todo.Title)
		if todo.Description != "" {
			fmt.Fprintf(&b, "   Description: %s\n", todo.Description)
		}
	}
	return strings.TrimRight(b.String(), "\n")
}
