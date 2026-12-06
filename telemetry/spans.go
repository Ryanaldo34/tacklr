package telemetry

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Tool is the static identity of one tool call's span.
type Tool struct {
	Name      string
	Namespace string
	// CallID is the model's id of the call (gen_ai.tool.call.id), to find
	// the span of one call.
	CallID string
	// Type is ToolTypeFunction for a host's tool, ToolTypeExtension for an
	// MCP server's.
	Type string
	// Session and Agent are the session that made the call and its agent.
	Session string
	Agent   string
}

// ToolSpan is an in-flight execute_tool span. Call Finish once. The
// harness sets Instruction (run, ask or deny), its Reason and Rewritten
// (an After changed the result) as the call goes, and Finish records
// them.
type ToolSpan struct {
	Instruction string
	Reason      string
	Rewritten   bool

	ctx   context.Context
	span  trace.Span
	start time.Time
	tool  Tool
}

// StartToolSpan starts the execute_tool span of one tool call.
func StartToolSpan(ctx context.Context, t Tool) (context.Context, *ToolSpan) {
	attrs := append(identity(t.Session, t.Agent),
		attribute.String(AttrGenAIOperationName, OperationExecuteTool),
		attribute.String(AttrGenAIToolName, t.Name),
		attribute.String(AttrGenAIToolCallID, t.CallID),
		attribute.String(AttrGenAIToolType, t.Type),
	)
	if t.Namespace != "" {
		attrs = append(attrs, attribute.String(AttrToolNS, t.Namespace))
	}
	ctx, span := Tracer().Start(ctx, SpanName(OperationExecuteTool, t.Name), trace.WithAttributes(attrs...))
	return ctx, &ToolSpan{ctx: ctx, span: span, start: time.Now(), tool: t}
}

// Finish ends the tool span with status (success, error, parked: it asks
// its user, or expired: the user's credentials expired) and counts the
// call. A failure's text goes to the span's tool.failed log, and the
// instruction's reason to its tool.instruction log.
func (t *ToolSpan) Finish(status string, err error) {
	if t.Reason != "" {
		EmitEvent(t.ctx, EventToolInstruction, attribute.String(EventAttrReason, t.Reason))
	}
	outcome := OutcomeOK
	switch {
	case status == OutcomeParked || status == OutcomeExpired:
		outcome = status
	case err != nil || status == "error":
		outcome = OutcomeError
		t.span.SetAttributes(attribute.String(AttrErrorType, ErrorClassOther))
		t.span.SetStatus(codes.Error, ErrorClassOther)
		if err != nil {
			EmitEventSeverity(t.ctx, EventToolFailed, log.SeverityWarn, attribute.String(EventAttrError, err.Error()))
		}
	}
	t.span.SetAttributes(attribute.String(AttrOutcome, outcome), attribute.Bool(AttrToolRewritten, t.Rewritten))
	if t.Instruction != "" {
		t.span.SetAttributes(attribute.String(AttrToolInstruction, t.Instruction))
	}
	t.span.End()
	attrs := metric.WithAttributes(
		attribute.String(LabelAgent, t.tool.Agent),
		attribute.String(LabelTool, t.tool.Name),
		attribute.String(LabelToolNS, t.tool.Namespace),
		attribute.String(LabelStatus, status),
	)
	calls, _ := Meter().Int64Counter(MetricToolCalls, metric.WithDescription("Tool invocations by name and status"))
	calls.Add(t.ctx, 1, attrs)
	duration, _ := Meter().Float64Histogram(MetricToolDuration, metric.WithDescription("Tool invocation duration"), metric.WithUnit("s"))
	duration.Record(t.ctx, time.Since(t.start).Seconds(), attrs)
}
