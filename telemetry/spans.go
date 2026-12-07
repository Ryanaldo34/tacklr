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

// ToolSpan is an in-flight execute_tool span. Call End once.
type ToolSpan struct {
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

// End ends the tool span with outcome and attrs, and counts the call by
// its outcome. A failure (OutcomeError) marks the span, and err's text
// goes to its tool.failed log.
func (t *ToolSpan) End(outcome string, err error, attrs ...attribute.KeyValue) {
	if outcome == OutcomeError {
		t.span.SetAttributes(attribute.String(AttrErrorType, ErrorClassOther))
		t.span.SetStatus(codes.Error, ErrorClassOther)
		EmitEventSeverity(t.ctx, EventToolFailed, log.SeverityWarn, attribute.String(EventAttrError, err.Error()))
	}
	t.span.SetAttributes(append(attrs, attribute.String(AttrOutcome, outcome))...)
	t.span.End()
	labels := metric.WithAttributes(
		attribute.String(LabelAgent, t.tool.Agent),
		attribute.String(LabelTool, t.tool.Name),
		attribute.String(LabelToolNS, t.tool.Namespace),
		attribute.String(LabelStatus, outcome),
	)
	calls, _ := Meter().Int64Counter(MetricToolCalls, metric.WithDescription("Tool invocations by name and outcome"))
	calls.Add(t.ctx, 1, labels)
	duration, _ := Meter().Float64Histogram(MetricToolDuration, metric.WithDescription("Tool invocation duration"), metric.WithUnit("s"))
	duration.Record(t.ctx, time.Since(t.start).Seconds(), labels)
}
