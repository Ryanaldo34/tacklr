package model

import (
	"cmp"
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/internal/telemetry"
)

// Call is the static identity of one model request's span: its
// provider (anthropic, openai; empty is unknown) and model id, its phase,
// and the session and agent that made it.
type Call struct {
	Provider string
	Model    string
	Phase    string
	Session  string
	Agent    string
}

// Span is an in-flight chat span. Call End once.
type Span struct {
	ctx     context.Context
	span    trace.Span
	call    Call
	started time.Time
}

// StartSpan starts the chat span of the model request c (the GenAI
// semantic conventions' client span, chat {model}).
func StartSpan(ctx context.Context, c Call) (context.Context, *Span) {
	c.Provider = cmp.Or(c.Provider, telemetry.GenAIProviderUnknown)
	attrs := append(telemetry.Identity(c.Session, c.Agent),
		attribute.String(telemetry.AttrGenAIOperationName, telemetry.OperationChat),
		attribute.String(telemetry.AttrGenAIProviderName, c.Provider),
		attribute.String(telemetry.AttrModelPhase, c.Phase),
	)
	if c.Model != "" {
		attrs = append(attrs, attribute.String(telemetry.AttrGenAIRequestModel, c.Model))
	}
	started := time.Now()
	ctx, span := telemetry.Tracer().Start(ctx, telemetry.SpanName(telemetry.OperationChat, c.Model), trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attrs...))
	return ctx, &Span{ctx: ctx, span: span, call: c, started: started}
}

// End ends the chat span with its outcome and, on failure, error.type (a
// closed class), the provider's HTTP status and error code, and logs the
// error's text (provider.failed) unless it was a cancel; it records the
// provider-reported usage on the span and in the GenAI metrics. Call it
// once.
func (m *Span) End(err error, usage Usage) {
	outcome, errType := telemetry.OutcomeOK, ""
	attrs := []attribute.KeyValue{}
	if err != nil {
		errType = telemetry.ErrorType(err)
		attrs = append(attrs, attribute.String(telemetry.AttrErrorType, errType))
		if ps, ok := errors.AsType[telemetry.ProviderStatus](err); ok {
			attrs = append(attrs, attribute.Int(telemetry.AttrHTTPStatus, ps.ProviderHTTPStatus()))
			if code := ps.ProviderErrorCode(); code != "" {
				attrs = append(attrs, attribute.String(telemetry.AttrErrorCode, code[:min(len(code), 64)]))
			}
		}
		outcome = telemetry.OutcomeError
		if errType == telemetry.ErrorClassCancelled {
			outcome = telemetry.OutcomeCancelled
		}
		m.span.RecordError(err)
		m.span.SetStatus(codes.Error, errType)
		if outcome == telemetry.OutcomeError {
			telemetry.EmitEventSeverity(m.ctx, telemetry.EventProviderFailed, log.SeverityError, attribute.String(telemetry.EventAttrError, err.Error()))
		}
	}
	for _, u := range []struct {
		key string
		n   int
	}{
		{telemetry.AttrGenAIInputTokens, usage.Input},
		{telemetry.AttrGenAIOutputTokens, usage.Output},
		{telemetry.AttrGenAICachedTokens, usage.Cached},
		{telemetry.AttrGenAICacheWriteTokens, usage.CacheWrite},
	} {
		if u.n > 0 {
			attrs = append(attrs, attribute.Int(u.key, u.n))
		}
	}
	m.span.SetAttributes(append(attrs, attribute.String(telemetry.AttrOutcome, outcome))...)
	m.span.End()
	labels := []attribute.KeyValue{
		attribute.String(telemetry.AttrGenAIOperationName, telemetry.OperationChat),
		attribute.String(telemetry.AttrGenAIProviderName, m.call.Provider),
		attribute.String(telemetry.AttrGenAIRequestModel, m.call.Model),
		attribute.String(telemetry.LabelAgent, m.call.Agent),
		attribute.String(telemetry.LabelModelPhase, m.call.Phase),
	}
	if errType != "" {
		labels = append(labels, attribute.String(telemetry.LabelErrorType, errType))
	}
	duration, _ := telemetry.Meter().Float64Histogram(telemetry.MetricModelDuration, metric.WithDescription("GenAI operation duration"), metric.WithUnit("s"))
	duration.Record(m.ctx, time.Since(m.started).Seconds(), metric.WithAttributes(labels...))
	tokens, _ := telemetry.Meter().Int64Histogram(telemetry.MetricTokenUsage, metric.WithDescription("Provider-reported tokens of each GenAI operation"), metric.WithUnit("{token}"))
	for _, t := range []struct {
		kind string
		n    int
	}{{"input", usage.Input}, {"output", usage.Output}, {"reasoning", usage.Reasoning}} {
		if t.n > 0 {
			tokens.Record(m.ctx, int64(t.n), metric.WithAttributes(append(labels, attribute.String(telemetry.AttrGenAITokenType, t.kind))...))
		}
	}
}
