package telemetry

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// ModelIdentity is the static identity of a model's requests.
type ModelIdentity struct {
	// Provider is a closed enum: anthropic | openai | unknown.
	Provider string
	// Model is the deployment or model id (configuration, low cardinality).
	Model string
}

func (id ModelIdentity) provider() string {
	if id.Provider == "" {
		return GenAIProviderUnknown
	}
	return id.Provider
}

// ProviderStatus is HTTP metadata a provider error may carry. A model span
// reads it with errors.As when the request fails.
type ProviderStatus interface {
	error
	ProviderHTTPStatus() int
	ProviderErrorCode() string
}

// ClassedError is an error that names its class, for the error.type of
// the span or log that records it.
type ClassedError interface {
	error
	ErrorClass() string
}

// ErrorType is err's error.type: a cancelled or timed-out context, the
// class err names (ClassedError), or other.
func ErrorType(err error) string {
	classed, ok := errors.AsType[ClassedError](err)
	switch {
	case err == nil:
		return ErrorClassOK
	case errors.Is(err, context.Canceled):
		return ErrorClassCancelled
	case errors.Is(err, context.DeadlineExceeded):
		return ErrorClassTimeout
	case ok:
		return classed.ErrorClass()
	}
	return ErrorClassOther
}

// TokenUsage is provider-reported token consumption for one model invoke.
type TokenUsage struct {
	Input      int
	Output     int
	Reasoning  int
	Cached     int
	CacheWrite int
}

// ModelCall is the static identity of one model request's span: its
// model, its phase, and the session and agent that made it.
type ModelCall struct {
	Model   ModelIdentity
	Phase   string
	Session string
	Agent   string
}

// ModelSpan is an in-flight chat span. Call End once.
type ModelSpan struct {
	ctx     context.Context
	span    trace.Span
	call    ModelCall
	started time.Time
}

// StartModelSpan starts the chat span of the model request c (the GenAI
// semantic conventions' client span, chat {model}).
func StartModelSpan(ctx context.Context, c ModelCall) (context.Context, *ModelSpan) {
	attrs := append(identity(c.Session, c.Agent),
		attribute.String(AttrGenAIOperationName, OperationChat),
		attribute.String(AttrGenAIProviderName, c.Model.provider()),
		attribute.String(AttrModelPhase, c.Phase),
	)
	if c.Model.Model != "" {
		attrs = append(attrs, attribute.String(AttrGenAIRequestModel, c.Model.Model))
	}
	started := time.Now()
	ctx, span := Tracer().Start(ctx, SpanName(OperationChat, c.Model.Model), trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attrs...))
	return ctx, &ModelSpan{ctx: ctx, span: span, call: c, started: started}
}

// identity is the static attributes every span of a session carries: its
// conversation id and its agent, when it has them.
func identity(session, agent string) []attribute.KeyValue {
	var attrs []attribute.KeyValue
	if session != "" {
		attrs = append(attrs, attribute.String(AttrGenAIConversationID, session))
	}
	if agent != "" {
		attrs = append(attrs, attribute.String(AttrGenAIAgentName, agent))
	}
	return attrs
}

// End ends the chat span with its outcome and, on failure, error.type (a
// closed class), the provider's HTTP status and error code; it records the
// provider-reported usage on the span and in the GenAI metrics. Call it
// once.
func (m *ModelSpan) End(err error, usage TokenUsage) {
	outcome, errType := OutcomeOK, ""
	attrs := []attribute.KeyValue{}
	if err != nil {
		errType = ErrorType(err)
		attrs = append(attrs, attribute.String(AttrErrorType, errType))
		if ps, ok := errors.AsType[ProviderStatus](err); ok {
			attrs = append(attrs, attribute.Int(AttrHTTPStatus, ps.ProviderHTTPStatus()))
			if code := ps.ProviderErrorCode(); code != "" {
				attrs = append(attrs, attribute.String(AttrErrorCode, code[:min(len(code), 64)]))
			}
		}
		outcome = OutcomeError
		if errType == ErrorClassCancelled {
			outcome = OutcomeCancelled
		}
		m.span.RecordError(err)
		m.span.SetStatus(codes.Error, errType)
	}
	for _, u := range []struct {
		key string
		n   int
	}{
		{AttrGenAIInputTokens, usage.Input},
		{AttrGenAIOutputTokens, usage.Output},
		{AttrGenAICachedTokens, usage.Cached},
		{AttrGenAICacheWriteTokens, usage.CacheWrite},
	} {
		if u.n > 0 {
			attrs = append(attrs, attribute.Int(u.key, u.n))
		}
	}
	m.span.SetAttributes(append(attrs, attribute.String(AttrOutcome, outcome))...)
	m.span.End()
	labels := []attribute.KeyValue{
		attribute.String(AttrGenAIOperationName, OperationChat),
		attribute.String(AttrGenAIProviderName, m.call.Model.provider()),
		attribute.String(AttrGenAIRequestModel, m.call.Model.Model),
		attribute.String(LabelAgent, m.call.Agent),
		attribute.String(LabelModelPhase, m.call.Phase),
	}
	if errType != "" {
		labels = append(labels, attribute.String(LabelErrorType, errType))
	}
	duration, _ := Meter().Float64Histogram(MetricModelDuration, metric.WithDescription("GenAI operation duration"), metric.WithUnit("s"))
	duration.Record(m.ctx, time.Since(m.started).Seconds(), metric.WithAttributes(labels...))
	tokens, _ := Meter().Int64Histogram(MetricTokenUsage, metric.WithDescription("Provider-reported tokens of each GenAI operation"), metric.WithUnit("{token}"))
	for _, t := range []struct {
		kind string
		n    int
	}{{"input", usage.Input}, {"output", usage.Output}, {"reasoning", usage.Reasoning}} {
		if t.n > 0 {
			tokens.Record(m.ctx, int64(t.n), metric.WithAttributes(append(labels, attribute.String(AttrGenAITokenType, t.kind))...))
		}
	}
}
