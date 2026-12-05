package telemetry

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

// InstrumentationName is the OpenTelemetry instrumentation scope for Tacklr.
const InstrumentationName = "github.com/ryanaldo34/tacklr"

// Tracer is otel.Tracer(InstrumentationName) on the process-wide provider.
func Tracer() trace.Tracer {
	return otel.Tracer(InstrumentationName)
}

// SetTracerProvider installs tp as the process-wide TracerProvider.
func SetTracerProvider(tp trace.TracerProvider) {
	if tp == nil {
		tp = tracenoop.NewTracerProvider()
	}
	otel.SetTracerProvider(tp)
}

// Meter is otel.Meter(InstrumentationName) on the process-wide provider. A
// metric is recorded on the instrument it gives at the time of recording,
// so a provider set later takes effect.
func Meter() metric.Meter {
	return otel.Meter(InstrumentationName)
}

// SetMeterProvider installs mp as the process-wide MeterProvider. Hosts
// usually get this from export.Init (package telemetry/export). Pass nil
// for noop.
func SetMeterProvider(mp metric.MeterProvider) {
	if mp == nil {
		mp = noop.NewMeterProvider()
	}
	otel.SetMeterProvider(mp)
}

type agentContextKey struct{}

// ContextWithAgent attaches the agent's name.
func ContextWithAgent(ctx context.Context, agent string) context.Context {
	return context.WithValue(ctx, agentContextKey{}, agent)
}

// AgentFromContext is the agent's name, or "".
func AgentFromContext(ctx context.Context) string {
	s, _ := ctx.Value(agentContextKey{}).(string)
	return s
}

type sessionIDContextKey struct{}

// ContextWithSessionID attaches the session id (gen_ai.conversation.id).
func ContextWithSessionID(ctx context.Context, sessionID string) context.Context {
	return context.WithValue(ctx, sessionIDContextKey{}, sessionID)
}

// SessionIDFromContext returns the session id or "".
func SessionIDFromContext(ctx context.Context) string {
	s, _ := ctx.Value(sessionIDContextKey{}).(string)
	return s
}

// Identity is the static attributes every span of a session carries: its
// conversation id and its agent, when ctx has them.
func Identity(ctx context.Context) []attribute.KeyValue {
	var attrs []attribute.KeyValue
	if sid := SessionIDFromContext(ctx); sid != "" {
		attrs = append(attrs, attribute.String(AttrGenAIConversationID, sid))
	}
	if agent := AgentFromContext(ctx); agent != "" {
		attrs = append(attrs, attribute.String(AttrGenAIAgentName, agent))
	}
	return attrs
}

// SpanName is a GenAI span's name: its operation and its target, when it
// has one.
func SpanName(operation, target string) string {
	if target == "" {
		return operation
	}
	return operation + " " + target
}
