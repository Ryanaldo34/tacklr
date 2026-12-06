package telemetry

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
)

// Logger is Tacklr's logger on the process-wide LoggerProvider.
func Logger() log.Logger {
	return otel.GetLoggerProvider().Logger(InstrumentationName)
}

// EmitEvent emits an OTel log record named name, in the span of ctx, at
// Info; EmitEventSeverity takes another severity.
func EmitEvent(ctx context.Context, name string, attrs ...attribute.KeyValue) {
	EmitEventSeverity(ctx, name, log.SeverityInfo, attrs...)
}

// EmitEventSeverity is EmitEvent with an explicit severity.
func EmitEventSeverity(ctx context.Context, name string, severity log.Severity, attrs ...attribute.KeyValue) {
	var rec log.Record
	rec.SetTimestamp(time.Now())
	rec.SetObservedTimestamp(time.Now())
	rec.SetEventName(name)
	rec.SetSeverity(severity)
	rec.SetBody(attribute.StringValue(name))
	if len(attrs) > 0 {
		rec.AddAttributes(attrs...)
	}
	Logger().Emit(ctx, rec)
}
