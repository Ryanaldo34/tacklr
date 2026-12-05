package telemetry

import (
	"go.opentelemetry.io/otel"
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

// SpanName is a GenAI span's name: its operation and its target, when it
// has one.
func SpanName(operation, target string) string {
	if target == "" {
		return operation
	}
	return operation + " " + target
}
