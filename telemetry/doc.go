// Package telemetry is Tacklr's OpenTelemetry instrumentation: spans,
// metrics and log events on the process-wide OpenTelemetry providers, and
// the Carrier that takes a turn's trace across what a context cannot (a
// wake in a session's log, a call to an agent host). A turn is one trace
// from the app's request to the answer, through the engine and the agent
// host. It depends only on the OpenTelemetry API. Package
// telemetry/export installs the SDK providers and exporters (OTLP,
// Prometheus) a process sends them to.
//
// It is plumbing only: the span, attribute and metric names the engine
// and the SDK share. Programs built with the SDK must not start tacklr
// spans or record its metrics; that can break traces and double-count
// metrics.
package telemetry
