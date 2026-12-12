// Package telemetry is Tacklr's OpenTelemetry instrumentation: spans,
// metrics and log events on the process-wide OpenTelemetry providers, and
// the Carrier that takes a turn's trace across what a context cannot (a
// wake in a session's log, a call to an agent host). A turn is one trace
// from the app's request to the answer, through the engine and the agent
// host. It is a leaf both sides link, and depends only on the OpenTelemetry
// API. Package export installs the SDK providers and exporters (OTLP,
// Prometheus) a process sends them to.
//
// It is plumbing only: the span, attribute and metric names the engine
// and the SDK share.
package telemetry
