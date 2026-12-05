// Package telemetry is Tacklr's OpenTelemetry instrumentation: spans,
// metrics and log events on the process-wide OpenTelemetry providers, and
// the Carrier that takes a turn's trace across what a context cannot (a
// wake, a durable step, a journal, an HTTP request). A turn is one trace
// from the client's request to the answer (docs/telemetry.md). It depends
// only on the OpenTelemetry API, so it builds anywhere the harness does.
// Package telemetry/export installs the SDK providers and exporters (OTLP,
// Prometheus) a host process sends them to.
//
// It is plumbing only: the GenAI chat and execute_tool spans, the context
// values every span of a session carries, and the attribute and metric
// names they share. The harness and the engine own their own spans, logs
// and metrics. Hosts must not start tacklr spans or record harness
// metrics; that can break traces and double-count metrics.
package telemetry
