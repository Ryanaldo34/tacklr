package model_test

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	lognoop "go.opentelemetry.io/otel/log/noop"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/ryanaldo34/tacklr/internal/model"
	"github.com/ryanaldo34/tacklr/internal/provider"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// observed is what the process-wide providers recorded during a test.
type observed struct {
	spans   *tracetest.SpanRecorder
	metrics *sdkmetric.ManualReader
	events  *eventRecorder
}

// observe installs recording trace, metric and log providers as the
// process-wide ones, and puts back no-op providers when the test ends.
func observe(t *testing.T) observed {
	t.Helper()
	o := observed{spans: tracetest.NewSpanRecorder(), metrics: sdkmetric.NewManualReader(), events: &eventRecorder{}}
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(o.spans))
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(o.metrics))
	lp := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(o.events)))
	otel.SetTracerProvider(tp)
	otel.SetMeterProvider(mp)
	otel.SetLoggerProvider(lp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
		otel.SetMeterProvider(metricnoop.NewMeterProvider())
		otel.SetLoggerProvider(lognoop.NewLoggerProvider())
		_ = tp.Shutdown(context.Background())
		_ = mp.Shutdown(context.Background())
		_ = lp.Shutdown(context.Background())
	})
	return o
}

// eventRecorder is an in-memory log exporter: it keeps each event name
// with its severity.
type eventRecorder struct {
	mu     sync.Mutex
	events []string
}

func (r *eventRecorder) Export(_ context.Context, records []sdklog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, rec := range records {
		r.events = append(r.events, rec.EventName()+"/"+rec.Severity().String())
	}
	return nil
}

func (r *eventRecorder) Shutdown(context.Context) error   { return nil }
func (r *eventRecorder) ForceFlush(context.Context) error { return nil }

func (r *eventRecorder) names() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events)
}

func hasAll(set attribute.Set, attrs []attribute.KeyValue) bool {
	for _, kv := range attrs {
		if v, ok := set.Value(kv.Key); !ok || v != kv.Value {
			return false
		}
	}
	return true
}

// histogram is the count and sum of the histogram name over the data
// points that carry every attribute of attrs.
func (o observed) histogram(t *testing.T, name string, attrs ...attribute.KeyValue) (count uint64, sum float64) {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := o.metrics.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			switch h := m.Data.(type) {
			case metricdata.Histogram[float64]:
				for _, dp := range h.DataPoints {
					if hasAll(dp.Attributes, attrs) {
						count, sum = count+dp.Count, sum+dp.Sum
					}
				}
			case metricdata.Histogram[int64]:
				for _, dp := range h.DataPoints {
					if hasAll(dp.Attributes, attrs) {
						count, sum = count+dp.Count, sum+float64(dp.Sum)
					}
				}
			}
		}
	}
	return count, sum
}

// span is the one ended span named name whose attributes include attrs.
func (o observed) span(t *testing.T, name string, attrs ...attribute.KeyValue) sdktrace.ReadOnlySpan {
	t.Helper()
	var found []sdktrace.ReadOnlySpan
	for _, s := range o.spans.Ended() {
		if s.Name() == name && hasAll(attribute.NewSet(s.Attributes()...), attrs) {
			found = append(found, s)
		}
	}
	if len(found) != 1 {
		t.Fatalf("%d %s spans with %v, want one", len(found), name, attrs)
	}
	return found[0]
}

// TestModelSpan_recordsTheRequestAndItsOutcome: a model request is a
// client span named chat and its model, with its provider, its phase, and
// the session and agent that made it. It ends with its outcome, the
// provider-reported usage and, on failure, error.type, the HTTP status and
// the provider's error code (cut to 64 bytes), with the error's text
// logged unless it was a cancel. The GenAI metrics count its
// duration and its tokens by type.
func TestModelSpan_recordsTheRequestAndItsOutcome(t *testing.T) {
	o := observe(t)
	code := strings.Repeat("c", 80)
	rateLimited := fmt.Errorf("invoke: %w", &provider.APIStatusError{Status: http.StatusTooManyRequests, Body: "slow down", Code: code})
	call := func(provider, id, phase string) model.Call {
		return model.Call{Provider: provider, Model: id, Phase: phase, Session: "s1", Agent: "agent-1"}
	}

	_, ok := model.StartSpan(t.Context(), call(telemetry.GenAIProviderOpenAI, "gpt-4o", "turn"))
	ok.End(nil, model.Usage{Input: 10, Output: 5, Reasoning: 2, Cached: 4, CacheWrite: 3})
	_, limited := model.StartSpan(t.Context(), call(telemetry.GenAIProviderOpenAI, "gpt-4o", "handoff"))
	limited.End(rateLimited, model.Usage{})
	_, cancelled := model.StartSpan(t.Context(), call("", "llama", "compress"))
	cancelled.End(context.Canceled, model.Usage{})
	_, bare := model.StartSpan(t.Context(), model.Call{Phase: "compress"})
	bare.End(nil, model.Usage{})

	turn := o.span(t, "chat gpt-4o", attribute.String(telemetry.AttrModelPhase, "turn"))
	if want := []attribute.KeyValue{
		attribute.String(telemetry.AttrGenAIOperationName, telemetry.OperationChat),
		attribute.String(telemetry.AttrGenAIProviderName, telemetry.GenAIProviderOpenAI),
		attribute.String(telemetry.AttrGenAIRequestModel, "gpt-4o"),
		attribute.String(telemetry.AttrGenAIConversationID, "s1"),
		attribute.String(telemetry.AttrGenAIAgentName, "agent-1"),
		attribute.String(telemetry.AttrOutcome, telemetry.OutcomeOK),
		attribute.Int(telemetry.AttrGenAIInputTokens, 10),
		attribute.Int(telemetry.AttrGenAIOutputTokens, 5),
		attribute.Int(telemetry.AttrGenAICachedTokens, 4),
		attribute.Int(telemetry.AttrGenAICacheWriteTokens, 3),
	}; !hasAll(attribute.NewSet(turn.Attributes()...), want) || turn.SpanKind() != trace.SpanKindClient {
		t.Fatalf("chat span = %v (%v), want %v as a client span", turn.Attributes(), turn.SpanKind(), want)
	}
	failed := o.span(t, "chat gpt-4o",
		attribute.String(telemetry.AttrOutcome, telemetry.OutcomeError),
		attribute.String(telemetry.AttrErrorType, "provider_4xx"),
		attribute.Int(telemetry.AttrHTTPStatus, http.StatusTooManyRequests),
		attribute.String(telemetry.AttrErrorCode, code[:64]))
	if events := strings.Join(o.events.names(), " "); failed.Status().Code != codes.Error || events != telemetry.EventProviderFailed+"/ERROR" {
		t.Fatalf("rate-limited span status = %v, events %v; want an error, logged", failed.Status(), events)
	}
	o.span(t, "chat llama", attribute.String(telemetry.AttrGenAIProviderName, telemetry.GenAIProviderUnknown), attribute.String(telemetry.AttrOutcome, telemetry.OutcomeCancelled))
	o.span(t, "chat", attribute.String(telemetry.AttrGenAIProviderName, telemetry.GenAIProviderUnknown))
	if n, _ := o.histogram(t, telemetry.MetricModelDuration); n != 4 {
		t.Fatalf("operation duration count = %d, want each of the 4 requests once", n)
	}
	agent := attribute.String(telemetry.LabelAgent, "agent-1")
	var tokens []float64
	for _, kind := range []string{"input", "output", "reasoning"} {
		_, sum := o.histogram(t, telemetry.MetricTokenUsage, agent, attribute.String(telemetry.AttrGenAITokenType, kind))
		tokens = append(tokens, sum)
	}
	if tokens[0] != 10 || tokens[1] != 5 || tokens[2] != 2 {
		t.Fatalf("input, output, reasoning tokens = %v, want 10, 5, 2", tokens)
	}
}
