package telemetry_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	lognoop "go.opentelemetry.io/otel/log/noop"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/internal/provider"
	"github.com/ryanaldo34/tacklr/internal/testcreds"
	"github.com/ryanaldo34/tacklr/telemetry"
	"github.com/ryanaldo34/tacklr/vfs/mount"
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
	telemetry.SetTracerProvider(tp)
	telemetry.SetMeterProvider(mp)
	otel.SetLoggerProvider(lp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		telemetry.SetTracerProvider(nil)
		telemetry.SetMeterProvider(nil)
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
	return append([]string(nil), r.events...)
}

// count is the sum of the int64 counter name over the data points that
// carry every attribute of attrs.
func (o observed) count(t *testing.T, name string, attrs ...attribute.KeyValue) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := o.metrics.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	var n int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			sum, ok := m.Data.(metricdata.Sum[int64])
			if m.Name != name || !ok {
				continue
			}
			for _, dp := range sum.DataPoints {
				if hasAll(dp.Attributes, attrs) {
					n += dp.Value
				}
			}
		}
	}
	return n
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
// the provider's error code (cut to 64 bytes). The GenAI metrics count its
// duration and its tokens by type.
func TestModelSpan_recordsTheRequestAndItsOutcome(t *testing.T) {
	o := observe(t)
	code := strings.Repeat("c", 80)
	rateLimited := fmt.Errorf("invoke: %w", &provider.APIStatusError{Status: http.StatusTooManyRequests, Body: "slow down", Code: code})
	gpt := telemetry.ModelIdentity{Provider: telemetry.GenAIProviderOpenAI, Model: "gpt-4o"}
	call := func(model telemetry.ModelIdentity, phase string) telemetry.ModelCall {
		return telemetry.ModelCall{Model: model, Phase: phase, Session: "s1", Agent: "agent-1"}
	}

	_, ok := telemetry.StartModelSpan(t.Context(), call(gpt, "turn"))
	ok.End(nil, telemetry.TokenUsage{Input: 10, Output: 5, Reasoning: 2, Cached: 4, CacheWrite: 3})
	_, limited := telemetry.StartModelSpan(t.Context(), call(gpt, "handoff"))
	limited.End(rateLimited, telemetry.TokenUsage{})
	_, cancelled := telemetry.StartModelSpan(t.Context(), call(telemetry.ModelIdentity{Model: "llama"}, "compress"))
	cancelled.End(context.Canceled, telemetry.TokenUsage{})
	_, bare := telemetry.StartModelSpan(t.Context(), telemetry.ModelCall{Phase: "compress"})
	bare.End(nil, telemetry.TokenUsage{})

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
	if failed.Status().Code != codes.Error {
		t.Fatalf("rate-limited span status = %v, want an error", failed.Status())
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

// classed is an error that names its class.
type classed string

func (c classed) Error() string      { return string(c) }
func (c classed) ErrorClass() string { return string(c) }

// TestErrorType_isTheContextsOrTheClassTheErrorNames: an error's type is
// its cancelled or timed-out context, else the class it names, else other.
func TestErrorType_isTheContextsOrTheClassTheErrorNames(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		err  error
		want string
	}{
		{nil, telemetry.ErrorClassOK},
		{fmt.Errorf("stream: %w", context.Canceled), telemetry.ErrorClassCancelled},
		{context.DeadlineExceeded, telemetry.ErrorClassTimeout},
		{fmt.Errorf("stream: %w", classed("max_tokens")), "max_tokens"},
		{errors.New("upstream timeout"), telemetry.ErrorClassOther},
	} {
		if got := telemetry.ErrorType(tc.err); got != tc.want {
			t.Errorf("ErrorType(%v) = %s, want %s", tc.err, got, tc.want)
		}
	}
}

// TestToolSpan_recordsTheCallsOutcome: a tool call is an execute_tool
// span of its name, call id and type, with the session and agent that
// made it, the instruction it ran under and whether an After rewrote its
// result: it ends ok, as an error (whose text is on its tool.failed log),
// parked on an ask (whose reason is on its tool.instruction log), or
// expired on the user's credentials. The tool metrics count each under
// the agent. An event needs a name.
func TestToolSpan_recordsTheCallsOutcome(t *testing.T) {
	o := observe(t)
	_, okTool := telemetry.StartToolSpan(t.Context(), telemetry.Tool{Name: "grep", CallID: "call-1", Type: telemetry.ToolTypeFunction, Session: "s1", Agent: "agent-1"})
	okTool.Instruction, okTool.Rewritten = "run", true
	okTool.Finish("success", nil)
	_, failedTool := telemetry.StartToolSpan(t.Context(), telemetry.Tool{Name: "read", Namespace: "docs", CallID: "call-2", Type: telemetry.ToolTypeExtension, Session: "s1", Agent: "agent-1"})
	failedTool.Finish("error", errors.New("boom"))
	_, parked := telemetry.StartToolSpan(t.Context(), telemetry.Tool{Name: "deploy", CallID: "call-3", Type: telemetry.ToolTypeFunction, Session: "s1", Agent: "agent-1"})
	parked.Instruction, parked.Reason = "ask", "deploys to production"
	parked.Finish(telemetry.OutcomeParked, nil)
	_, expired := telemetry.StartToolSpan(t.Context(), telemetry.Tool{Name: "sync", CallID: "call-4", Type: telemetry.ToolTypeFunction, Session: "s1", Agent: "agent-1"})
	expired.Finish(telemetry.OutcomeExpired, errors.New("expired"))
	telemetry.EmitEvent(t.Context(), "")

	session := attribute.String(telemetry.AttrGenAIConversationID, "s1")
	o.span(t, "execute_tool grep", session, attribute.String(telemetry.AttrGenAIToolCallID, "call-1"), attribute.String(telemetry.AttrOutcome, telemetry.OutcomeOK), attribute.String(telemetry.AttrToolInstruction, "run"), attribute.Bool(telemetry.AttrToolRewritten, true))
	if s := o.span(t, "execute_tool read", attribute.String(telemetry.AttrToolNS, "docs"), attribute.String(telemetry.AttrGenAIToolType, telemetry.ToolTypeExtension), attribute.String(telemetry.AttrOutcome, telemetry.OutcomeError)); s.Status().Code != codes.Error {
		t.Fatalf("failed tool span status = %v, want an error", s.Status())
	}
	o.span(t, "execute_tool deploy", attribute.String(telemetry.AttrOutcome, telemetry.OutcomeParked), attribute.String(telemetry.AttrToolInstruction, "ask"))
	o.span(t, "execute_tool sync", attribute.String(telemetry.AttrOutcome, telemetry.OutcomeExpired))
	agent := attribute.String(telemetry.LabelAgent, "agent-1")
	for _, status := range []string{"success", "error", telemetry.OutcomeParked, telemetry.OutcomeExpired} {
		if got := o.count(t, telemetry.MetricToolCalls, agent, attribute.String(telemetry.LabelStatus, status)); got != 1 {
			t.Errorf("%s calls = %d, want 1", status, got)
		}
	}
	if events := strings.Join(o.events.names(), " "); events != telemetry.EventToolFailed+"/WARN "+telemetry.EventToolInstruction+"/INFO" {
		t.Errorf("events = %v, want the failed tool's and the ask's reason", events)
	}
}

// TestCarrier_continuesOrLinksTheSpanItCarries: a carrier of a span gives
// a context whose spans are its children, and a link to it; a context with
// no span has no carrier, and no carrier changes no context and links
// nothing.
func TestCarrier_continuesOrLinksTheSpanItCarries(t *testing.T) {
	observe(t)
	ctx, span := telemetry.Tracer().Start(t.Context(), "prompt")
	defer span.End()

	carrier, none := telemetry.Inject(ctx), telemetry.Inject(t.Context())
	link, linked := carrier.Link()
	_, child := telemetry.Tracer().Start(carrier.Context(context.Background()), "turn")
	_, unlinked := none.Link()

	parent := child.(sdktrace.ReadOnlySpan).Parent()
	if parent.SpanID() != span.SpanContext().SpanID() || !linked || link.SpanContext.SpanID() != span.SpanContext().SpanID() {
		t.Fatalf("child of %v, link %v %v; want the carried span", parent.SpanID(), link.SpanContext.SpanID(), linked)
	}
	if none != nil || unlinked || none.Context(t.Context()) != t.Context() {
		t.Fatalf("carrier of no span = %v, linked %v; want none", none, unlinked)
	}
}

// TestTransport_carriesTheTraceToTheSystemItReaches: a request through the
// transport carries its context's trace, which the server it reaches
// continues; a request with no span carries none.
func TestTransport_carriesTheTraceToTheSystemItReaches(t *testing.T) {
	observe(t)
	got := make(chan trace.SpanContext, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		got <- trace.SpanContextFromContext(telemetry.FromHeaders(r.Context(), r.Header))
	}))
	t.Cleanup(srv.Close)
	client := &http.Client{Transport: telemetry.Transport(nil)}
	send := func(ctx context.Context) trace.SpanContext {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return <-got
	}
	ctx, span := telemetry.Tracer().Start(t.Context(), "execute_tool search")
	defer span.End()

	traced, untraced := send(ctx), send(t.Context())

	if traced.TraceID() != span.SpanContext().TraceID() || untraced.IsValid() {
		t.Fatalf("traced = %v, untraced = %v; want the caller's trace, then none", traced.TraceID(), untraced)
	}
}

// brokenStore is a host's Credentials whose store cannot be reached.
type brokenStore struct{}

func (brokenStore) Get(context.Context, string, string) (mount.Credential, error) {
	return mount.Credential{}, errors.New("the store is down")
}

func (brokenStore) Refresh(context.Context, string, mount.Credential) (mount.Credential, error) {
	return mount.Credential{}, errors.New("the store is down")
}

// TestCredentials_spansEachGetAndRefreshWithItsOutcome: each get and
// refresh of the host's credentials is a span with the provider and the
// outcome, and a failure, or a refresh, is a log event; none means none.
func TestCredentials_spansEachGetAndRefreshWithItsOutcome(t *testing.T) {
	o := observe(t)
	drive := mount.Credential{Name: "drive", Provider: mount.ProviderGoogleDrive, Token: "old"}
	host := testcreds.New(drive)
	host.Renews(mount.Credential{Name: "drive", Provider: mount.ProviderGoogleDrive, Token: "new"})
	creds, broken := telemetry.Credentials(host), telemetry.Credentials(brokenStore{})

	_, getErr := creds.Get(t.Context(), "s", "drive")
	refreshed, refreshErr := creds.Refresh(t.Context(), "s", drive)
	_, lapsedErr := creds.Refresh(t.Context(), "s", refreshed)
	_, brokenErr := broken.Get(t.Context(), "s", "drive")

	if getErr != nil || refreshErr != nil || !errors.Is(lapsedErr, mount.ErrAuthExpired) || brokenErr == nil || telemetry.Credentials(nil) != nil {
		t.Fatalf("get %v, refresh %v, lapsed %v, broken %v; want the host's outcomes", getErr, refreshErr, lapsedErr, brokenErr)
	}
	gdrive := attribute.String(telemetry.AttrCredentialProvider, mount.ProviderGoogleDrive)
	o.span(t, telemetry.OperationGetCredential, gdrive, attribute.String(telemetry.AttrOutcome, telemetry.OutcomeOK))
	o.span(t, telemetry.OperationRefreshCredential, gdrive, attribute.String(telemetry.AttrOutcome, telemetry.OutcomeOK))
	o.span(t, telemetry.OperationRefreshCredential, gdrive, attribute.String(telemetry.AttrOutcome, telemetry.OutcomeExpired))
	o.span(t, telemetry.OperationGetCredential, attribute.String(telemetry.AttrOutcome, telemetry.OutcomeError))
	if events := strings.Join(o.events.names(), " "); events != "credential.refreshed/INFO credential.refresh_failed/WARN credential.get_failed/WARN" {
		t.Errorf("events = %v, want the refresh, then the failures", events)
	}
}
