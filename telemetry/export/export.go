// Package export installs the OpenTelemetry SDK providers a Tacklr host process
// sends its telemetry to: OTLP traces, metrics and logs (Init), or a
// Prometheus scrape (PrometheusMeterProvider). The default target is the LGTM
// stack through one OTLP endpoint (Grafana Alloy or the OpenTelemetry
// Collector, then Tempo, Loki, Mimir and Grafana).
package export

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/log"
	lognoop "go.opentelemetry.io/otel/log/noop"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/ryanaldo34/tacklr/telemetry"
)

// Config is the host-facing OTLP setup. An empty OTLPEndpoint (and no
// OTEL_EXPORTER_OTLP_ENDPOINT) installs a tracer that does not export.
type Config struct {
	ServiceName    string
	ServiceVersion string
	// OTLPEndpoint is host:port or a URL; empty is
	// OTEL_EXPORTER_OTLP_ENDPOINT.
	OTLPEndpoint string
	// Protocol is "grpc" (the default) or "http".
	Protocol string
	Insecure bool
	// SampleRatio is the share of traces sampled, in (0,1]; zero or less
	// samples every trace.
	SampleRatio    float64
	DisableMetrics bool
	DisableLogs    bool
}

// Init installs the W3C propagator (trace context and baggage) and the
// process-wide TracerProvider, so a turn's trace crosses every process and
// system it touches. With an endpoint, it also installs a MeterProvider
// and a LoggerProvider that export there, unless DisableMetrics or
// DisableLogs leaves the one installed as it is. With no endpoint the
// tracer makes spans that export nothing, which give the trace's context
// to the next process, and the meter and logger providers are no-ops. Its
// traces are sampled by SampleRatio, parent-based: a span follows the
// sampling decision of the trace it joins, so a trace is whole or absent.
// It fails on an unknown protocol or an exporter the OTel SDK cannot
// build, and then installs nothing. It returns the shutdown of the
// providers it built, which flushes them.
func Init(ctx context.Context, cfg Config) (func(context.Context) error, error) {
	s, err := resolve(cfg)
	if err != nil {
		return nil, err
	}
	res := Resource(cfg.ServiceName, cfg.ServiceVersion)
	var opts []sdktrace.TracerProviderOption
	if s.host != "" {
		traces, err := s.traceExporter(ctx)
		if err != nil {
			return nil, err
		}
		opts = []sdktrace.TracerProviderOption{
			sdktrace.WithBatcher(traces, sdktrace.WithBatchTimeout(2*time.Second)),
			sdktrace.WithResource(res),
			sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(s.ratio))),
		}
	}
	tp := sdktrace.NewTracerProvider(opts...)
	shutdowns := []func(context.Context) error{tp.Shutdown}
	shutdown := func(ctx context.Context) error {
		var errs []error
		for _, f := range shutdowns {
			errs = append(errs, f(ctx))
		}
		return errors.Join(errs...)
	}
	var mp metric.MeterProvider
	var lp log.LoggerProvider = lognoop.NewLoggerProvider()
	if s.host != "" && !cfg.DisableMetrics {
		exp, err := s.metricExporter(ctx)
		if err != nil {
			_ = shutdown(ctx)
			return nil, err
		}
		sdk := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res), sdkmetric.WithReader(sdkmetric.NewPeriodicReader(exp, sdkmetric.WithInterval(10*time.Second))))
		mp, shutdowns = sdk, append(shutdowns, sdk.Shutdown)
	}
	if s.host != "" && !cfg.DisableLogs {
		exp, err := s.logExporter(ctx)
		if err != nil {
			_ = shutdown(ctx)
			return nil, err
		}
		sdk := sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithProcessor(sdklog.NewBatchProcessor(exp)))
		lp, shutdowns = sdk, append(shutdowns, sdk.Shutdown)
	}
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	otel.SetTracerProvider(tp)
	if s.host == "" || !cfg.DisableMetrics {
		telemetry.SetMeterProvider(mp)
	}
	if s.host == "" || !cfg.DisableLogs {
		otel.SetLoggerProvider(lp)
	}
	return shutdown, nil
}

// SlogHandler is a slog.Handler that sends each record to the process-wide
// LoggerProvider as an OpenTelemetry log, with the trace and span of its
// context: a host installs it (slog.SetDefault(slog.New(...))) so Tacklr's
// logs, which carry each operation's dynamic values, join its spans.
func SlogHandler() slog.Handler {
	return otelslog.NewHandler(telemetry.InstrumentationName)
}

// settings is where and how the exporters send.
type settings struct {
	// host is the endpoint without its scheme. Empty exports nothing.
	host     string
	http     bool
	insecure bool
	ratio    float64
}

// resolve is cfg's settings, with the endpoint and protocol from the
// environment (OTEL_EXPORTER_OTLP_ENDPOINT and _PROTOCOL) when cfg has
// none. The
// protocol defaults to gRPC; an endpoint without https:// is insecure; a
// sample ratio outside (0,1] samples every trace.
func resolve(cfg Config) (settings, error) {
	endpoint := strings.TrimSpace(cmp.Or(strings.TrimSpace(cfg.OTLPEndpoint), os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")))
	protocol := strings.ToLower(strings.TrimSpace(cmp.Or(strings.TrimSpace(cfg.Protocol), os.Getenv("OTEL_EXPORTER_OTLP_PROTOCOL"), "grpc")))
	s := settings{
		http:     protocol == "http" || protocol == "http/protobuf",
		insecure: cfg.Insecure || !strings.HasPrefix(endpoint, "https://"),
		ratio:    cfg.SampleRatio,
	}
	if !s.http && protocol != "grpc" {
		return settings{}, fmt.Errorf("otel: unknown protocol %q", protocol)
	}
	if s.ratio <= 0 || s.ratio > 1 {
		s.ratio = 1
	}
	s.host = strings.TrimPrefix(strings.TrimPrefix(endpoint, "https://"), "http://")
	return s, nil
}

func (s settings) traceExporter(ctx context.Context) (*otlptrace.Exporter, error) {
	if s.http {
		opts := []otlptracehttp.Option{otlptracehttp.WithEndpoint(s.host)}
		if s.insecure {
			opts = append(opts, otlptracehttp.WithInsecure())
		}
		return otlptrace.New(ctx, otlptracehttp.NewClient(opts...))
	}
	opts := []otlptracegrpc.Option{otlptracegrpc.WithEndpoint(s.host)}
	if s.insecure {
		opts = append(opts, otlptracegrpc.WithInsecure())
	}
	return otlptrace.New(ctx, otlptracegrpc.NewClient(opts...))
}

func (s settings) metricExporter(ctx context.Context) (sdkmetric.Exporter, error) {
	if s.http {
		opts := []otlpmetrichttp.Option{otlpmetrichttp.WithEndpoint(s.host)}
		if s.insecure {
			opts = append(opts, otlpmetrichttp.WithInsecure())
		}
		return otlpmetrichttp.New(ctx, opts...)
	}
	opts := []otlpmetricgrpc.Option{otlpmetricgrpc.WithEndpoint(s.host)}
	if s.insecure {
		opts = append(opts, otlpmetricgrpc.WithInsecure())
	}
	return otlpmetricgrpc.New(ctx, opts...)
}

func (s settings) logExporter(ctx context.Context) (sdklog.Exporter, error) {
	if s.http {
		opts := []otlploghttp.Option{otlploghttp.WithEndpoint(s.host)}
		if s.insecure {
			opts = append(opts, otlploghttp.WithInsecure())
		}
		return otlploghttp.New(ctx, opts...)
	}
	opts := []otlploggrpc.Option{otlploggrpc.WithEndpoint(s.host)}
	if s.insecure {
		opts = append(opts, otlploggrpc.WithInsecure())
	}
	return otlploggrpc.New(ctx, opts...)
}
