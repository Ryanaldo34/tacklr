package export_test

import (
	"context"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	lognoop "go.opentelemetry.io/otel/log/noop"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/ryanaldo34/tacklr/telemetry"
	"github.com/ryanaldo34/tacklr/telemetry/export"
)

// receiver is an OTLP endpoint: it keeps the path or the gRPC method of
// each export it gets.
type receiver struct {
	mu   sync.Mutex
	seen []string
}

func (r *receiver) add(path string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !slices.Contains(r.seen, path) {
		r.seen = append(r.seen, path)
	}
}

func (r *receiver) got() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Sorted(slices.Values(r.seen))
}

// httpReceiver is an OTLP/HTTP endpoint that accepts each export.
func httpReceiver(t *testing.T) (string, *receiver) {
	t.Helper()
	r := &receiver{}
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
		_, _ = io.Copy(io.Discard, req.Body)
		r.add(req.URL.Path)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, r
}

// grpcReceiver is an OTLP/gRPC endpoint that accepts each export.
func grpcReceiver(t *testing.T) (string, *receiver) {
	t.Helper()
	r := &receiver{}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		method, _ := grpc.MethodFromServerStream(stream)
		r.add(method)
		if err := stream.RecvMsg(new(emptypb.Empty)); err != nil {
			return err
		}
		return stream.SendMsg(new(emptypb.Empty))
	}))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String(), r
}

// resetProviders puts back the no-op providers when the test ends: Init
// installs process-wide ones.
func resetProviders(t *testing.T) {
	t.Cleanup(func() {
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
		otel.SetMeterProvider(metricnoop.NewMeterProvider())
		otel.SetLoggerProvider(lognoop.NewLoggerProvider())
	})
}

// emit records one span, one metric and one slog record on the
// process-wide providers.
func emit(ctx context.Context) {
	_, span := telemetry.Tracer().Start(ctx, "export-test")
	span.End()
	turns, _ := telemetry.Meter().Int64Counter("tacklr.turn.total")
	turns.Add(ctx, 1)
	slog.New(export.SlogHandler()).InfoContext(ctx, "exported")
}

// TestInit_exportsEachSignalToTheEndpoint: Init sends traces, metrics and
// logs to the endpoint over OTLP/HTTP or gRPC, or traces alone when the
// others are off; the environment gives the endpoint and the protocol a
// configuration leaves out. Without an endpoint the providers export
// nothing and shut down cleanly.
func TestInit_exportsEachSignalToTheEndpoint(t *testing.T) {
	signals := []string{"/v1/logs", "/v1/metrics", "/v1/traces"}
	methods := []string{
		"/opentelemetry.proto.collector.logs.v1.LogsService/Export",
		"/opentelemetry.proto.collector.metrics.v1.MetricsService/Export",
		"/opentelemetry.proto.collector.trace.v1.TraceService/Export",
	}
	for _, tc := range []struct {
		name     string
		protocol string
		traces   bool
		env      bool
		want     []string
	}{
		{name: "http from the environment", protocol: "http/protobuf", env: true, want: signals},
		{name: "grpc", protocol: "grpc", want: methods},
		{name: "traces only", protocol: "http", traces: true, want: signals[2:]},
		{name: "no endpoint"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := export.Config{Protocol: tc.protocol, DisableMetrics: tc.traces, DisableLogs: tc.traces}
			r := &receiver{}
			switch tc.protocol {
			case "grpc":
				cfg.OTLPEndpoint, r = grpcReceiver(t)
			case "http", "http/protobuf":
				cfg.OTLPEndpoint, r = httpReceiver(t)
			}
			if tc.env {
				t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", cfg.OTLPEndpoint)
				t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", cfg.Protocol)
				cfg.OTLPEndpoint, cfg.Protocol = "", ""
			}
			resetProviders(t)

			shutdown, err := export.Init(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			emit(t.Context())
			err = shutdown(t.Context())

			if got := r.got(); err != nil || !slices.Equal(got, tc.want) {
				t.Fatalf("exports = %q (shutdown %v), want %q", got, err, tc.want)
			}
		})
	}
}

// TestInit_failsOnAnExporterItCannotBuild: an unknown protocol, a context
// that has ended, and a metric or log exporter that the environment gives
// a TLS certificate for an insecure endpoint each fail Init.
func TestInit_failsOnAnExporterItCannotBuild(t *testing.T) {
	endpoint, _ := httpReceiver(t)
	tlsSrv := httptest.NewTLSServer(http.NotFoundHandler())
	certFile := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: tlsSrv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	tlsSrv.Close()
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		name     string
		ctx      context.Context
		protocol string
		env      string
	}{
		{"an unknown protocol", t.Context(), "carrier-pigeon", ""},
		{"an ended context", ended, "http", ""},
		{"a metric exporter with TLS on an insecure endpoint", t.Context(), "http", "OTEL_EXPORTER_OTLP_METRICS_CERTIFICATE"},
		{"a log exporter with TLS on an insecure endpoint", t.Context(), "http", "OTEL_EXPORTER_OTLP_LOGS_CERTIFICATE"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.env != "" {
				t.Setenv(tc.env, certFile)
			}
			resetProviders(t)

			_, err := export.Init(tc.ctx, export.Config{OTLPEndpoint: endpoint, Protocol: tc.protocol})

			if err == nil {
				t.Fatal("init succeeded, want it to fail")
			}
		})
	}
}

// TestPrometheusMeterProvider_recordsIntoTheHostRegistry: a meter provider
// built on a host registry records Tacklr's metrics into it, under the
// default service name when the host gives none; a registry that refuses
// the exporter fails it.
func TestPrometheusMeterProvider_recordsIntoTheHostRegistry(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	mp, err := export.PrometheusMeterProvider(reg, "", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

	turns, _ := mp.Meter(telemetry.InstrumentationName).Int64Counter("tacklr.turn.total")
	turns.Add(t.Context(), 1)
	families, err := reg.Gather()
	_, refused := export.PrometheusMeterProvider(refusing{reg}, "", "")

	if err != nil || refused == nil {
		t.Fatalf("gather %v, a provider on a refusing registry %v; want it to fail", err, refused)
	}
	got := map[string]float64{}
	service := ""
	for _, f := range families {
		for _, m := range f.GetMetric() {
			got[f.GetName()] += m.GetCounter().GetValue()
			for _, l := range m.GetLabel() {
				if f.GetName() == "target_info" && l.GetName() == "service_name" {
					service = l.GetValue()
				}
			}
		}
	}
	if got["tacklr_turn_total"] != 1 || service != "tacklr" {
		t.Fatalf("families = %v, service %q, want one turn for service tacklr", got, service)
	}
}

// refusing is a registry that refuses every collector.
type refusing struct{ prometheus.Registerer }

func (refusing) Register(prometheus.Collector) error { return errors.New("refused") }
