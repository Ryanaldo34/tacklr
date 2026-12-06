package export

import (
	"github.com/prometheus/client_golang/prometheus"
	otelprom "go.opentelemetry.io/otel/exporters/prometheus"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

// PrometheusMeterProvider builds a MeterProvider that records into
// reg for classic Prometheus scrape (host serves GET /metrics via promhttp).
//
// The host owns the HTTP server and scrape URL, for example:
//
//	reg := prometheus.NewRegistry()
//	mp, err := export.PrometheusMeterProvider(reg, "my-agent", "")
//	telemetry.SetMeterProvider(mp)
//	http.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
//
// serviceName/serviceVersion set the same resource attributes as OTLP
// Init. It fails when reg refuses the exporter's collector.
func PrometheusMeterProvider(reg prometheus.Registerer, serviceName, serviceVersion string) (*sdkmetric.MeterProvider, error) {
	exporter, err := otelprom.New(otelprom.WithRegisterer(reg))
	if err != nil {
		return nil, err
	}
	return sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(Resource(serviceName, serviceVersion)),
		sdkmetric.WithReader(exporter),
	), nil
}
