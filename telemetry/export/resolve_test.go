package export

import (
	"testing"
)

// TestResolve_takesTheEndpointAndProtocolFromConfigThenTheEnvironment: the
// configuration's endpoint and protocol win over the environment's, the
// protocol defaults to gRPC, only an https:// endpoint is secure unless
// the configuration says insecure, and a ratio outside (0,1] samples
// every trace.
func TestResolve_takesTheEndpointAndProtocolFromConfigThenTheEnvironment(t *testing.T) {
	for _, tc := range []struct {
		cfg                Config
		endpoint, protocol string
		want               settings
	}{
		{Config{OTLPEndpoint: " http://cfg:4318 ", Protocol: "HTTP", SampleRatio: 0.5}, "https://env:4317", "http/protobuf", settings{host: "cfg:4318", http: true, insecure: true, ratio: 0.5}},
		{Config{SampleRatio: 2}, "https://env:4317", "http/protobuf", settings{host: "env:4317", http: true, ratio: 1}},
		{Config{OTLPEndpoint: "https://cfg", Insecure: true}, "", "", settings{host: "cfg", insecure: true, ratio: 1}},
		{Config{}, "", "", settings{insecure: true, ratio: 1}},
	} {
		t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", tc.endpoint)
		t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", tc.protocol)

		s, err := resolve(tc.cfg)

		if err != nil || s != tc.want {
			t.Errorf("resolve(%+v) = %+v %v, want %+v", tc.cfg, s, err, tc.want)
		}
	}
}
