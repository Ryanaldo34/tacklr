package export

import (
	"testing"
)

// TestResolve_takesTheEndpointAndProtocolFromConfigThenTheEnvironment: the
// configuration's endpoint and protocol win over the environment's, the
// protocol defaults to gRPC, only an https:// endpoint is secure unless
// the configuration says insecure, a ratio outside (0,1] samples every
// trace, and an unknown protocol fails.
func TestResolve_takesTheEndpointAndProtocolFromConfigThenTheEnvironment(t *testing.T) {
	t.Parallel()
	env := map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "https://env:4317", "OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf"}
	for _, tc := range []struct {
		cfg  Config
		env  map[string]string
		want settings
	}{
		{Config{OTLPEndpoint: " http://cfg:4318 ", Protocol: "HTTP", SampleRatio: 0.5}, env, settings{host: "cfg:4318", http: true, insecure: true, ratio: 0.5}},
		{Config{SampleRatio: 2}, env, settings{host: "env:4317", http: true, ratio: 1}},
		{Config{OTLPEndpoint: "https://cfg", Insecure: true}, nil, settings{host: "cfg", insecure: true, ratio: 1}},
		{Config{}, nil, settings{insecure: true, ratio: 1}},
	} {
		s, err := resolve(tc.cfg, func(k string) string { return tc.env[k] })

		if err != nil || s != tc.want {
			t.Errorf("resolve(%+v) = %+v %v, want %+v", tc.cfg, s, err, tc.want)
		}
	}
	if _, err := resolve(Config{Protocol: "carrier-pigeon"}, func(string) string { return "" }); err == nil {
		t.Error("resolve of an unknown protocol succeeded, want it to fail")
	}
}
