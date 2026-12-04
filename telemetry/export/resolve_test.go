package export

import (
	"fmt"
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
		want string
	}{
		{Config{OTLPEndpoint: " http://cfg:4318 ", Protocol: "HTTP", SampleRatio: 0.5}, env, "{host:cfg:4318 http:true insecure:true ratio:0.5} <nil>"},
		{Config{SampleRatio: 2}, env, "{host:env:4317 http:true insecure:false ratio:1} <nil>"},
		{Config{OTLPEndpoint: "https://cfg", Insecure: true}, nil, "{host:cfg http:false insecure:true ratio:1} <nil>"},
		{Config{}, nil, "{host: http:false insecure:true ratio:1} <nil>"},
		{Config{Protocol: "carrier-pigeon"}, nil, `{host: http:false insecure:false ratio:0} otel: unknown protocol "carrier-pigeon"`},
	} {
		s, err := resolve(tc.cfg, func(k string) string { return tc.env[k] })

		if got := fmt.Sprintf("%+v %v", s, err); got != tc.want {
			t.Errorf("resolve(%+v) = %s, want %s", tc.cfg, got, tc.want)
		}
	}
}
