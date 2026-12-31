package supervisor_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/engine/internal/sandbox"
	wire "github.com/ryanaldo34/tacklr/engine/internal/wire/sandbox"
	"github.com/ryanaldo34/tacklr/engine/sandbox/gateway"
	"github.com/ryanaldo34/tacklr/engine/sandbox/sandboxtest"
	"github.com/ryanaldo34/tacklr/engine/sandbox/supervisor"
	"github.com/ryanaldo34/tacklr/internal/tlstest"
	"github.com/ryanaldo34/tacklr/vfs"
)

// newClient is a client of a supervisor of config, whose workers' files
// a gateway of files serves.
func newClient(t *testing.T, config supervisor.Config, files gateway.Config) *sandbox.Client {
	t.Helper()
	ca := tlstest.NewAuthority(t)
	return sandbox.NewClient(
		sandbox.Endpoint{Address: sandboxtest.Start(t, ca, config), TLS: tlstest.ClientConfig(t, ca, ca)},
		sandbox.Endpoint{Address: sandboxtest.Gateway(t, ca, files), TLS: tlstest.ClientConfig(t, ca, ca)},
		nil, nil,
	)
}

// start starts a worker on a supervisor of config, whose files a gateway
// of files serves.
func start(t *testing.T, config supervisor.Config, files gateway.Config) (*sandbox.Worker, error) {
	t.Helper()
	worker, err := newClient(t, config, files).Start(t.Context(), "s", "root")
	if err == nil {
		t.Cleanup(worker.Close)
	}
	return worker, err
}

// TestEachRunOpensTheGatewaysTreeInTheCallersTrace: every run opens the
// tree its gateway serves, the gateway opens it again only for bindings
// that changed, and the runs, the opens and the gateway's calls are spans
// of the caller's trace.
func TestEachRunOpensTheGatewaysTreeInTheCallersTrace(t *testing.T) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	recorded := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorded)))
	callerTrace := trace.TraceID{1}
	ctx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: callerTrace, SpanID: trace.SpanID{1}, TraceFlags: trace.FlagsSampled}))
	worker, err := newClient(t, supervisor.Config{}, gateway.Config{Mounts: []gateway.Mount{{Name: "work", Open: vfs.Local(t.TempDir())}}}).Start(ctx, "s", "root")
	require.NoError(t, err)
	defer worker.Close()

	for range 2 {
		_, err := worker.Run(ctx, "true", nil, io.Discard, io.Discard)
		require.NoError(t, err)
	}

	spans := map[string]int{}
	for _, span := range recorded.Ended() {
		if span.SpanContext().TraceID() == callerTrace {
			spans[span.Name()]++
		}
	}
	require.Equal(t, 2, spans["tacklr.sandbox.run"])
	require.Equal(t, 2, spans["tacklr.sandbox.open_tree"])
	require.Equal(t, 2, spans["tacklr.gateway.mounts"])
	require.Equal(t, 1, spans["tacklr.gateway.bind"])
}

func TestARunReachesItsGatewayByTheServerNameItsClientVerifiesItAs(t *testing.T) {
	ca := tlstest.NewAuthority(t)
	gatewayTLS := tlstest.ClientConfig(t, ca, ca)
	gatewayTLS.ServerName = "gateway.test"
	client := sandbox.NewClient(
		sandbox.Endpoint{Address: sandboxtest.Start(t, ca, supervisor.Config{}), TLS: tlstest.ClientConfig(t, ca, ca)},
		sandbox.Endpoint{Address: sandboxtest.Gateway(t, ca, gateway.Config{TLS: ca.NamedServerConfig(t, "gateway.test")}), TLS: gatewayTLS},
		nil, nil,
	)
	worker, err := client.Start(t.Context(), "s", "root")
	require.NoError(t, err)
	defer worker.Close()

	code, err := worker.Run(t.Context(), "true", nil, io.Discard, io.Discard)

	require.NoError(t, err)
	require.Zero(t, code)
}

func TestARunWhoseGatewayTheSupervisorCannotVerifyDoesNotRun(t *testing.T) {
	stranger := tlstest.NewAuthority(t)
	worker, err := start(t, supervisor.Config{GatewayTLS: func(string) *tls.Config { return tlstest.ClientConfig(t, stranger, stranger) }}, gateway.Config{})
	require.NoError(t, err)

	_, runErr := worker.Run(t.Context(), "true", nil, io.Discard, io.Discard)

	require.ErrorContains(t, runErr, "sandbox: the worker could not run the script: the workspace could not open: ")
	require.ErrorContains(t, runErr, "certificate signed by unknown authority")
}

func TestStartReportsWhyTheSupervisorHasNoWorker(t *testing.T) {
	killed := "sandbox: the worker ended: code -1 SIGKILL"
	controls := func(guest func(control net.Conn)) func(context.Context) (*supervisor.VM, error) {
		return sandboxtest.Boot(func(ctx context.Context, dial func(port uint32) (net.Conn, error)) {
			if control, err := dial(wire.ControlPort); err == nil {
				guest(control)
			}
			<-ctx.Done()
		})
	}
	neverConnects := sandboxtest.Boot(func(ctx context.Context, _ func(uint32) (net.Conn, error)) { <-ctx.Done() })
	hangsUp := controls(func(control net.Conn) { _ = control.Close() })
	breaksProtocol := controls(func(control net.Conn) {
		_ = wire.Write(wire.NewWriter(control), wire.GuestMessage{Type: wire.TypeDone})
	})
	cases := []struct {
		name   string
		config supervisor.Config
		err    string
	}{
		{"a client that Authorize denies", supervisor.Config{Authorize: func(client *x509.Certificate) error {
			return fmt.Errorf("%s may not start workers", client.URIs[0])
		}}, "sandbox: the supervisor refused the worker: 403 spiffe://tacklr.test/runtime may not start workers"},
		{"a VM that cannot boot", supervisor.Config{Boot: func(context.Context) (*supervisor.VM, error) {
			return nil, errors.New("no /dev/kvm")
		}}, "sandbox: the supervisor refused the worker: 500 the worker could not start"},
		{"a guest that does not connect in the boot timeout", supervisor.Config{Boot: neverConnects, BootTimeout: time.Millisecond}, killed},
		{"a guest that closed its connection, at the stop timeout", supervisor.Config{Boot: hangsUp, StopTimeout: time.Millisecond}, killed},
		{"a guest that breaks the protocol", supervisor.Config{Boot: breaksProtocol}, killed},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := start(t, c.config, gateway.Config{})

			require.EqualError(t, err, c.err)
		})
	}
}

func TestSupervisorRefusesAClientCertificateFromAnotherAuthority(t *testing.T) {
	ca := tlstest.NewAuthority(t)
	supervisorAt := sandbox.Endpoint{Address: sandboxtest.Start(t, ca, supervisor.Config{}), TLS: tlstest.ClientConfig(t, ca, tlstest.NewAuthority(t))}
	gatewayAt := sandbox.Endpoint{Address: sandboxtest.Gateway(t, ca, gateway.Config{}), TLS: tlstest.ClientConfig(t, ca, ca)}

	_, err := sandbox.NewClient(supervisorAt, gatewayAt, nil, nil).Start(t.Context(), "s", "s")

	require.ErrorContains(t, err, "sandbox: start a worker on the supervisor:")
}

func TestSupervisorRefusesAStreamThatDoesNotStartWithOpen(t *testing.T) {
	ca := tlstest.NewAuthority(t)
	address := sandboxtest.Start(t, ca, supervisor.Config{})
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: tlstest.ClientConfig(t, ca, ca), Protocols: protocols}}

	response, err := client.Post("https://"+address+wire.StreamPath, "", http.NoBody)

	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusBadRequest, response.StatusCode)
}

func TestServeReturnsTheErrorOfItsListener(t *testing.T) {
	ca := tlstest.NewAuthority(t)
	sup, err := supervisor.New(supervisor.Config{Boot: sandboxtest.Boot(func(context.Context, func(uint32) (net.Conn, error)) {}), TLS: ca.ServerConfig(t), GatewayTLS: func(string) *tls.Config { return tlstest.ClientConfig(t, ca, ca) }})
	require.NoError(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, listener.Close())

	err = sup.Serve(t.Context(), listener)

	require.ErrorIs(t, err, net.ErrClosed)
}

func TestNewRefusesAConfigItCannotRunSafely(t *testing.T) {
	ca := tlstest.NewAuthority(t)
	valid := func() supervisor.Config {
		return supervisor.Config{Boot: sandboxtest.Boot(func(context.Context, func(uint32) (net.Conn, error)) {}), TLS: ca.ServerConfig(t), GatewayTLS: func(string) *tls.Config { return tlstest.ClientConfig(t, ca, ca) }}
	}
	cases := []struct {
		name   string
		change func(*supervisor.Config)
		err    string
	}{
		{"no Boot", func(c *supervisor.Config) { c.Boot = nil }, "supervisor: Boot is required"},
		{"no TLS", func(c *supervisor.Config) { c.TLS = nil }, "supervisor: TLS is required"},
		{"no client roots", func(c *supervisor.Config) { c.TLS.ClientCAs = nil }, "supervisor: TLS.ClientCAs or GetConfigForClient is required to verify clients"},
		{"no gateway TLS", func(c *supervisor.Config) { c.GatewayTLS = nil }, "supervisor: GatewayTLS is required to reach the file gateways"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			config := valid()
			c.change(&config)

			_, err := supervisor.New(config)

			require.EqualError(t, err, c.err)
		})
	}
}
