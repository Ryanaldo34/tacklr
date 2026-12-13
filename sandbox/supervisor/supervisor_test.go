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

	"github.com/ryanaldo34/tacklr/internal/sandbox"
	"github.com/ryanaldo34/tacklr/internal/tlstest"
	wire "github.com/ryanaldo34/tacklr/internal/wire/sandbox"
	"github.com/ryanaldo34/tacklr/sandbox/sandboxtest"
	"github.com/ryanaldo34/tacklr/sandbox/supervisor"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// start starts a worker on a supervisor of config.
func start(t *testing.T, config supervisor.Config) (*sandbox.Worker, error) {
	t.Helper()
	ca := tlstest.NewAuthority(t)
	worker, err := sandbox.NewClient(sandboxtest.Start(t, ca, config), tlstest.ClientConfig(t, ca, ca), nil).Start(t.Context(), "s", "root")
	if err == nil {
		t.Cleanup(worker.Close)
	}
	return worker, err
}

// TestARunOpensItsTreeOnlyWhenItsBindingsChange: a run with the last
// run's bindings works on the tree that is open, one with others opens
// its own, and one whose tree cannot open fails; the runs are spans of
// the caller's trace.
func TestARunOpensItsTreeOnlyWhenItsBindingsChange(t *testing.T) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	recorded := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorded)))
	opens := make(chan []mount.Binding, 4)
	ca := tlstest.NewAuthority(t)
	client := sandbox.NewClient(sandboxtest.Start(t, ca, supervisor.Config{Workspace: func(ctx context.Context, session string, req vfs.Request) (*vfs.MountSession, error) {
		opens <- req.Bindings
		if req.Bindings[0].Provider == "broken" {
			return nil, errors.New("no folder")
		}
		return vfs.Tree()(ctx, session, req)
	}}), tlstest.ClientConfig(t, ca, ca), nil)
	callerTrace := trace.TraceID{1}
	ctx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: callerTrace, SpanID: trace.SpanID{1}, TraceFlags: trace.FlagsSampled}))
	worker, err := client.Start(ctx, "s", "root")
	require.NoError(t, err)
	defer worker.Close()
	drive := []mount.Binding{{Provider: mount.ProviderGoogleDrive}}
	broken := []mount.Binding{{Provider: "broken"}}
	mail := []mount.Binding{{Provider: mount.ProviderMicrosoft}}
	var errs []error

	for _, bindings := range [][]mount.Binding{drive, drive, broken, mail} {
		_, err := worker.Run(ctx, "true", bindings, io.Discard, io.Discard)
		errs = append(errs, err)
	}

	close(opens)
	var got [][]mount.Binding
	for o := range opens {
		got = append(got, o)
	}
	require.Equal(t, [][]mount.Binding{drive, broken, mail}, got)
	require.Equal(t, []error{nil, nil, &sandbox.RunError{Message: "the workspace could not open: no folder"}, nil}, errs)
	var runs int
	for _, span := range recorded.Ended() {
		if span.SpanContext().TraceID() == callerTrace && span.Name() == "tacklr.sandbox.run" {
			runs++
		}
	}
	require.Equal(t, 4, runs)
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
			_, err := start(t, c.config)

			require.EqualError(t, err, c.err)
		})
	}
}

func TestSupervisorRefusesAClientCertificateFromAnotherAuthority(t *testing.T) {
	ca := tlstest.NewAuthority(t)
	address := sandboxtest.Start(t, ca, supervisor.Config{})

	_, err := sandbox.NewClient(address, tlstest.ClientConfig(t, ca, tlstest.NewAuthority(t)), nil).Start(t.Context(), "s", "s")

	require.ErrorContains(t, err, "sandbox: start a worker:")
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

func TestNewRefusesAConfigItCannotRunSafely(t *testing.T) {
	ca := tlstest.NewAuthority(t)
	valid := func() supervisor.Config {
		return supervisor.Config{Boot: sandboxtest.Boot(func(context.Context, func(uint32) (net.Conn, error)) {}), TLS: ca.ServerConfig(t)}
	}
	cases := []struct {
		name   string
		change func(*supervisor.Config)
		err    string
	}{
		{"no Boot", func(c *supervisor.Config) { c.Boot = nil }, "supervisor: Boot is required"},
		{"no TLS", func(c *supervisor.Config) { c.TLS = nil }, "supervisor: TLS is required"},
		{"no client roots", func(c *supervisor.Config) { c.TLS.ClientCAs = nil }, "supervisor: TLS.ClientCAs is required to verify clients"},
		{"a per-client TLS config", func(c *supervisor.Config) {
			c.TLS.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) { return nil, nil }
		}, "supervisor: TLS.GetConfigForClient is not supported"},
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
