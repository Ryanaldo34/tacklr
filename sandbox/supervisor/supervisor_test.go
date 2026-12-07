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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/internal/testcreds"
	"github.com/ryanaldo34/tacklr/internal/testdrive"
	"github.com/ryanaldo34/tacklr/sandbox"
	"github.com/ryanaldo34/tacklr/sandbox/internal/wire"
	"github.com/ryanaldo34/tacklr/sandbox/sandboxtest"
	"github.com/ryanaldo34/tacklr/sandbox/supervisor"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

func TestMain(m *testing.M) { sandboxtest.Main(m) }

// start starts a worker on a supervisor of config.
func start(t *testing.T, config supervisor.Config) (*sandbox.Worker, error) {
	t.Helper()
	ca := sandboxtest.NewAuthority(t)
	worker, err := sandbox.NewClient(sandboxtest.Start(t, ca, config), sandboxtest.ClientConfig(t, ca, ca)).Start(t.Context(), "s", "root")
	if err == nil {
		t.Cleanup(worker.Close)
	}
	return worker, err
}

func TestAVMRunsAScriptOnItsWorkspace(t *testing.T) {
	image := sandboxtest.BuildImage(t)
	dir := t.TempDir()
	worker, err := start(t, supervisor.Config{Firecracker: image.Firecracker, Kernel: image.Kernel, Rootfs: image.Rootfs, Workspace: vfs.Tree(vfs.At("work", vfs.Local(dir)))})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "names.txt"), []byte("b\na\n"), 0o600))
	var stdout, stderr strings.Builder

	code, runErr := worker.Run(t.Context(), "cd work && sort names.txt | tee sorted.txt; mkdir out && mv sorted.txt out/ && truncate -s 1 names.txt && id -u >&2; exit 3", nil, &stdout, &stderr)

	require.NoError(t, runErr)
	require.Equal(t, 3, code)
	require.Equal(t, "a\nb\n", stdout.String())
	require.Equal(t, "1000\n", stderr.String())
	sorted, err := os.ReadFile(filepath.Join(dir, "out", "sorted.txt"))
	require.NoError(t, err)
	require.Equal(t, "a\nb\n", string(sorted))
	names, err := os.ReadFile(filepath.Join(dir, "names.txt"))
	require.NoError(t, err)
	require.Equal(t, "b", string(names))
}

func TestAWorkersBootRunsAndTreeOpensAreSpansOfTheCallersTrace(t *testing.T) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	recorded := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorded)))
	opens := make(chan []mount.Binding, 4)
	ca := sandboxtest.NewAuthority(t)
	client := sandbox.NewClient(sandboxtest.Start(t, ca, supervisor.Config{Workspace: func(ctx context.Context, session string, req vfs.Request) (*vfs.MountSession, error) {
		opens <- req.Bindings
		if req.Bindings[0].Provider == "broken" {
			return nil, errors.New("no folder")
		}
		return vfs.Tree()(ctx, session, req)
	}}), sandboxtest.ClientConfig(t, ca, ca))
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
	var spans []string
	for _, span := range recorded.Ended() {
		if span.SpanContext().TraceID() == callerTrace {
			spans = append(spans, span.Name())
		}
	}
	open, run := "tacklr.sandbox.open_tree", "tacklr.sandbox.run"
	require.Equal(t, []string{"tacklr.sandbox.boot", open, run, run, open, run, open, run}, spans)
}

func TestARunStopsAtALapsedCredentialAndNamesItsFolder(t *testing.T) {
	drive := []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "drive", mount.ParamFolderID: "root-a"}}}
	api := testdrive.Tree()
	api.Fail(testdrive.Fault{Call: "files.list", Status: http.StatusUnauthorized})
	worker, err := start(t, supervisor.Config{Workspace: vfs.Tree(vfs.At("drive", testdrive.Open(t, api))), Credentials: testcreds.New(mount.Credential{Name: "drive", Token: "t"})})
	require.NoError(t, err)

	_, lapsedErr := worker.Run(t.Context(), "echo drive/a > ../walk; sleep 30", drive, io.Discard, io.Discard)
	code, nextErr := worker.Run(t.Context(), "true", drive, io.Discard, io.Discard)

	require.Equal(t, &mount.Expired{Credentials: []string{"drive"}}, lapsedErr)
	require.NoError(t, nextErr)
	require.Zero(t, code)
}

func TestStartReportsWhyTheSupervisorHasNoWorker(t *testing.T) {
	killed := "sandbox: the worker ended: code -1 SIGKILL"
	cases := []struct {
		name   string
		config supervisor.Config
		err    string
	}{
		{"a client that Authorize denies", supervisor.Config{Authorize: func(client *x509.Certificate) error {
			return fmt.Errorf("%s may not start workers", client.URIs[0])
		}}, "sandbox: the supervisor refused the worker: 403 spiffe://tacklr.test/runtime may not start workers"},
		{"a Firecracker that cannot start", supervisor.Config{Firecracker: "/nonexistent/firecracker"}, "sandbox: the supervisor refused the worker: 500 the worker could not start"},
		{"a guest that does not connect in the boot timeout", supervisor.Config{Kernel: sandboxtest.KernelNeverConnects, BootTimeout: time.Millisecond}, killed},
		{"a guest that closed its connection, at the stop timeout", supervisor.Config{Kernel: sandboxtest.KernelHangsUp, StopTimeout: time.Millisecond}, killed},
		{"a guest that breaks the protocol", supervisor.Config{Kernel: sandboxtest.KernelBreaksProtocol}, killed},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := start(t, c.config)

			require.EqualError(t, err, c.err)
		})
	}
}

func TestSupervisorRefusesAClientCertificateFromAnotherAuthority(t *testing.T) {
	ca := sandboxtest.NewAuthority(t)
	address := sandboxtest.Start(t, ca, supervisor.Config{})

	_, err := sandbox.NewClient(address, sandboxtest.ClientConfig(t, ca, sandboxtest.NewAuthority(t))).Start(t.Context(), "s", "s")

	require.ErrorContains(t, err, "sandbox: start a worker:")
}

func TestSupervisorRefusesAStreamThatDoesNotStartWithOpen(t *testing.T) {
	ca := sandboxtest.NewAuthority(t)
	address := sandboxtest.Start(t, ca, supervisor.Config{})
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: sandboxtest.ClientConfig(t, ca, ca), Protocols: protocols}}

	response, err := client.Post("https://"+address+wire.StreamPath, "", http.NoBody)

	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusBadRequest, response.StatusCode)
}

func TestServeFailsWithoutAServerCertificate(t *testing.T) {
	ca := sandboxtest.NewAuthority(t)
	sup, err := supervisor.New(supervisor.Config{
		Firecracker: "/usr/bin/firecracker",
		Kernel:      "/dev/null",
		Rootfs:      "/dev/null",
		TLS:         &tls.Config{ClientCAs: ca.Pool, MinVersion: tls.VersionTLS13},
	})
	require.NoError(t, err)
	listener, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	err = sup.Serve(t.Context(), listener)

	require.ErrorContains(t, err, "open :")
}

func TestNewRefusesAConfigItCannotRunSafely(t *testing.T) {
	ca := sandboxtest.NewAuthority(t)
	valid := func() supervisor.Config {
		return supervisor.Config{Firecracker: "/usr/bin/firecracker", Kernel: "/dev/null", Rootfs: "/dev/null", TLS: ca.ServerConfig(t)}
	}
	cases := []struct {
		name   string
		change func(*supervisor.Config)
		err    string
	}{
		{"a relative Firecracker path", func(c *supervisor.Config) { c.Firecracker = "firecracker" }, "supervisor: Firecracker must be an absolute path"},
		{"a relative kernel path", func(c *supervisor.Config) { c.Kernel = "vmlinux" }, "supervisor: Kernel must be an absolute path"},
		{"a relative root file system path", func(c *supervisor.Config) { c.Rootfs = "rootfs.ext4" }, "supervisor: Rootfs must be an absolute path"},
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
