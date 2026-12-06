package supervisor_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/testcreds"
	"github.com/ryanaldo34/tacklr/internal/testdrive"
	"github.com/ryanaldo34/tacklr/internal/testkit"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/sandbox"
	"github.com/ryanaldo34/tacklr/sandbox/internal/wire"
	"github.com/ryanaldo34/tacklr/sandbox/sandboxtest"
	"github.com/ryanaldo34/tacklr/sandbox/supervisor"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// serving is the steps of a fake VM whose guest is the real worker over
// bash, with no workspace mounted.
var serving = []string{"connect", "serve"}

// ready is the steps of a fake VM whose guest connects and sends ready.
var ready = []string{"connect", `send {"type":"ready"}`}

// fake serves a supervisor whose VMs are a fake VM of steps (FakeVM), with
// config's other fields, and returns a client of it and the host.
func fake(t *testing.T, config supervisor.Config, steps ...string) (*sandbox.Client, sandboxtest.Host) {
	t.Helper()
	ca := sandboxtest.NewAuthority(t)
	config.Firecracker = sandboxtest.FakeVM(t, steps...)
	host := sandboxtest.Start(t, ca, config)
	return sandbox.NewClient(host.Address, sandboxtest.ClientConfig(t, ca, ca)), host
}

// gone reports whether process pid has ended.
func gone(pid int) func() bool {
	return func() bool {
		_, err := os.Stat("/proc/" + strconv.Itoa(pid))
		return errors.Is(err, fs.ErrNotExist)
	}
}

func TestAVMRunsAScriptOnItsWorkspace(t *testing.T) {
	ca := sandboxtest.NewAuthority(t)
	dir, tree := workspace(t)
	worker, err := sandbox.NewClient(sandboxtest.Start(t, ca, supervisor.Config{Workspace: tree}).Address, sandboxtest.ClientConfig(t, ca, ca)).Start(t.Context(), "s", "s")
	require.NoError(t, err)
	defer worker.Close()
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

func TestSupervisorKillsAGuestThatBreaksTheProtocol(t *testing.T) {
	client, _ := fake(t, supervisor.Config{StopTimeout: time.Hour}, append(ready, `send {"type":"ready"}`, "hang")...)
	worker, err := client.Start(t.Context(), "s", "s")
	require.NoError(t, err)
	defer worker.Close()

	_, err = worker.Run(t.Context(), "true", nil, io.Discard, io.Discard)

	require.Equal(t, &sandbox.ExitError{Exit: sandbox.Exit{Code: -1, Signal: "SIGKILL"}}, err)
}

func TestRunEndsWithItsContextAndKillsTheWorker(t *testing.T) {
	client, _ := fake(t, supervisor.Config{}, serving...)
	worker, err := client.Start(t.Context(), "s", "s")
	require.NoError(t, err)
	pid := childPID(t, "firecracker")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err = worker.Run(ctx, "sleep 30", nil, io.Discard, io.Discard)

	require.ErrorIs(t, err, context.Canceled)
	require.Eventually(t, gone(pid), 5*time.Second, 10*time.Millisecond)
}

func TestRunReportsAScriptTheWorkersRuntimeCouldNotRun(t *testing.T) {
	client, _ := fake(t, supervisor.Config{}, append(ready, readRun(t, "true"), `send {"type":"done","code":-1,"error":"bash could not start"}`, "hang")...)
	worker, err := client.Start(t.Context(), "s", "s")
	require.NoError(t, err)
	defer worker.Close()

	_, err = worker.Run(t.Context(), "true", nil, io.Discard, io.Discard)

	require.EqualError(t, err, "sandbox: the worker could not run the script: bash could not start")
}

func TestRunCommandRunsTheModelsScriptInTheSandbox(t *testing.T) {
	client, _ := fake(t, supervisor.Config{}, serving...)
	call, _ := toolCaller(t, sandbox.RunCommand(client))

	note, noteErr := call(`{"command":"printf 'sandboxed note\\n'; echo warn >&2; exit 3"}`, nil)
	empty, emptyErr := call(`{"command":" "}`, nil)
	flood, floodErr := call(`{"command":"yes | head -c 1100000"}`, nil)
	unended, unendedErr := call(`{"command":"printf done"}`, nil)

	require.NoError(t, errors.Join(noteErr, emptyErr, floodErr, unendedErr))
	require.Equal(t, "exit=0 truncated=false\n--- stdout ---\ndone\n--- stderr ---\n", unended)
	require.Equal(t, "exit=3 truncated=false\n--- stdout ---\nsandboxed note\n--- stderr ---\nwarn\n", note)
	require.Contains(t, empty, "command is required")
	require.True(t, strings.HasPrefix(flood, "exit=0 truncated=true\n"), flood[:64])
}

func TestRunCommandReportsAWorkerThatCannotStartOrRun(t *testing.T) {
	ca := sandboxtest.NewAuthority(t)
	refused := sandboxtest.Start(t, ca, supervisor.Config{Firecracker: filepath.Join(t.TempDir(), "missing")}).Address
	ending, _ := fake(t, supervisor.Config{}, append(ready, readRun(t, "true"), "exit 1")...)

	callRefused, _ := toolCaller(t, sandbox.RunCommand(sandbox.NewClient(refused, sandboxtest.ClientConfig(t, ca, ca))))
	callEnding, _ := toolCaller(t, sandbox.RunCommand(ending))

	startResult, startErr := callRefused(`{"command":"true"}`, nil)
	runResult, runErr := callEnding(`{"command":"true"}`, nil)

	require.NoError(t, errors.Join(startErr, runErr))
	require.Equal(t, "run_command: sandbox: the supervisor refused the worker: 500 the worker could not start", startResult)
	require.Equal(t, "run_command: sandbox: the worker ended: code 1", runResult)
}

func TestRunCommandKeepsOneWorkerForTheSessionsCalls(t *testing.T) {
	client, _ := fake(t, supervisor.Config{}, serving...)
	call, _ := toolCaller(t, sandbox.RunCommand(client))

	first, firstErr := call(`{"command":"pwd"}`, nil)
	second, secondErr := call(`{"command":"pwd"}`, nil)

	require.NoError(t, errors.Join(firstErr, secondErr))
	require.Contains(t, first, "tacklr-vm-")
	require.Equal(t, first, second)
}

func TestRunCommandStartsANewWorkerAfterTheSessionsWorkerHasEnded(t *testing.T) {
	client, _ := fake(t, supervisor.Config{}, serving...)
	call, _ := toolCaller(t, sandbox.RunCommand(client))
	first, firstErr := call(`{"command":"pwd"}`, nil)
	require.NoError(t, syscall.Kill(childPID(t, "firecracker"), syscall.SIGKILL))

	ended, endedErr := call(`{"command":"pwd"}`, nil)
	next, nextErr := call(`{"command":"pwd"}`, nil)

	require.NoError(t, errors.Join(firstErr, endedErr, nextErr))
	require.True(t, strings.HasPrefix(ended, "run_command: sandbox: the worker ended"), ended)
	require.Contains(t, next, "tacklr-vm-")
	require.NotEqual(t, first, next)
}

func TestClosingTheHarnessStopsTheSessionsWorker(t *testing.T) {
	client, _ := fake(t, supervisor.Config{}, serving...)
	call, h := toolCaller(t, sandbox.RunCommand(client))
	_, err := call(`{"command":"true"}`, nil)
	require.NoError(t, err)
	pid := childPID(t, "firecracker")

	h.Close()

	require.Eventually(t, gone(pid), 5*time.Second, 10*time.Millisecond)
}

func TestRunCommandRunsOnTheTreeOfItsCallsBindings(t *testing.T) {
	fx := testdrive.Tree()
	workspace := func(ctx context.Context, session string, req vfs.Request) (*vfs.MountSession, error) {
		return vfs.Tree(vfs.At("drive", testdrive.Open(t, fx, nil)))(ctx, session, req)
	}
	folder := func(id string) []mount.Binding {
		return []mount.Binding{{
			Provider: mount.ProviderGoogleDrive,
			Params:   map[string]string{mount.ParamName: "drive", mount.ParamFolderID: id},
		}}
	}
	client, _ := fake(t, supervisor.Config{Workspace: workspace}, append(ready,
		readRun(t, "cat drive/readme.txt"), "cat drive/readme.txt hello", `send {"type":"done","code":0}`,
		readRun(t, "cat drive/nda.pdf"), "cat drive/nda.pdf %PDF", `send {"type":"done","code":0}`,
		"hang")...)
	call, _ := toolCaller(t, sandbox.RunCommand(client))

	notes, notesErr := call(`{"command":"cat drive/readme.txt"}`, folder("root-b"))
	contracts, contractsErr := call(`{"command":"cat drive/nda.pdf"}`, folder("root-a"))
	missing, missingErr := call(`{"command":"ls drive"}`, folder("missing"))

	require.NoError(t, errors.Join(notesErr, contractsErr, missingErr))
	require.True(t, strings.HasPrefix(notes, "exit=0 "), notes)
	require.True(t, strings.HasPrefix(contracts, "exit=0 "), contracts)
	require.True(t, strings.HasPrefix(missing, "run_command: sandbox: the worker could not run the script: the workspace could not open: "), missing)
}

// driveTree is a host's tree: fx's Drive at /workspace/drive, with the
// token of the drive credential, its folder's, of the request's
// Credentials.
func driveTree(t *testing.T, fx *testdrive.FX) vfs.OpenVFS {
	return func(ctx context.Context, session string, req vfs.Request) (*vfs.MountSession, error) {
		return vfs.Tree(vfs.At("drive", testdrive.Open(t, fx, vfs.NewTokenHolder(req.Credentials, req.Root, "drive"))))(ctx, session, req)
	}
}

func TestRunCommandStopsARunAtALapsedCredentialAndNamesIt(t *testing.T) {
	fx := testdrive.Tree()
	fx.Fail(testdrive.Fault{Call: "files.list", Status: http.StatusUnauthorized})
	creds := testcreds.New(mount.Credential{Name: "drive", Token: "stale"})
	client, _ := fake(t, supervisor.Config{Workspace: driveTree(t, fx), Credentials: creds}, append(ready,
		readRun(t, "cat drive/readme.txt"), "expired drive/readme.txt", `expect {"type":"stop"}`, `send {"type":"done","code":137}`,
		"hang")...)
	call, _ := toolCaller(t, sandbox.RunCommand(client))
	drive := []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "drive", mount.ParamFolderID: "root-b"}}}

	_, err := call(`{"command":"cat drive/readme.txt"}`, drive)

	expired, ok := errors.AsType[*mount.Expired](err)
	require.True(t, ok, err)
	require.Equal(t, &mount.Expired{Credentials: []string{"drive"}}, expired)
	require.Contains(t, creds.Calls(), testcreds.Call{Op: "refresh", Session: "sandbox", Name: "drive"})
}

// traced is the host's Credentials that keeps the trace of each refresh.
type traced struct {
	*testcreds.Store
	mu     sync.Mutex
	traces []trace.TraceID
}

// Refresh keeps the trace of ctx, then refreshes.
func (c *traced) Refresh(ctx context.Context, session string, stale mount.Credential) (mount.Credential, error) {
	c.mu.Lock()
	c.traces = append(c.traces, trace.SpanContextFromContext(ctx).TraceID())
	c.mu.Unlock()
	return c.Store.Refresh(ctx, session, stale)
}

func TestTheSupervisorRefreshesATokenInPlaceDuringARunInItsTrace(t *testing.T) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	fx := testdrive.Tree()
	fx.Fail(testdrive.Fault{Call: "files.get", Status: http.StatusUnauthorized})
	store := testcreds.New(mount.Credential{Name: "drive", Token: "stale"})
	store.Renews(mount.Credential{Name: "drive", Token: "fresh"})
	creds := &traced{Store: store}
	client, _ := fake(t, supervisor.Config{Workspace: driveTree(t, fx), Credentials: creds}, append(ready,
		readRun(t, "cat drive/readme.txt"), "cat drive/readme.txt hello", `send {"type":"done","code":0}`,
		"hang")...)
	worker, err := client.Start(t.Context(), "s", "root")
	require.NoError(t, err)
	defer worker.Close()
	drive := mount.Binding{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "drive", mount.ParamFolderID: "root-b"}}
	run := trace.TraceID{1}
	ctx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: run, SpanID: trace.SpanID{1}, TraceFlags: trace.FlagsSampled}))

	code, err := worker.Run(ctx, "cat drive/readme.txt", []mount.Binding{drive}, io.Discard, io.Discard)

	require.NoError(t, err)
	require.Zero(t, code)
	require.Equal(t, []testcreds.Call{{Op: "get", Session: "root", Name: "drive"}, {Op: "refresh", Session: "root", Name: "drive"}}, store.Calls())
	require.Equal(t, []trace.TraceID{run}, creds.traces)
}

// readRun is the fake guest's step that reads the run of script, as the
// supervisor sends it on.
func readRun(t *testing.T, script string) string {
	t.Helper()
	run, err := json.Marshal(wire.Message{Type: wire.TypeRun, Script: script})
	require.NoError(t, err)
	return "expect " + string(run)
}

func TestSupervisorKillsAGuestThatClosesItsConnectionAndDoesNotPowerOff(t *testing.T) {
	client, _ := fake(t, supervisor.Config{StopTimeout: 50 * time.Millisecond}, append(ready, "close", "hang")...)
	worker, err := client.Start(t.Context(), "s", "s")
	require.NoError(t, err)
	defer worker.Close()

	_, err = worker.Run(t.Context(), "true", nil, io.Discard, io.Discard)

	require.Equal(t, &sandbox.ExitError{Exit: sandbox.Exit{Code: -1, Signal: "SIGKILL"}}, err)
}

func TestStartReportsAGuestThatEndsBeforeItIsReady(t *testing.T) {
	cases := []struct {
		name        string
		steps       []string
		bootTimeout time.Duration
		exit        sandbox.Exit
		err         string
	}{
		{"before it connects", []string{"exit 3"}, 0, sandbox.Exit{Code: 3}, "sandbox: the worker ended: code 3"},
		{"after it connects", []string{"connect", "exit 3"}, 0, sandbox.Exit{Code: 3}, "sandbox: the worker ended: code 3"},
		{"when it does not connect in the boot timeout", []string{"hang"}, 200 * time.Millisecond, sandbox.Exit{Code: -1, Signal: "SIGKILL"}, "sandbox: the worker ended: code -1 SIGKILL"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			client, _ := fake(t, supervisor.Config{BootTimeout: c.bootTimeout}, c.steps...)

			_, err := client.Start(t.Context(), "s", "s")

			var exitErr *sandbox.ExitError
			require.ErrorAs(t, err, &exitErr)
			require.Equal(t, c.exit, exitErr.Exit)
			require.EqualError(t, err, c.err)
		})
	}
}

func TestSupervisorEndsTheStreamOfAClientThatBreaksTheProtocol(t *testing.T) {
	ca := sandboxtest.NewAuthority(t)
	address := sandboxtest.Start(t, ca, supervisor.Config{Firecracker: sandboxtest.FakeVM(t, serving...)}).Address
	send, response := rawStream(t, ca, address, wire.Message{Type: wire.TypeOpen, Session: "s"})
	ready, err := wire.Read(response.Body)
	require.NoError(t, err)
	require.Equal(t, wire.TypeReady, ready.Message.Type)

	require.NoError(t, wire.Write(send, wire.Message{Type: wire.TypeReady}))
	_, err = wire.Read(response.Body)

	require.ErrorIs(t, err, io.EOF)
}

func TestSupervisorRefusesAStreamThatDoesNotStartWithOpen(t *testing.T) {
	ca := sandboxtest.NewAuthority(t)
	address := sandboxtest.Start(t, ca, supervisor.Config{Firecracker: sandboxtest.FakeVM(t, serving...)}).Address

	_, response := rawStream(t, ca, address, wire.Message{Type: wire.TypeRun})

	require.Equal(t, http.StatusBadRequest, response.StatusCode)
}

func TestRunRefusesBindingsLargerThanAFrame(t *testing.T) {
	client, _ := fake(t, supervisor.Config{}, append(ready, "hang")...)
	worker, err := client.Start(t.Context(), "s", "s")
	require.NoError(t, err)
	defer worker.Close()
	huge := []mount.Binding{{Provider: "gdrive", Params: map[string]string{"name": strings.Repeat("x", wire.MaxBody)}}}

	_, err = worker.Run(t.Context(), "true", huge, io.Discard, io.Discard)

	require.ErrorContains(t, err, "is larger than 1048576")
}

// rawStream opens a worker stream whose first frame is first, and returns
// the stream's writer and the supervisor's response.
func rawStream(t *testing.T, ca *sandboxtest.Authority, address string, first wire.Message) (*io.PipeWriter, *http.Response) {
	t.Helper()
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	httpClient := &http.Client{Transport: &http.Transport{TLSClientConfig: sandboxtest.ClientConfig(t, ca, ca), Protocols: protocols}}
	var opening bytes.Buffer
	require.NoError(t, wire.Write(&opening, first))
	requests, send := io.Pipe()
	t.Cleanup(func() { _ = send.Close() })
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, (&url.URL{Scheme: "https", Host: address, Path: wire.StreamPath}).String(), io.MultiReader(&opening, requests))
	require.NoError(t, err)
	response, err := httpClient.Do(request)
	require.NoError(t, err)
	t.Cleanup(func() { _ = response.Body.Close() })
	return send, response
}

func TestSupervisorRefusesAClientThatAuthorizeDenies(t *testing.T) {
	client, _ := fake(t, supervisor.Config{
		Authorize: func(client *x509.Certificate) error {
			return fmt.Errorf("%s may not start workers", client.URIs[0])
		},
	}, serving...)

	_, err := client.Start(t.Context(), "s", "s")

	require.EqualError(t, err, "sandbox: the supervisor refused the worker: 403 spiffe://tacklr.test/runtime may not start workers")
}

func TestSupervisorRefusesAClientCertificateFromAnotherAuthority(t *testing.T) {
	ca := sandboxtest.NewAuthority(t)
	address := sandboxtest.Start(t, ca, supervisor.Config{Firecracker: sandboxtest.FakeVM(t, serving...)}).Address

	_, err := sandbox.NewClient(address, sandboxtest.ClientConfig(t, ca, sandboxtest.NewAuthority(t))).Start(t.Context(), "s", "s")

	require.ErrorContains(t, err, "sandbox: start a worker:")
}

func TestServeStopsItsWorkersWhenItsContextEnds(t *testing.T) {
	client, host := fake(t, supervisor.Config{}, serving...)
	worker, err := client.Start(t.Context(), "s", "s")
	require.NoError(t, err)
	defer worker.Close()
	pid := childPID(t, "firecracker")

	serveErr := host.Stop()
	_, runErr := worker.Run(t.Context(), "true", nil, io.Discard, io.Discard)

	require.NoError(t, serveErr)
	require.ErrorIs(t, runErr, io.EOF)
	require.True(t, gone(pid)())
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

// workspace is a host's tree for the supervisor: a work mount over a
// temporary directory.
func workspace(t *testing.T) (string, vfs.OpenVFS) {
	t.Helper()
	dir := t.TempDir()
	return dir, vfs.Tree(vfs.At("work", vfs.Local(dir)))
}

// toolCaller runs tool in a session's harness, and returns a function
// that calls it with arguments and the call's bindings, and the harness.
func toolCaller(t *testing.T, tool *tacklr.Tool) (func(arguments string, bindings []mount.Binding) (string, error), *tacklr.Harness) {
	t.Helper()
	opts := tacklr.AgentOptions{Model: testkit.HTTPModel(t, nil), MaxWindowSize: 8192, Tools: []*tacklr.Tool{tool}}
	h, err := tacklr.NewHarness(t.Context(), opts, tacklr.Turn{ID: "sandbox"})
	require.NoError(t, err)
	t.Cleanup(h.Close)
	return func(arguments string, bindings []mount.Binding) (string, error) {
		c, err := h.RunCall(t.Context(), tacklr.State{}, bindings, tacklr.CallIn{Tool: message.ToolCall{ID: "c1", Name: tool.Name(), Arguments: arguments}}, tacklr.Effects{}, func(session.Event) {})
		if err != nil {
			return "", err
		}
		return c.Text(), nil
	}, h
}

// childPID returns the pid of this test process's one child whose command
// name starts with name (the kernel keeps 15 bytes of it).
func childPID(t *testing.T, name string) int {
	t.Helper()
	stats, err := filepath.Glob("/proc/[0-9]*/stat")
	require.NoError(t, err)
	parent := strconv.Itoa(os.Getpid())
	for _, path := range stats {
		stat, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		open, end := strings.IndexByte(string(stat), '('), strings.LastIndexByte(string(stat), ')')
		fields := strings.Fields(string(stat[end+1:]))
		if strings.HasPrefix(name, string(stat[open+1:end])) && fields[1] == parent {
			pid, err := strconv.Atoi(strings.Fields(string(stat))[0])
			require.NoError(t, err)
			return pid
		}
	}
	t.Fatalf("no child process %s", name)
	return 0
}

func TestMain(m *testing.M) {
	sandboxtest.Main(m)
}
