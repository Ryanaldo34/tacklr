// Package sandboxtest starts sandbox supervisors for tests: a supervisor
// on a loopback port whose VMs boot in-process (Boot). Each VM's guest is
// a func of the test process that dials the supervisor's listeners over
// loopback, with no VMM, guest image, /dev/kvm or namespaces. By default
// it is the real worker (package sandbox/worker), serving runs with
// /bin/bash.
package sandboxtest

import (
	"bufio"
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/hugelgupf/p9/p9"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/ryanaldo34/tacklr/internal/tlstest"
	wire "github.com/ryanaldo34/tacklr/internal/wire/sandbox"
	"github.com/ryanaldo34/tacklr/sandbox/supervisor"
	"github.com/ryanaldo34/tacklr/sandbox/worker"
)

// Guest is the guest of an in-process VM: it runs until the VM powers off
// (it returns) or is killed (ctx ends). dial connects to a port of the
// host (wire.ControlPort, wire.WorkspacePort); the connections close when
// the VM ends.
type Guest func(ctx context.Context, dial func(port uint32) (net.Conn, error))

// Boot is a supervisor.Config.Boot whose VMs run guest in the test
// process. A VM whose guest returns exits 0, as Firecracker does when its
// guest reboots; one that the supervisor kills exits with SIGKILL.
func Boot(guest Guest) func(ctx context.Context) (*supervisor.VM, error) {
	return func(ctx context.Context) (*supervisor.VM, error) {
		var listen net.ListenConfig
		control, err := listen.Listen(ctx, "tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		workspace, err := listen.Listen(ctx, "tcp", "127.0.0.1:0")
		if err != nil {
			_ = control.Close()
			return nil, err
		}
		ports := map[uint32]string{wire.ControlPort: control.Addr().String(), wire.WorkspacePort: workspace.Addr().String()}
		on, powerOff := context.WithCancel(ctx)
		dial := func(port uint32) (net.Conn, error) {
			conn, err := new(net.Dialer).DialContext(on, "tcp", ports[port])
			if err == nil {
				context.AfterFunc(on, func() { _ = conn.Close() })
			}
			return conn, err
		}
		ended := make(chan supervisor.Exit, 1)
		go func() {
			defer powerOff()
			guest(on, dial)
			if ctx.Err() != nil {
				ended <- supervisor.Exit{Code: -1, Signal: "SIGKILL"}
				return
			}
			ended <- supervisor.Exit{}
		}()
		return &supervisor.VM{Control: control, Workspace: workspace, Wait: func() supervisor.Exit { return <-ended }}, nil
	}
}

// Start serves a supervisor of config on a loopback port with ca's server
// TLS, until the test ends, and returns its address. A config with no Boot
// boots VMs whose guest is the worker: it attaches to /workspace over 9P
// and serves the control port with worker.Serve and /bin/bash, as the
// test's user, in a new directory of its own, which is not the
// workspace. A script controls its VM with lines it writes to the FIFO
// ../vm: "walk path" walks the /workspace path over 9P, and "poweroff"
// powers the VM off.
func Start(t *testing.T, ca *tlstest.Authority, config supervisor.Config) string {
	t.Helper()
	if config.Boot == nil {
		config.Boot = Boot(serve)
	}
	config.TLS = ca.ServerConfig(t)
	sup, err := supervisor.New(config)
	require.NoError(t, err)
	listener, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	served := make(chan error, 1)
	go func() { served <- sup.Serve(t.Context(), listener) }()
	t.Cleanup(func() { require.NoError(t, <-served) })
	return listener.Addr().String()
}

// serve is the worker's guest: it attaches to /workspace, serves the
// control port, and takes its scripts' lines to ../vm, until a poweroff
// or the VM's end.
func serve(ctx context.Context, dial func(port uint32) (net.Conn, error)) {
	ctx, powerOff := context.WithCancel(ctx)
	defer powerOff()
	conn, err := dial(wire.WorkspacePort)
	if err != nil {
		return
	}
	client, err := p9.NewClient(conn)
	if err != nil {
		return
	}
	defer client.Close()
	root, err := client.Attach("")
	if err != nil {
		return
	}
	control, err := dial(wire.ControlPort)
	if err != nil {
		return
	}
	context.AfterFunc(ctx, func() { _ = control.Close() })
	dir, err := os.MkdirTemp("", "tacklr-guest-")
	if err != nil {
		return
	}
	defer os.RemoveAll(dir)
	work, lines := filepath.Join(dir, "work"), filepath.Join(dir, "vm")
	if os.Mkdir(work, 0o700) != nil || unix.Mkfifo(lines, 0o600) != nil {
		return
	}
	fifo, err := os.OpenFile(lines, os.O_RDWR, 0) //nolint:gosec // G304: the guest's own FIFO
	if err != nil {
		return
	}
	context.AfterFunc(ctx, func() { _ = fifo.Close() })
	var taking sync.WaitGroup
	defer taking.Wait()
	defer powerOff()
	taking.Go(func() {
		for scan := bufio.NewScanner(fifo); scan.Scan(); {
			switch command, path, _ := strings.Cut(scan.Text(), " "); command {
			case "walk":
				_, _, _ = root.Walk(strings.Split(path, "/"))
			case "poweroff":
				powerOff()
			}
		}
	})
	_ = worker.Serve(ctx, control, worker.Runner{Bash: "/bin/bash", Dir: work, Env: []string{"PATH=/usr/bin:/bin"}})
}
