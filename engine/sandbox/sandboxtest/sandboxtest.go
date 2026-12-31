// Package sandboxtest starts sandbox supervisors and file gateways for
// tests: a supervisor on a loopback port whose VMs boot in-process (Boot),
// a gateway on another (Gateway), and a grant on a gateway (Grant). Each VM's guest is
// a func of the test process that dials the supervisor's listeners over
// loopback, with no VMM, guest image, /dev/kvm or namespaces. By default
// it is the real worker (package sandbox/worker), serving runs with
// /bin/bash.
package sandboxtest

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/hugelgupf/p9/p9"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/ryanaldo34/tacklr/credential"
	wire "github.com/ryanaldo34/tacklr/engine/internal/wire/sandbox"
	"github.com/ryanaldo34/tacklr/engine/sandbox/gateway"
	"github.com/ryanaldo34/tacklr/engine/sandbox/supervisor"
	"github.com/ryanaldo34/tacklr/engine/sandbox/worker"
	"github.com/ryanaldo34/tacklr/internal/tlstest"
	gw "github.com/ryanaldo34/tacklr/internal/wire/gateway"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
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
// TLS, until the test ends, and returns its address. A config with no
// GatewayTLS dials gateways with a client certificate of ca, verifying them
// with ca as the server name they are dialed by. A config with no Boot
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
	if config.GatewayTLS == nil {
		config.GatewayTLS = func(serverName string) *tls.Config {
			c := tlstest.ClientConfig(t, ca, ca)
			c.ServerName = serverName
			return c
		}
	}
	sup, err := supervisor.New(config)
	require.NoError(t, err)
	listener, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	served := make(chan error, 1)
	go func() { served <- sup.Serve(t.Context(), listener) }()
	t.Cleanup(func() { require.NoError(t, <-served) })
	return listener.Addr().String()
}

// Gateway starts a file gateway of config on a loopback port and returns
// its address. A config with no TLS has ca's server TLS for 127.0.0.1. It
// serves until the test ends.
func Gateway(t *testing.T, ca *tlstest.Authority, config gateway.Config) string {
	t.Helper()
	if config.TLS == nil {
		config.TLS = ca.ServerConfig(t)
	}
	g, err := gateway.New(config)
	require.NoError(t, err)
	listener, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	served := make(chan error, 1)
	go func() { served <- g.Serve(t.Context(), listener) }()
	t.Cleanup(func() { require.NoError(t, <-served) })
	return listener.Addr().String()
}

// Grant opens a grant of session s, of the tree whose root is root, on the
// gateway at address, for the supervisor named supervisor, as the session
// runtime does, with a client certificate of ca; it binds bindings, and
// until the grant ends answers the gateway's credential requests from
// creds for root, and the calls of the folders the agent host serves with
// host, as the agent host's SDK does (vfs.Serve). It returns the grant and the gateway's answer to the
// bind, once it comes. end ends the stream, as the runtime does when its worker ends,
// and returns once the gateway has ended the grant; the test's end ends
// it too.
func Grant(t *testing.T, ca *tlstest.Authority, address, supervisor string, bindings []mount.Binding, creds credential.Credentials, host vfs.Open) (grant string, bound <-chan gw.Message, end func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: tlstest.ClientConfig(t, ca, ca), Protocols: protocols}}
	requests, send := io.Pipe()
	context.AfterFunc(ctx, func() { _ = send.Close() })
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+address+gw.GrantPath, requests)
	require.NoError(t, err)
	out := gw.NewWriter(send)
	go func() {
		_ = gw.Write(out, gw.Message{Type: gw.TypeOpen, Session: "s", Root: "root", Supervisor: supervisor})
	}()
	response, err := client.Do(request)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, response.StatusCode)
	context.AfterFunc(ctx, func() { _ = response.Body.Close() })
	in := gw.NewReader(response.Body)
	require.NoError(t, gw.Write(out, gw.Message{Type: gw.TypeBind, ID: 1, Bindings: bindings}))
	answers := make(chan gw.Message, 1)
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		for {
			m, err := gw.Read(in)
			switch {
			case err != nil:
				return
			case m.Type == gw.TypeBound:
				answers <- m
			case m.Type == gw.TypeFile:
				go func() {
					r, data := vfs.Serve(ctx, host, vfs.Slot{Session: "s", Name: m.File.Mount, Binding: *m.File.Binding}, m.File, m.Data)
					_ = gw.Write(out, gw.Message{Type: gw.TypeFileResult, Re: m.ID, Result: r, Data: data})
				}()
			default:
				go func() { _ = gw.Write(out, answer(ctx, creds, "root", m)) }()
			}
		}
	}()
	end = func() {
		_ = send.Close()
		<-ended
	}
	return response.Header.Get(gw.GrantHeader), answers, end
}

// answer is the answer of creds, for root, to the gateway's credentials
// request m.
func answer(ctx context.Context, creds credential.Credentials, root string, m gw.Message) gw.Message {
	var c credential.Credential
	var err error
	if m.Type == gw.TypeCredentialsGet {
		c, err = creds.Get(ctx, root, m.Name)
	} else {
		c, err = creds.Refresh(ctx, root, m.Credential)
	}
	a := gw.Message{Type: gw.TypeCredentials, Re: m.ID, Credential: c}
	switch {
	case errors.Is(err, credential.ErrExpired):
		a.Expired = []string{m.Name}
	case err != nil:
		a.Error = err.Error()
	}
	return a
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
