package supervisor_test

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/sandbox"
	"github.com/ryanaldo34/tacklr/sandbox/sandboxtest"
	"github.com/ryanaldo34/tacklr/sandbox/supervisor"
	"github.com/ryanaldo34/tacklr/vfs"
)

func TestAVMRunsAScriptOnItsWorkspace(t *testing.T) {
	ca := sandboxtest.NewAuthority(t)
	dir := t.TempDir()
	tree := vfs.Tree(vfs.At("work", vfs.Local(dir)))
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

func TestSupervisorRefusesAClientThatAuthorizeDenies(t *testing.T) {
	ca := sandboxtest.NewAuthority(t)
	address := sandboxtest.Start(t, ca, supervisor.Config{
		Firecracker: "/nonexistent/firecracker",
		Authorize: func(client *x509.Certificate) error {
			return fmt.Errorf("%s may not start workers", client.URIs[0])
		},
	}).Address

	_, err := sandbox.NewClient(address, sandboxtest.ClientConfig(t, ca, ca)).Start(t.Context(), "s", "s")

	require.EqualError(t, err, "sandbox: the supervisor refused the worker: 403 spiffe://tacklr.test/runtime may not start workers")
}

func TestSupervisorRefusesAClientCertificateFromAnotherAuthority(t *testing.T) {
	ca := sandboxtest.NewAuthority(t)
	address := sandboxtest.Start(t, ca, supervisor.Config{Firecracker: "/nonexistent/firecracker"}).Address

	_, err := sandbox.NewClient(address, sandboxtest.ClientConfig(t, ca, sandboxtest.NewAuthority(t))).Start(t.Context(), "s", "s")

	require.ErrorContains(t, err, "sandbox: start a worker:")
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
