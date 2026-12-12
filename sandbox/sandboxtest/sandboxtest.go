// Package sandboxtest starts sandbox supervisors for tests: a test
// certificate authority, and a supervisor on a loopback port. A test that
// boots real Firecracker microVMs builds the guest image (make
// sandbox-image), and needs /dev/kvm.
package sandboxtest

import (
	"bytes"
	"cmp"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/internal/tlstest"
	"github.com/ryanaldo34/tacklr/sandbox/supervisor"
)

// Image is the paths of the guest image.
type Image struct {
	Firecracker, Kernel, Rootfs string
}

// BuildImage builds the guest image, one test binary at a time (make
// sandbox-image), and returns its paths. It fails the test on a host
// without /dev/kvm: the sandbox tests boot real microVMs.
func BuildImage(t *testing.T) Image {
	t.Helper()
	_, err := os.Stat("/dev/kvm")
	require.NoError(t, err, "the sandbox tests boot Firecracker microVMs and need /dev/kvm")
	_, file, _, ok := runtime.Caller(0)
	require.True(t, ok)
	root := filepath.Join(filepath.Dir(file), "..", "..")
	out := filepath.Join(root, "sandbox", "image", "out")
	require.NoError(t, os.MkdirAll(out, 0o750))
	lock, err := os.OpenFile(filepath.Join(out, ".build.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	require.NoError(t, err)
	defer lock.Close()
	require.NoError(t, syscall.Flock(int(lock.Fd()), syscall.LOCK_EX))
	output, err := exec.Command("make", "-C", root, "sandbox-image").CombinedOutput()
	require.NoError(t, err, "build the sandbox image:\n%s", output)
	return Image{
		Firecracker: filepath.Join(out, "firecracker"),
		Kernel:      filepath.Join(out, "vmlinux"),
		Rootfs:      filepath.Join(out, "rootfs.ext4"),
	}
}

// Start serves a supervisor on a loopback port with ca's server TLS, until
// the test ends, and returns its address. A
// config with no Firecracker boots fake VMs: the test binary, which Main
// runs as Firecracker. Kernel, /dev/null when empty, picks the fake
// guest's behavior (KernelNeverConnects, KernelHangsUp,
// KernelBreaksProtocol). A test that boots real VMs sets the paths of
// BuildImage. The VMs' log is in the test's output when the test fails.
func Start(t *testing.T, ca *tlstest.Authority, config supervisor.Config) string {
	t.Helper()
	if config.Firecracker == "" {
		executable, err := os.Executable()
		require.NoError(t, err)
		config.Firecracker = executable
	}
	config.Kernel = cmp.Or(config.Kernel, "/dev/null")
	config.Rootfs = cmp.Or(config.Rootfs, "/dev/null")
	config.TLS = ca.ServerConfig(t)
	log := &syncBuffer{}
	config.Log = log
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("the VMs' log:\n%s", log.String())
		}
	})
	sup, err := supervisor.New(config)
	require.NoError(t, err)
	listener, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	served := make(chan error, 1)
	go func() { served <- sup.Serve(t.Context(), listener) }()
	t.Cleanup(func() { require.NoError(t, <-served) })
	return listener.Addr().String()
}

// syncBuffer is a buffer that the VMs write their log to concurrently.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
