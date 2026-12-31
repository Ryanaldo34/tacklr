//go:build e2e

package sandboxtest

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/engine/sandbox/supervisor"
)

// BuildImage builds the guest image, one test binary at a time (make
// sandbox-image), and returns a Firecracker of it whose log goes to the
// test's output. It fails the test on a host without /dev/kvm.
func BuildImage(t *testing.T) supervisor.Firecracker {
	t.Helper()
	_, err := os.Stat("/dev/kvm")
	require.NoError(t, err, "the e2e sandbox tests boot Firecracker microVMs and need /dev/kvm")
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
	return supervisor.Firecracker{
		Path:   filepath.Join(out, "firecracker"),
		Kernel: filepath.Join(out, "vmlinux"),
		Rootfs: filepath.Join(out, "rootfs.ext4"),
		Log:    t.Output(),
	}
}
