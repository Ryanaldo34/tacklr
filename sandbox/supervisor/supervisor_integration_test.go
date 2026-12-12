//go:build integration

package supervisor_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/sandbox/sandboxtest"
	"github.com/ryanaldo34/tacklr/sandbox/supervisor"
	"github.com/ryanaldo34/tacklr/vfs"
)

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
