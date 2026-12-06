package supervisor

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/sandbox/internal/wire"
)

func TestProcessEndsAsItsFirecrackerDoes(t *testing.T) {
	cases := []struct {
		name   string
		script string
		cancel bool
		status *wire.Exit
	}{
		{"an exit", "exit 3", false, &wire.Exit{Code: 3}},
		{"the end of its context", "exec /bin/sleep 600", true, &wire.Exit{Code: -1, Signal: "SIGKILL"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			firecracker := filepath.Join(t.TempDir(), "firecracker")
			require.NoError(t, os.WriteFile(firecracker, []byte("#!/bin/sh\n"+c.script+"\n"), 0o700)) //nolint:gosec // G306: the test's own program
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			p, err := startProcess(ctx, machine{firecracker: firecracker, kernel: "/dev/null", rootfs: "/dev/null"})
			require.NoError(t, err)

			if c.cancel {
				cancel()
			}
			p.close()

			require.Equal(t, c.status, p.status)
		})
	}
}

func TestProcessFailsWithoutFirecracker(t *testing.T) {
	_, err := startProcess(t.Context(), machine{firecracker: filepath.Join(t.TempDir(), "missing")})

	require.ErrorContains(t, err, "supervisor: start Firecracker")
}
