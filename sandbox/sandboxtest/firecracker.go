package sandboxtest

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/hugelgupf/p9/p9"
	"golang.org/x/sys/unix"

	wire "github.com/ryanaldo34/tacklr/internal/wire/sandbox"
	"github.com/ryanaldo34/tacklr/sandbox/worker"
)

// Kernels of a fake VM whose guest misbehaves: one that never connects
// to the host, one that closes its control connection at once, and one
// that sends done before ready.
const (
	KernelNeverConnects  = "/sandboxtest/never-connects"
	KernelHangsUp        = "/sandboxtest/hangs-up"
	KernelBreaksProtocol = "/sandboxtest/breaks-protocol"
)

// Main runs m, the tests of a package that starts supervisors with fake
// VMs (Start), from its TestMain:
//
//	func TestMain(m *testing.M) { sandboxtest.Main(m) }
//
// When the supervisor starts the test binary as Firecracker, Main runs a
// fake VM instead. Its guest connects to the vsock ports of the
// configuration file, attaches to /workspace over 9P, and serves the
// control port with worker.Serve and /bin/bash, as the user of the VM's
// namespaces, in a directory of its own. That directory is not the
// workspace: a line written to the FIFO ../walk is a /workspace path the
// guest walks over 9P. A SIGTERM, from a script's kill 1, powers the VM
// off: it exits 0, as Firecracker does when its guest reboots.
func Main(m *testing.M) {
	if len(os.Args) < 2 || os.Args[1] != "--no-api" {
		m.Run()
		return
	}
	poweroff := make(chan os.Signal, 1)
	signal.Notify(poweroff, syscall.SIGTERM)
	go func() {
		if err := boot(); err != nil {
			fmt.Fprintln(os.Stderr, "sandboxtest: the fake VM:", err)
		}
		poweroff <- syscall.SIGTERM
	}()
	<-poweroff
	syscall.Exit(0)
}

// boot runs the fake guest of the VM that the configuration file of the
// command line describes, until its control connection ends.
func boot() error {
	encoded, err := os.ReadFile(os.Args[slices.Index(os.Args, "--config-file")+1]) //nolint:gosec // G703: the supervisor's own configuration file
	if err != nil {
		return err
	}
	var vm struct {
		BootSource struct {
			Kernel string `json:"kernel_image_path"`
		} `json:"boot-source"`
		Vsock struct {
			UDSPath string `json:"uds_path"`
		} `json:"vsock"`
	}
	if err := json.Unmarshal(encoded, &vm); err != nil {
		return err
	}
	dial := func(port uint32) (net.Conn, error) {
		return net.Dial("unix", fmt.Sprintf("%s_%d", vm.Vsock.UDSPath, port))
	}
	if vm.BootSource.Kernel == KernelNeverConnects {
		select {}
	}
	workspace, err := dial(wire.WorkspacePort)
	if err != nil {
		return err
	}
	defer workspace.Close()
	client, err := p9.NewClient(workspace)
	if err != nil {
		return err
	}
	root, err := client.Attach("")
	if err != nil {
		return err
	}
	control, err := dial(wire.ControlPort)
	if err != nil {
		return err
	}
	defer control.Close()
	switch vm.BootSource.Kernel {
	case KernelHangsUp:
		_ = control.Close()
		select {}
	case KernelBreaksProtocol:
		_ = wire.Write(wire.NewWriter(control), wire.GuestMessage{Type: wire.TypeDone})
		select {}
	}
	vmDir := filepath.Dir(vm.Vsock.UDSPath)
	dir, walks := filepath.Join(vmDir, "guest"), filepath.Join(vmDir, "walk")
	if err := os.Mkdir(dir, 0o700); err != nil {
		return err
	}
	if err := unix.Mkfifo(walks, 0o600); err != nil {
		return err
	}
	go walk(root, walks)
	return worker.Serve(context.Background(), control, worker.Runner{Bash: "/bin/bash", Dir: dir, Env: []string{"PATH=/usr/bin:/bin"}})
}

// walk walks root to each path written to the FIFO walks.
func walk(root p9.File, walks string) {
	for {
		f, err := os.Open(walks) //nolint:gosec // G304: the fake guest's own FIFO
		if err != nil {
			return
		}
		lines := bufio.NewScanner(f)
		for lines.Scan() {
			_, _, _ = root.Walk(strings.Split(lines.Text(), "/"))
		}
		_ = f.Close()
	}
}
