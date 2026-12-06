package supervisor

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/ryanaldo34/tacklr/sandbox/internal/wire"
)

// guestCID is the guest's vsock address. Each VM has its own vsock
// device, so every guest has the same one.
const guestCID = 3

// bootArgs are the guest kernel's arguments: the serial console (the VM's
// log), a reboot that ends Firecracker, a reboot one second after a panic,
// such as the end of init, and the worker as init.
const bootArgs = "console=ttyS0 reboot=k panic=1 pci=off init=/sbin/tacklr-sandbox-worker"

// vmmUID and vmmGID are the IDs of Firecracker inside its user namespace
// (nobody). They are not 0, so Firecracker has no capabilities in its
// namespaces after exec.
const (
	vmmUID = 65534
	vmmGID = 65534
)

// vmmNamespaces are the namespaces of each Firecracker process. The
// network namespace has only a loopback device that is down, and the VM
// has no network device.
const vmmNamespaces = syscall.CLONE_NEWUSER | syscall.CLONE_NEWPID | syscall.CLONE_NEWNS |
	syscall.CLONE_NEWNET | syscall.CLONE_NEWIPC | syscall.CLONE_NEWUTS | syscall.CLONE_NEWCGROUP

// machine is what each VM of a supervisor runs.
type machine struct {
	firecracker string
	kernel      string
	rootfs      string
	vcpus       int
	memoryMiB   int
	log         io.Writer
}

// vmConfig is Firecracker's configuration file (--config-file).
type vmConfig struct {
	BootSource struct {
		KernelImagePath string `json:"kernel_image_path"`
		BootArgs        string `json:"boot_args"`
	} `json:"boot-source"`
	Drives  []vmDrive `json:"drives"`
	Machine struct {
		VCPUCount  int `json:"vcpu_count"`
		MemSizeMiB int `json:"mem_size_mib"`
	} `json:"machine-config"`
	Vsock struct {
		GuestCID int    `json:"guest_cid"`
		UDSPath  string `json:"uds_path"`
	} `json:"vsock"`
}

type vmDrive struct {
	DriveID      string `json:"drive_id"`
	PathOnHost   string `json:"path_on_host"`
	IsRootDevice bool   `json:"is_root_device"`
	IsReadOnly   bool   `json:"is_read_only"`
}

// process is one running VM: the listeners of the guest's connections to
// the host, and its end. ended is done once the VM has ended, and status,
// how it ended, is set before. cleanup removes what the VM left on the
// host.
type process struct {
	control   net.Listener
	workspace net.Listener
	ended     context.Context
	status    *wire.Exit
	cleanup   func()
}

// startProcess boots a VM of m. Firecracker runs with no API socket, from
// a configuration file in a new directory, in new namespaces, with an
// empty environment. Its stdout (its log and the guest's console) goes to
// m.log. The guest connects to the listeners of the VM's vsock ports.
// When ctx ends, Firecracker is killed: it is the first process of its pid
// namespace, so the whole namespace, and the VM, ends with it.
func startProcess(ctx context.Context, m machine) (_ *process, err error) {
	dir, err := os.MkdirTemp("", "tacklr-vm-")
	if err != nil {
		return nil, fmt.Errorf("supervisor: the VM directory: %w", err)
	}
	ended, end := context.WithCancel(context.WithoutCancel(ctx))
	p := &process{ended: ended, cleanup: func() { _ = os.RemoveAll(dir) }}
	defer func() {
		if err != nil {
			end()
			p.closeListeners()
			_ = os.RemoveAll(dir)
		}
	}()
	vsock := filepath.Join(dir, "v.sock")
	if p.control, err = net.Listen("unix", fmt.Sprintf("%s_%d", vsock, wire.ControlPort)); err != nil {
		return nil, fmt.Errorf("supervisor: the control socket: %w", err)
	}
	if p.workspace, err = net.Listen("unix", fmt.Sprintf("%s_%d", vsock, wire.WorkspacePort)); err != nil {
		return nil, fmt.Errorf("supervisor: the workspace socket: %w", err)
	}
	var config vmConfig
	config.BootSource.KernelImagePath = m.kernel
	config.BootSource.BootArgs = bootArgs
	config.Drives = []vmDrive{{DriveID: "root", PathOnHost: m.rootfs, IsRootDevice: true, IsReadOnly: true}}
	config.Machine.VCPUCount = m.vcpus
	config.Machine.MemSizeMiB = m.memoryMiB
	config.Vsock.GuestCID = guestCID
	config.Vsock.UDSPath = vsock
	encoded, _ := json.Marshal(config)
	configPath := filepath.Join(dir, "vm.json")
	if err := os.WriteFile(configPath, encoded, 0o600); err != nil {
		return nil, fmt.Errorf("supervisor: the VM configuration: %w", err)
	}
	log := m.log
	if log == nil {
		log = io.Discard
	}
	cmd := exec.CommandContext(ctx, m.firecracker, "--no-api", "--config-file", configPath, "--level", "Warning") //nolint:gosec // G204: the host's own Firecracker, from its Config
	cmd.Env = []string{}
	cmd.Dir = dir
	cmd.Stdout, cmd.Stderr = log, log
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags:                 vmmNamespaces,
		UidMappings:                []syscall.SysProcIDMap{{ContainerID: vmmUID, HostID: os.Getuid(), Size: 1}},
		GidMappings:                []syscall.SysProcIDMap{{ContainerID: vmmGID, HostID: os.Getgid(), Size: 1}},
		GidMappingsEnableSetgroups: false,
		Setsid:                     true,
		Pdeathsig:                  syscall.SIGKILL,
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("supervisor: start Firecracker: %w", err)
	}
	go func() {
		_ = cmd.Wait()
		p.status = exitOf(cmd.ProcessState)
		end()
	}()
	return p, nil
}

// accept waits for the guest to connect to l, once, and stops listening.
// It fails when ctx ends first.
func accept(ctx context.Context, l net.Listener) (net.Conn, error) {
	stop := context.AfterFunc(ctx, func() { _ = l.Close() })
	defer stop()
	defer l.Close()
	return l.Accept()
}

// closeListeners stops listening for the guest.
func (p *process) closeListeners() {
	for _, l := range []net.Listener{p.control, p.workspace} {
		if l != nil {
			_ = l.Close()
		}
	}
}

// close waits until the VM has ended, and removes what it left.
func (p *process) close() {
	<-p.ended.Done()
	p.closeListeners()
	p.cleanup()
}

// exitOf is how a Firecracker process ended.
func exitOf(state *os.ProcessState) *wire.Exit {
	status, _ := state.Sys().(syscall.WaitStatus)
	if status.Signaled() {
		return &wire.Exit{Code: -1, Signal: unix.SignalName(status.Signal())}
	}
	return &wire.Exit{Code: status.ExitStatus()}
}
