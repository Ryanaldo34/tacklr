package supervisor

import (
	"cmp"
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

	wire "github.com/ryanaldo34/tacklr/engine/internal/wire/sandbox"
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

const (
	defaultVCPUs     = 1
	defaultMemoryMiB = 512
)

// Firecracker boots each worker's VM with Firecracker (make sandbox-image
// builds the binary, the kernel and the root file system): Boot is a
// Config.Boot. The supervisor's user must be able to open /dev/kvm and
// create user namespaces.
type Firecracker struct {
	// Path is the path of the firecracker binary.
	Path string
	// Kernel is the path of the guest kernel: it has 9P and vsock built in.
	Kernel string
	// Rootfs is the path of the guest's root file system image: ext4 with
	// the worker as its init. Every VM opens it read-only.
	Rootfs string
	// VCPUs is the vCPU count of each VM. Zero is 1.
	VCPUs int
	// MemoryMiB is the memory of each VM. Zero is 512.
	MemoryMiB int
	// Log, if set, gets Firecracker's log and each guest's console.
	Log io.Writer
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

// Boot boots a VM. Firecracker runs with no API socket, from a
// configuration file in a new directory, in new user, pid, mount,
// network, IPC, UTS and cgroup namespaces, with an empty environment, in
// the supervisor's working directory. Its stdout (its log and the guest's
// console) goes to f.Log. The guest connects to the Unix sockets of the
// VM's vsock ports. When ctx ends, Firecracker is killed: it is the first
// process of its pid namespace, so the whole namespace, and the VM, ends
// with it. The VM's Wait removes its directory.
func (f Firecracker) Boot(ctx context.Context) (_ *VM, err error) {
	dir, err := os.MkdirTemp("", "tacklr-vm-")
	if err != nil {
		return nil, fmt.Errorf("supervisor: the VM directory: %w", err)
	}
	vm := &VM{}
	defer func() {
		if err != nil {
			for _, l := range []net.Listener{vm.Control, vm.Workspace} {
				if l != nil {
					_ = l.Close()
				}
			}
			_ = os.RemoveAll(dir)
		}
	}()
	vsock := filepath.Join(dir, "v.sock")
	if vm.Control, err = net.Listen("unix", fmt.Sprintf("%s_%d", vsock, wire.ControlPort)); err != nil {
		return nil, fmt.Errorf("supervisor: the control socket: %w", err)
	}
	if vm.Workspace, err = net.Listen("unix", fmt.Sprintf("%s_%d", vsock, wire.WorkspacePort)); err != nil {
		return nil, fmt.Errorf("supervisor: the workspace socket: %w", err)
	}
	var config vmConfig
	config.BootSource.KernelImagePath = f.Kernel
	config.BootSource.BootArgs = bootArgs
	config.Drives = []vmDrive{{DriveID: "root", PathOnHost: f.Rootfs, IsRootDevice: true, IsReadOnly: true}}
	config.Machine.VCPUCount = cmp.Or(f.VCPUs, defaultVCPUs)
	config.Machine.MemSizeMiB = cmp.Or(f.MemoryMiB, defaultMemoryMiB)
	config.Vsock.GuestCID = guestCID
	config.Vsock.UDSPath = vsock
	encoded, _ := json.Marshal(config)
	configPath := filepath.Join(dir, "vm.json")
	if err := os.WriteFile(configPath, encoded, 0o600); err != nil {
		return nil, fmt.Errorf("supervisor: the VM configuration: %w", err)
	}
	cmd := exec.CommandContext(ctx, f.Path, "--no-api", "--config-file", configPath, "--level", "Warning") //nolint:gosec // G204: the host's own Firecracker, from its configuration
	cmd.Env = []string{}
	cmd.Stdout, cmd.Stderr = f.Log, f.Log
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
	vm.Wait = func() Exit {
		_ = cmd.Wait()
		_ = os.RemoveAll(dir)
		status, _ := cmd.ProcessState.Sys().(syscall.WaitStatus)
		if status.Signaled() {
			return Exit{Code: -1, Signal: unix.SignalName(status.Signal())}
		}
		return Exit{Code: status.ExitStatus()}
	}
	return vm, nil
}
