package main

import (
	"cmp"
	"crypto/tls"
	"os"

	"github.com/ryanaldo34/tacklr/engine/internal/envconfig"
	"github.com/ryanaldo34/tacklr/engine/internal/tlsfiles"
	"github.com/ryanaldo34/tacklr/engine/sandbox/supervisor"
	"github.com/ryanaldo34/tacklr/vfs/adapters"
)

// config is the supervisor's configuration: its listener, the VMs it
// boots, whose logs go to stderr, and the supervisor it serves there.
type config struct {
	addr       string
	vm         supervisor.Firecracker
	supervisor supervisor.Config
}

// parseConfig is the configuration in the environment getenv reads. It
// fails with one error that names every variable that is missing or not
// valid.
func parseConfig(getenv func(string) string) (config, error) {
	env := &envconfig.Env{Getenv: getenv}
	env.Required("TACKLR_SUPERVISOR_TLS_CERT")
	env.Required("TACKLR_SUPERVISOR_TLS_KEY")
	env.Required("TACKLR_SUPERVISOR_CLIENT_CA")
	env.Required("TACKLR_SUPERVISOR_GATEWAY_CA")
	own := env.Pair("TACKLR_SUPERVISOR_TLS_CERT", "TACKLR_SUPERVISOR_TLS_KEY")
	clients, gateways := env.Pool("TACKLR_SUPERVISOR_CLIENT_CA"), env.Pool("TACKLR_SUPERVISOR_GATEWAY_CA")
	c := config{
		addr: cmp.Or(getenv("TACKLR_SUPERVISOR_ADDR"), ":9444"),
		vm: supervisor.Firecracker{
			Path:      cmp.Or(getenv("TACKLR_FIRECRACKER"), "/usr/local/bin/firecracker"),
			Kernel:    cmp.Or(getenv("TACKLR_KERNEL"), "/var/lib/tacklr/vmlinux"),
			Rootfs:    cmp.Or(getenv("TACKLR_ROOTFS"), "/var/lib/tacklr/rootfs.ext4"),
			VCPUs:     env.Int("TACKLR_VCPUS"),
			MemoryMiB: env.Int("TACKLR_MEMORY_MIB"),
			Log:       os.Stderr,
		},
		supervisor: supervisor.Config{
			Authorize:   tlsfiles.Admit(env.List("TACKLR_SUPERVISOR_CLIENT_IDS")),
			Codecs:      adapters.Codecs(),
			BootTimeout: env.Duration("TACKLR_BOOT_TIMEOUT"),
			StopTimeout: env.Duration("TACKLR_STOP_TIMEOUT"),
		},
	}
	if own != nil && clients != nil && gateways != nil {
		c.supervisor.TLS = tlsfiles.Listener(own, clients, "h2")
		c.supervisor.GatewayTLS = func(serverName string) *tls.Config { return tlsfiles.Client(own, gateways, serverName) }
	}
	c.supervisor.Boot = c.vm.Boot
	return c, env.Err()
}
