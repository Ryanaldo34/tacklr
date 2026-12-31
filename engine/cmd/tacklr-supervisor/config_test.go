package main

import (
	"maps"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/engine/sandbox/supervisor"
	"github.com/ryanaldo34/tacklr/internal/tlstest"
)

// environment is the environment of every required variable, with the
// files of s, and extra.
func environment(s tlstest.Secret, extra map[string]string) func(string) string {
	env := map[string]string{
		"TACKLR_SUPERVISOR_TLS_CERT":   s.Cert,
		"TACKLR_SUPERVISOR_TLS_KEY":    s.Key,
		"TACKLR_SUPERVISOR_CLIENT_CA":  s.CA,
		"TACKLR_SUPERVISOR_CLIENT_IDS": "spiffe://tacklr.test/runtime",
		"TACKLR_SUPERVISOR_GATEWAY_CA": s.CA,
	}
	maps.Copy(env, extra)
	return func(name string) string { return env[name] }
}

func TestParseConfig_theRequiredVariablesAloneTakeTheDefaults(t *testing.T) {
	s := tlstest.MountSecret(t, tlstest.NewAuthority(t))

	c, err := parseConfig(environment(s, nil))

	require.NoError(t, err)
	require.Equal(t, ":9444", c.addr)
	require.Equal(t, supervisor.Firecracker{Path: "/usr/local/bin/firecracker", Kernel: "/var/lib/tacklr/vmlinux", Rootfs: "/var/lib/tacklr/rootfs.ext4", Log: os.Stderr}, c.vm)
	_, err = supervisor.New(c.supervisor)
	require.NoError(t, err)
	require.Equal(t, "gateway", c.supervisor.GatewayTLS("gateway").ServerName)
}

func TestParseConfig_everyOptionalVariableConfiguresItsSetting(t *testing.T) {
	s := tlstest.MountSecret(t, tlstest.NewAuthority(t))

	c, err := parseConfig(environment(s, map[string]string{
		"TACKLR_SUPERVISOR_ADDR": ":1", "TACKLR_FIRECRACKER": "/fc", "TACKLR_KERNEL": "/k", "TACKLR_ROOTFS": "/r",
		"TACKLR_VCPUS": "2", "TACKLR_MEMORY_MIB": "1024", "TACKLR_BOOT_TIMEOUT": "3s", "TACKLR_STOP_TIMEOUT": "4s",
	}))

	require.NoError(t, err)
	require.Equal(t, ":1", c.addr)
	require.Equal(t, supervisor.Firecracker{Path: "/fc", Kernel: "/k", Rootfs: "/r", VCPUs: 2, MemoryMiB: 1024, Log: os.Stderr}, c.vm)
	require.Equal(t, 3*time.Second, c.supervisor.BootTimeout)
	require.Equal(t, 4*time.Second, c.supervisor.StopTimeout)
}

func TestParseConfig_anEmptyEnvironmentNamesEveryRequiredVariable(t *testing.T) {
	_, err := parseConfig(func(string) string { return "" })

	require.EqualError(t, err, strings.Join([]string{
		"TACKLR_SUPERVISOR_TLS_CERT is required", "TACKLR_SUPERVISOR_TLS_KEY is required", "TACKLR_SUPERVISOR_CLIENT_CA is required",
		"TACKLR_SUPERVISOR_GATEWAY_CA is required", "TACKLR_SUPERVISOR_CLIENT_IDS is required",
	}, "\n"))
}
