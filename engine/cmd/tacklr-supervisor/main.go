// Command tacklr-supervisor is Tacklr's sandbox supervisor, which runs on
// a sandbox host with /dev/kvm: it boots a Firecracker microVM for each
// worker the engine starts, runs the engine's scripts in it, and serves
// its /workspace from the file gateway the engine names, with the grant
// the engine opened there. Untrusted code runs only in its VMs, which
// have no network and no credentials. It takes only mTLS clients whose
// certificates TACKLR_SUPERVISOR_CLIENT_CA verifies and carry a URI or
// DNS SAN TACKLR_SUPERVISOR_CLIENT_IDS lists, and presents its own
// certificate, which must carry the name the engine dials it by, to the
// gateways TACKLR_SUPERVISOR_GATEWAY_CA verifies. It reads its
// certificate again at the first handshake after its files changed.
//
// Its configuration is the environment:
//
//	TACKLR_SUPERVISOR_ADDR                             the listener (:9444)
//	TACKLR_SUPERVISOR_TLS_CERT, TACKLR_SUPERVISOR_TLS_KEY  required: the certificate, for server and client auth, and key
//	TACKLR_SUPERVISOR_CLIENT_CA                        required: the CA bundle of engines
//	TACKLR_SUPERVISOR_CLIENT_IDS                       required: the comma-separated URI or DNS SANs of engine certificates
//	TACKLR_SUPERVISOR_GATEWAY_CA                       required: the CA bundle of file gateways
//	TACKLR_FIRECRACKER                                 the firecracker binary (/usr/local/bin/firecracker)
//	TACKLR_KERNEL                                      the guest kernel (/var/lib/tacklr/vmlinux)
//	TACKLR_ROOTFS                                      the guest root file system (/var/lib/tacklr/rootfs.ext4)
//	TACKLR_VCPUS, TACKLR_MEMORY_MIB                    each VM's vCPUs (1) and memory (512)
//	TACKLR_BOOT_TIMEOUT                                how long a VM has to boot (10s)
//	TACKLR_STOP_TIMEOUT                                how long a guest has to exit once it hung up (5s)
//	OTEL_EXPORTER_OTLP_ENDPOINT                        the OTLP endpoint of traces, metrics and logs (none)
//	OTEL_EXPORTER_OTLP_PROTOCOL                        grpc or http (grpc)
//
// On SIGTERM or SIGINT the supervisor kills its VMs and exits.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/ryanaldo34/tacklr/engine/internal/telemetry/export"
	"github.com/ryanaldo34/tacklr/engine/sandbox/supervisor"
)

func main() {
	slog.SetDefault(slog.New(slog.NewMultiHandler(slog.NewJSONHandler(os.Stderr, nil), export.SlogHandler())))
	if err := start(); err != nil {
		slog.Error("the supervisor stopped", "error", err)
		os.Exit(1)
	}
}

// start serves the supervisor of the environment's configuration until
// SIGTERM or SIGINT.
func start() error {
	cfg, err := parseConfig(os.Getenv)
	if err != nil {
		return fmt.Errorf("the configuration is not valid:\n%w", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	flush, err := export.Init(ctx, export.Config{ServiceName: "tacklr-supervisor"})
	if err != nil {
		return err
	}
	defer func() { _ = flush(context.WithoutCancel(ctx)) }()
	s, err := supervisor.New(cfg.supervisor)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", cfg.addr)
	if err != nil {
		return err
	}
	slog.InfoContext(ctx, "the supervisor serves", "addr", listener.Addr().String())
	return s.Serve(ctx, listener)
}
