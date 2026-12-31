// Command tacklr-gateway is Tacklr's file gateway: the one process that
// holds the keys of the files a sandbox's workers see, and the only one
// that reaches their storage. The engine opens a grant for each worker,
// binds the session's folders to it and answers its credential requests;
// the worker's sandbox supervisor reads and writes the grant's files. It
// takes only mTLS clients whose certificates TACKLR_GATEWAY_CLIENT_CA
// verifies: engines, whose certificates carry a URI or DNS SAN
// TACKLR_GATEWAY_ENGINE_IDS lists, and supervisors, whose certificates
// carry the name each grant pins. It reads its certificate again at the
// first handshake after its files changed.
//
// Its configuration is the environment:
//
//	TACKLR_GATEWAY_ADDR                          the listener (:9443)
//	TACKLR_GATEWAY_TLS_CERT, TACKLR_GATEWAY_TLS_KEY  required: the gateway's certificate and key
//	TACKLR_GATEWAY_CLIENT_CA                     required: the CA bundle of engines and supervisors
//	TACKLR_GATEWAY_ENGINE_IDS                    required: the comma-separated URI or DNS SANs of engine certificates
//	TACKLR_GATEWAY_MOUNTS                        a JSON array of the gateway's own mounts, each in every grant:
//	                                             {"name","kind":"local","dir","read_only"}
//	                                             {"name","kind":"s3","bucket","prefix","region","endpoint","read_only"}
//	                                             {"name","kind":"azureblob","container","prefix","connection_string_env","read_only"}
//	AWS_REGION, AWS_ENDPOINT_URL                 the region and endpoint of s3 mounts that name none
//	OTEL_EXPORTER_OTLP_ENDPOINT                  the OTLP endpoint of traces, metrics and logs (none)
//	OTEL_EXPORTER_OTLP_PROTOCOL                  grpc or http (grpc)
//
// Bound folders are Google Drive (gdrive) and Microsoft 365 (msgraph)
// folders, with the user's token the engine gives. AWS credentials come
// from the standard sources: the environment, a web identity token, the
// container credentials endpoint, then the instance metadata service. On
// SIGTERM or SIGINT the gateway ends every grant and exits.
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
	"github.com/ryanaldo34/tacklr/engine/sandbox/gateway"
)

func main() {
	slog.SetDefault(slog.New(slog.NewMultiHandler(slog.NewJSONHandler(os.Stderr, nil), export.SlogHandler())))
	if err := start(); err != nil {
		slog.Error("the gateway stopped", "error", err)
		os.Exit(1)
	}
}

// start serves the gateway of the environment's configuration until
// SIGTERM or SIGINT.
func start() error {
	cfg, err := parseConfig(os.Getenv)
	if err != nil {
		return fmt.Errorf("the configuration is not valid:\n%w", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	flush, err := export.Init(ctx, export.Config{ServiceName: "tacklr-gateway"})
	if err != nil {
		return err
	}
	defer func() { _ = flush(context.WithoutCancel(ctx)) }()
	g, err := gateway.New(cfg.gateway)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", cfg.addr)
	if err != nil {
		return err
	}
	slog.InfoContext(ctx, "the gateway serves", "addr", listener.Addr().String(), "mounts", len(cfg.gateway.Mounts))
	return g.Serve(ctx, listener)
}
