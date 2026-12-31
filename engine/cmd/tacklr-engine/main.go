// Command tacklr-engine is Tacklr's engine: it runs every session on the
// Postgres ledger, takes the registration of the agent host whose agents
// and tools the sessions run, and serves the host API applications drive
// sessions with. Both listeners take only mTLS clients: agent hosts whose
// certificates TACKLR_AGENTHOST_CLIENT_CA verifies and carry a URI or DNS
// SAN TACKLR_AGENTHOST_IDS lists, and applications or gateways whose
// certificates TACKLR_HOSTAPI_CLIENT_CA verifies. Give each its own CA.
// The engine reads its certificate and the client CA bundles again at the
// first handshake after their files changed, and the NATS client
// certificate at its next connection, so rotated files take effect
// without a restart; files that change but do not load leave the last
// good ones in place, with a warning.
//
// Its configuration is the environment, and infrastructure only:
//
//	TACKLR_ADDR                      required: the process's stable address
//	TACKLR_LEDGER_DSN                required: the ledger's Postgres connection string
//	TACKLR_LEDGER_SCHEMA             the ledger's schema (tacklr)
//	TACKLR_BACKOFF                   the first wait of a failed run before it runs again (1s)
//	TACKLR_TLS_CERT, TACKLR_TLS_KEY  required: the engine's server certificate and key
//	TACKLR_AGENTHOST_ADDR            the agent host listener (:7443)
//	TACKLR_AGENTHOST_CLIENT_CA       required: the CA bundle of agent hosts
//	TACKLR_AGENTHOST_IDS             required: the comma-separated URI or DNS SANs of agent host certificates
//	TACKLR_AGENTHOST_ATTACH_TIMEOUT  how long an agent host has to attach a stream (10s)
//	TACKLR_HOSTAPI_ADDR              the host API listener (:8443)
//	TACKLR_HOSTAPI_CLIENT_CA         required: the CA bundle of host API callers
//	TACKLR_HOSTAPI_GATEWAYS          a JSON array of the subjects of gateway certificates
//	TACKLR_HOSTAPI_SUBJECT_HEADER    the header a gateway names its caller in (X-Tacklr-Subject)
//	TACKLR_HOSTAPI_CLAIMS_HEADER     the header of the caller's claims (X-Tacklr-Claims)
//	TACKLR_BUS                       the event bus and command queue: none, aws or nats (none)
//	TACKLR_QUEUE_SUBJECT_ATTRIBUTE   the attribute a queue message names its caller in (subject)
//	TACKLR_QUEUE_CLAIMS_ATTRIBUTE    the attribute of the caller's claims (claims)
//	AWS_REGION, AWS_ENDPOINT_URL     with aws: the region, and an endpoint of every service
//	TACKLR_AWS_TOPIC_ARN             with aws, required: the SNS FIFO topic of events and rejections
//	TACKLR_AWS_QUEUE_URL             with aws: the SQS FIFO queue of commands
//	TACKLR_NATS_URL                  with nats: the server
//	TACKLR_NATS_SUBJECT              with nats, required: the subject prefix of events and rejections
//	TACKLR_NATS_STREAM, _CONSUMER    with nats: the stream of commands and its pull consumer
//	NATS_USER, NATS_PASSWORD         with nats: the user, or NATS_TOKEN
//	NATS_CA, NATS_CERT, NATS_KEY     with nats: the server's CA bundle, and a client certificate
//	OTEL_EXPORTER_OTLP_ENDPOINT      the OTLP endpoint of traces, metrics and logs (none)
//	OTEL_EXPORTER_OTLP_PROTOCOL      grpc or http (grpc)
//
// AWS credentials come from the standard sources: the environment, a web
// identity token, the container credentials endpoint, then the instance
// metadata service. At its start the engine takes back the sessions it
// owns; one it cannot read is logged and left for its next wake, and the
// engine exits only when the ledger cannot list them. On SIGTERM or
// SIGINT the engine stops its sessions, which run again from their logs
// at its next start, and exits.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ryanaldo34/tacklr/engine/internal/engine"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/bus"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/bus/aws"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/bus/nats"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/hostapi"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger/postgres"
	"github.com/ryanaldo34/tacklr/engine/internal/telemetry/export"
)

// pingTimeout is how long an agent host's connection may go without a
// frame before the engine sends an HTTP/2 PING, and how long it then waits
// for the answer before it treats the connection as lost.
const pingTimeout = 15 * time.Second

// shutdownTimeout bounds how long the engine waits for its sessions to
// stop.
const shutdownTimeout = 10 * time.Second

func main() {
	slog.SetDefault(slog.New(slog.NewMultiHandler(slog.NewJSONHandler(os.Stderr, nil), export.SlogHandler())))
	if err := start(); err != nil {
		slog.Error("the engine stopped", "error", err)
		os.Exit(1)
	}
}

// start runs the engine of the environment's configuration until SIGTERM
// or SIGINT.
func start() error {
	cfg, err := parseConfig(os.Getenv)
	if err != nil {
		return fmt.Errorf("the configuration is not valid:\n%w", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	return run(ctx, cfg)
}

// run serves the engine of cfg until ctx ends, then stops it and returns
// nil; it returns the error of a step of its start that failed, or of a
// listener that failed.
func run(ctx context.Context, cfg config) error {
	flush, err := export.Init(ctx, export.Config{ServiceName: "tacklr-engine"})
	if err != nil {
		return err
	}
	defer func() { _ = flush(context.WithoutCancel(ctx)) }()

	postgres.Configure(cfg.ledger)
	pool, err := pgxpool.NewWithConfig(ctx, cfg.ledger)
	if err != nil {
		return err
	}
	defer pool.Close()
	ledger := postgres.New(pool, postgres.Options{Schema: cfg.schema})
	if err := ledger.Setup(ctx); err != nil {
		return err
	}

	var events bus.Publisher
	var queue bus.Queue
	switch cfg.bus {
	case "aws":
		events = aws.NewTopic(cfg.aws, nil)
		if cfg.aws.QueueURL != "" {
			queue = aws.NewQueue(cfg.aws, nil)
		}
	case "nats":
		topic := nats.NewTopic(cfg.nats)
		defer func() { _ = topic.Close() }()
		events = topic
		if cfg.nats.Stream != "" {
			q := nats.NewQueue(cfg.nats)
			defer func() { _ = q.Close() }()
			queue = q
		}
	}

	reg := registry.New(registry.Config{AttachTimeout: cfg.attach, AgentHosts: cfg.agentHosts})
	e := engine.New(engine.Config{Ledger: ledger, Registry: reg, Addr: cfg.addr, Backoff: cfg.backoff, Bus: events})
	api := hostapi.New(hostapi.Config{
		Engine: e, TLS: cfg.hostAPITLS, Gateways: cfg.gateways, SubjectHeader: cfg.subjectHeader, ClaimsHeader: cfg.claimsHeader,
		Queue: queue, SubjectAttribute: cfg.subjectAttribute, ClaimsAttribute: cfg.claimsAttribute, Backoff: cfg.backoff,
	})
	agentHosts, err := net.Listen("tcp", cfg.agentHostAddr)
	if err != nil {
		return err
	}
	apps, err := net.Listen("tcp", cfg.hostAPIAddr)
	if err != nil {
		_ = agentHosts.Close()
		return err
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	link := &http.Server{
		Handler: reg, TLSConfig: cfg.agentHostTLS, Protocols: protocols, ReadHeaderTimeout: 10 * time.Second,
		HTTP2: &http.HTTP2Config{SendPingTimeout: pingTimeout, PingTimeout: pingTimeout},
	}

	serving, fail := context.WithCancelCause(ctx)
	defer fail(nil)
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := link.ServeTLS(agentHosts, "", ""); !errors.Is(err, http.ErrServerClosed) {
			fail(fmt.Errorf("the agent host listener: %w", err))
		}
	})
	wg.Go(func() {
		if err := api.Serve(serving, apps); serving.Err() == nil {
			fail(fmt.Errorf("the host API listener: %w", err))
		}
	})
	if queue != nil {
		wg.Go(func() { _ = api.Consume(serving) })
	}
	if err := e.Recover(serving); err != nil {
		fail(fmt.Errorf("list the sessions the engine owns: %w", err))
	} else {
		slog.InfoContext(ctx, "the engine serves", "addr", cfg.addr, "agent_hosts", agentHosts.Addr().String(), "host_api", apps.Addr().String(), "bus", cfg.bus)
	}

	<-serving.Done()
	stopping, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	shutdownErr := e.Shutdown(stopping)
	_ = link.Close()
	wg.Wait()
	if ctx.Err() != nil {
		slog.InfoContext(stopping, "the engine stopped", "addr", cfg.addr)
		return shutdownErr
	}
	return errors.Join(context.Cause(serving), shutdownErr)
}
