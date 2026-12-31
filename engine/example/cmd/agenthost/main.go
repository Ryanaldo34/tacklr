// Command agenthost is the agent host of the engine example: an agent,
// support, on one model profile, with two tools of its own, served to the
// engine over mTLS. The engine runs the sessions and calls back here for
// every tool call.
//
// Run the example from the module's root: make its dev certificates with
// go -C engine run ./example/cmd/certs -out example/certs, then
// MODEL_API_KEY=... docker compose -f engine/example/compose.yaml up --build
// starts Postgres, the engine and this agent host. Applications reach the
// host API at https://localhost:8443 with certs/app.pem and its key. On a
// Linux host with /dev/kvm, make -C engine supervisor-image, then compose.sandbox.yaml
// adds a sandbox supervisor and a file gateway, and the support agent runs
// scripts with run_command on a /workspace with the gateway's scratch
// mount and policies, a filesystem this agent host serves itself.
//
// Its environment:
//
//	ENGINE_URL                     the engine's agent host listener (https://engine:7443)
//	ENGINE_CA                      required: the CA bundle that verifies the engine
//	AGENT_HOST_CERT, _KEY          required: the agent host's client certificate and key
//	MODEL_PROVIDER                 anthropic or openai (anthropic)
//	MODEL_ID                       the provider's model (claude-opus-5-5)
//	MODEL_ENDPOINT                 the provider's base URL (the provider's own)
//	MODEL_API_KEY                  required: the provider's API key
//	SANDBOX_SUPERVISOR             the sandbox supervisor, host:port (none: no sandbox)
//	SANDBOX_GATEWAY                with a supervisor, required: the file gateway, host:port
//	SANDBOX_CA                     with a supervisor, required: the CA bundle of both
//	SANDBOX_CERT, _KEY             with a supervisor, required: the engine's client certificate and key of both
//	POLICIES_DIR                   the directory of the shop's policies (/policies)
package main

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

func main() {
	if err := start(); err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("the agent host stopped", "error", err)
		os.Exit(1)
	}
}

// start serves the agent host to its engine until SIGTERM or SIGINT.
func start() error {
	link, err := linkOf(os.Getenv)
	if err != nil {
		return err
	}
	profile := tacklr.ModelProfile{
		Name: "main", Kind: cmp.Or(os.Getenv("MODEL_PROVIDER"), "anthropic"), Model: cmp.Or(os.Getenv("MODEL_ID"), "claude-opus-5-5"),
		Endpoint: os.Getenv("MODEL_ENDPOINT"), APIKey: os.Getenv("MODEL_API_KEY"),
	}
	if profile.APIKey == "" {
		return errors.New("MODEL_API_KEY is required")
	}
	sandbox, err := sandboxOf(os.Getenv)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	return tacklr.Serve(ctx, link, support(profile, sandbox, cmp.Or(os.Getenv("POLICIES_DIR"), "/policies")))
}

// sandboxOf is the sandbox the environment getenv reads names, or nil when
// it names no supervisor: the supervisor and the file gateway, which the
// engine verifies with the CA bundle in SANDBOX_CA and dials with the
// client certificate in SANDBOX_CERT and SANDBOX_KEY.
func sandboxOf(getenv func(string) string) (*tacklr.Sandbox, error) {
	if getenv("SANDBOX_SUPERVISOR") == "" {
		return nil, nil
	}
	var pems [3]string
	for i, name := range []string{"SANDBOX_CA", "SANDBOX_CERT", "SANDBOX_KEY"} {
		b, err := os.ReadFile(getenv(name))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		pems[i] = string(b)
	}
	server := func(address string) tacklr.SandboxServer {
		return tacklr.SandboxServer{Address: address, CA: pems[0], Cert: pems[1], Key: pems[2]}
	}
	return &tacklr.Sandbox{Supervisor: server(getenv("SANDBOX_SUPERVISOR")), Gateway: server(getenv("SANDBOX_GATEWAY"))}, nil
}

// linkOf is the link to the engine the environment getenv reads names:
// its URL, the CA bundle that verifies it and the agent host's client
// certificate, which each handshake reads again, so a rotated certificate
// takes effect at the next connection.
func linkOf(getenv func(string) string) (tacklr.Link, error) {
	roots := x509.NewCertPool()
	ca, err := os.ReadFile(getenv("ENGINE_CA"))
	if err == nil && !roots.AppendCertsFromPEM(ca) {
		err = errors.New("the file holds no PEM certificate")
	}
	if err != nil {
		return tacklr.Link{}, fmt.Errorf("ENGINE_CA: %w", err)
	}
	certPath, keyPath := getenv("AGENT_HOST_CERT"), getenv("AGENT_HOST_KEY")
	if _, err := tls.LoadX509KeyPair(certPath, keyPath); err != nil {
		return tacklr.Link{}, fmt.Errorf("AGENT_HOST_CERT and AGENT_HOST_KEY: %w", err)
	}
	return tacklr.Link{
		URL: cmp.Or(getenv("ENGINE_URL"), "https://engine:7443"),
		TLS: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13, GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, err := tls.LoadX509KeyPair(certPath, keyPath)
			return &cert, err
		}},
	}, nil
}

// orders are the shop's orders by id: what the tools look up and refund.
var orders = map[string]string{
	"A100": "2 x espresso beans, shipped on 2026-12-01",
	"A101": "1 x grinder, waiting for stock",
}

// orderArgs names an order.
type orderArgs struct {
	ID string `json:"id" desc:"The order's id, such as A100."`
}

// refundArgs names an order to refund and why.
type refundArgs struct {
	ID     string `json:"id" desc:"The order's id."`
	Reason string `json:"reason" desc:"Why the customer wants a refund."`
}

// support is the agent host of the support agent on profile, with its
// tools: lookup_order reads an order, and refund_order refunds one, once
// however often its call runs again; and with sandbox, run_command on a
// /workspace that mounts policies, the shop's policies in the directory
// of that name, which the agent host serves itself.
func support(profile tacklr.ModelProfile, sandbox *tacklr.Sandbox, policies string) tacklr.AgentHost {
	lookup := tacklr.NewTool(tacklr.ToolConfig{
		Name:        "lookup_order",
		Description: "Look up an order of the shop by its id.",
		DisplayName: "Look up order {id}",
		Handler: func(args orderArgs) (string, error) {
			order, ok := orders[args.ID]
			if !ok {
				return "", tacklr.Correctionf(tacklr.ErrNotFound, "no order %s; ask the customer for the id on their receipt", args.ID)
			}
			return order, nil
		},
	})
	refund := tacklr.NewTool(tacklr.ToolConfig{
		Name:        "refund_order",
		Description: "Refund an order of the shop.",
		DisplayName: "Refund order {id}",
		Handler: func(args refundArgs, cc *tacklr.CallContext) (string, error) {
			if _, ok := orders[args.ID]; !ok {
				return "", tacklr.Correctionf(tacklr.ErrNotFound, "no order %s; look it up first", args.ID)
			}
			receipt, err := tacklr.SideEffect(cc, "refund", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (string, error) {
				return "refund-" + args.ID, nil
			})
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("Refunded order %s (%s): receipt %s", args.ID, args.Reason, receipt), nil
		},
	})
	return tacklr.AgentHost{
		Name:        "example-shop",
		Version:     "1",
		Models:      []tacklr.ModelProfile{profile},
		Tools:       []*tacklr.Tool{lookup, refund},
		Sandbox:     sandbox,
		Filesystems: map[string]vfs.Open{"policies": vfs.Local(policies)},
		Agents: []tacklr.HostedAgent{{
			Name: "support", Default: true, Model: profile.Name,
			Instructions: "You are the shop's support agent. Look orders up before you answer about them, and refund one only when the customer asks and the shop's policies, in /workspace/policies, allow it.",
			Tools:        []string{lookup.Name(), refund.Name()},
			Mounts:       []mount.Binding{{Provider: mount.ProviderHost, Params: map[string]string{mount.ParamName: "policies", mount.ParamFilesystem: "policies"}}},
		}},
	}
}
