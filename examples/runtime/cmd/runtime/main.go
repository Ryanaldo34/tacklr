// Command runtime is the example's one program: the engine that runs the
// sessions, with the agent, and the HTTP API of package examples/backend
// over it. On start it takes back the sessions its address owned, from
// their logs; on SIGTERM it stops serving and waits for the steps that run.
// See README.md.
//
// Besides the variables of package stack, and the model's (stack.Model), it
// reads:
//
//	API_TOKEN     the bearer token every request must carry (required)
//	ADDR          where it listens, default :8080
//	ENGINE_ADDR   this process's address as its sessions' owner, default the host name
//	MAX_WINDOW    the context window in tokens, default the model's
//	SANDBOX_ADDR  the sandbox supervisor (host:port); gives the agent run_command (optional)
//	SANDBOX_CERT, SANDBOX_KEY, SANDBOX_CA  PEM files of this program's client certificate, its key, and the supervisor's roots (with SANDBOX_ADDR)
package main

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"syscall"
	"time"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/examples/backend"
	"github.com/ryanaldo34/tacklr/examples/runtime/agent"
	"github.com/ryanaldo34/tacklr/examples/runtime/cmd/internal/stack"
	"github.com/ryanaldo34/tacklr/sandbox"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx)
	stop()
	if err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	token := os.Getenv("API_TOKEN")
	if token == "" {
		return errors.New("API_TOKEN must be set")
	}
	opts, err := options()
	if err != nil {
		return err
	}
	host, err := os.Hostname()
	if err != nil {
		return err
	}
	st, err := stack.Open(ctx, "tacklr-runtime")
	if err != nil {
		return err
	}
	defer st.Close()
	e, err := engine.New(engine.Config{Agent: opts, Ledger: st.Ledger, Secrets: st.Secrets, Addr: cmp.Or(os.Getenv("ENGINE_ADDR"), host)})
	if err != nil {
		return err
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
		defer cancel()
		_ = e.Shutdown(stopCtx)
	}()
	if err := e.Recover(ctx); err != nil {
		log.Printf("runtime: some sessions were not taken back: %v", err)
	}
	listener, err := new(net.ListenConfig).Listen(ctx, "tcp", cmp.Or(os.Getenv("ADDR"), ":8080"))
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler:           backend.New(e, token),
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	stopped := context.AfterFunc(ctx, func() { _ = server.Shutdown(context.WithoutCancel(ctx)) })
	defer stopped()
	log.Printf("runtime: serving on %s", listener.Addr())
	if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// options is the agent on the environment's model, its window and, with a
// sandbox supervisor, run_command.
func options() (tacklr.AgentOptions, error) {
	model, err := stack.Model()
	if err != nil {
		return tacklr.AgentOptions{}, err
	}
	opts := agent.Options(model)
	if n := os.Getenv("MAX_WINDOW"); n != "" {
		size, err := strconv.ParseUint(n, 10, 0)
		if err != nil {
			return tacklr.AgentOptions{}, errors.New("MAX_WINDOW must be a number of tokens")
		}
		opts.MaxWindowSize = uint(size)
	}
	if addr := os.Getenv("SANDBOX_ADDR"); addr != "" {
		certificate, roots, err := stack.LoadTLS(os.Getenv("SANDBOX_CERT"), os.Getenv("SANDBOX_KEY"), os.Getenv("SANDBOX_CA"))
		if err != nil {
			return tacklr.AgentOptions{}, err
		}
		client := sandbox.NewClient(addr, &tls.Config{Certificates: []tls.Certificate{certificate}, RootCAs: roots, MinVersion: tls.VersionTLS13})
		opts.Tools = append(slices.Clone(opts.Tools), sandbox.RunCommand(client))
	}
	return opts, nil
}
