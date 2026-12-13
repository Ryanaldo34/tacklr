//go:build integration

package engine_test

import (
	"context"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/moby/moby/api/types/build"
	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/pgtest"
	"github.com/ryanaldo34/tacklr/internal/tlstest"
	"github.com/ryanaldo34/tacklr/session"
)

// logs keeps an engine container's log lines, and closes registered at
// the first that says an agent host registered.
type logs struct {
	mu         sync.Mutex
	lines      []string
	registered chan struct{}
	once       sync.Once
}

func (l *logs) Accept(entry testcontainers.Log) {
	line := string(entry.Content)
	l.mu.Lock()
	l.lines = append(l.lines, line)
	l.mu.Unlock()
	if strings.Contains(line, "an agent host registered") {
		l.once.Do(func() { close(l.registered) })
	}
}

func (l *logs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "")
}

// hostPort is the port of the URL raw.
func hostPort(t *testing.T, raw string) (*url.URL, int) {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatal(err)
	}
	return u, port
}

// TestEngine_theImageRunsATurnWhoseToolRunsInTheAgentHostAndStopsOnSIGTERM:
// the engine's image, built from its Dockerfile and configured by its
// environment alone, sets its ledger up in Postgres and takes the
// registration of an agent host; a session created over the host API with
// the Go Client runs a turn whose model calls the agent host's tool, and
// ends complete with the tool's result. The engine stops on SIGTERM and
// exits 0.
func TestEngine_theImageRunsATurnWhoseToolRunsInTheAgentHostAndStopsOnSIGTERM(t *testing.T) {
	// Arrange
	ctx := t.Context()
	ca, agentHosts, apps := tlstest.NewAuthority(t), tlstest.NewAuthority(t), tlstest.NewAuthority(t)
	cert, key := ca.ServerPEM(t)
	var runs atomic.Int32
	lookup := tacklr.NewTool(tacklr.ToolConfig{Name: "lookup_order", Handler: func(args struct {
		ID string `json:"id"`
	}) (string, error) {
		runs.Add(1)
		return "order " + args.ID + " shipped", nil
	}})
	_, modelPort := hostPort(t, openaitest.ScriptedURL(t, openaitest.CallThenAnswer("lookup_order", `{"id":"A7"}`)))
	dsn, pgPort := hostPort(t, pgtest.Conn(t))
	dsn.Host = testcontainers.HostInternal + ":" + strconv.Itoa(pgPort)
	out := &logs{registered: make(chan struct{})}
	ctr, err := testcontainers.Run(ctx, "",
		testcontainers.WithDockerfile(testcontainers.FromDockerfile{
			Context: "../..", Dockerfile: "cmd/tacklr-engine/Dockerfile", Repo: "tacklr-engine", Tag: "e2e", KeepImage: true,
			BuildOptionsModifier: func(o *client.ImageBuildOptions) { o.Version = build.BuilderBuildKit },
		}),
		testcontainers.WithHostPortAccess(modelPort, pgPort),
		testcontainers.WithFiles(
			testcontainers.ContainerFile{Reader: strings.NewReader(agentHosts.PEM()), ContainerFilePath: "/certs/agenthost-ca.pem", FileMode: 0o444},
			testcontainers.ContainerFile{Reader: strings.NewReader(apps.PEM()), ContainerFilePath: "/certs/app-ca.pem", FileMode: 0o444},
			testcontainers.ContainerFile{Reader: strings.NewReader(cert), ContainerFilePath: "/certs/engine.pem", FileMode: 0o444},
			testcontainers.ContainerFile{Reader: strings.NewReader(key), ContainerFilePath: "/certs/engine-key.pem", FileMode: 0o444},
		),
		testcontainers.WithEnv(map[string]string{
			"TACKLR_ADDR":                "engine-e2e",
			"TACKLR_LEDGER_DSN":          dsn.String(),
			"TACKLR_LEDGER_SCHEMA":       pgtest.Schema(t),
			"TACKLR_TLS_CERT":            "/certs/engine.pem",
			"TACKLR_TLS_KEY":             "/certs/engine-key.pem",
			"TACKLR_AGENTHOST_CLIENT_CA": "/certs/agenthost-ca.pem",
			"TACKLR_AGENTHOST_IDS":       "spiffe://tacklr.test/runtime",
			"TACKLR_HOSTAPI_CLIENT_CA":   "/certs/app-ca.pem",
		}),
		testcontainers.WithExposedPorts("7443/tcp", "8443/tcp"),
		testcontainers.WithLogConsumers(out),
		testcontainers.WithWaitStrategy(wait.ForLog("the engine serves")),
	)
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	linkPort, err := ctr.MappedPort(ctx, "7443/tcp")
	if err != nil {
		t.Fatal(err)
	}
	apiPort, err := ctr.MappedPort(ctx, "8443/tcp")
	if err != nil {
		t.Fatal(err)
	}
	hostCtx, hangUp := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() {
		served <- tacklr.Serve(hostCtx, tacklr.Link{URL: "https://127.0.0.1:" + linkPort.Port(), TLS: tlstest.NamedClientConfig(t, ca, agentHosts, "agenthost")}, tacklr.AgentHost{
			Name:   "e2e",
			Models: []tacklr.ModelProfile{{Name: "main", Kind: "openai", Endpoint: "http://" + testcontainers.HostInternal + ":" + strconv.Itoa(modelPort), APIKey: "sk-test", Model: "gpt-4o", Window: 8192}},
			Tools:  []*tacklr.Tool{lookup},
			Agents: []tacklr.HostedAgent{{Name: "support", Default: true, Model: "main", Tools: []string{"lookup_order"}, BuiltinsDisabled: []string{"plan"}}},
		})
	}()
	t.Cleanup(func() {
		hangUp()
		<-served
	})
	select {
	case <-out.registered:
	case err := <-served:
		t.Fatalf("the agent host ended with %v\n%s", err, out)
	}
	client := tacklr.NewClient("https://127.0.0.1:"+apiPort.Port(), tlstest.NamedClientConfig(t, ca, apps, "app"))
	id, err := client.Create(ctx, session.Create{ID: "e2e"})
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	socket, err := client.Subscribe(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}

	// Act
	promptErr := client.Prompt(ctx, id, session.Prompt{Number: 1, Text: "Where is order A7?"})
	var results []string
	var end session.Event
	for ev := range socket.Events() {
		if ev.Type == session.EventToolResult {
			results = append(results, ev.Content)
		}
		if ev.Type == session.EventComplete || ev.Type == session.EventError {
			end = ev
			break
		}
	}
	status, statusErr := client.Status(ctx, id)
	_ = socket.Close()
	stopErr := ctr.Stop(ctx, nil)
	state, stateErr := ctr.State(ctx)

	// Assert
	if promptErr != nil || end.Type != session.EventComplete || len(results) != 1 || results[0] != "order A7 shipped" || runs.Load() != 1 {
		t.Fatalf("prompt %v, tool results %q from %d runs, end %+v; want the agent host's one run of lookup_order and the turn complete\n%s", promptErr, results, runs.Load(), end, out)
	}
	if statusErr != nil || status.State != session.Complete || status.Result != "done: order A7 shipped" {
		t.Fatalf("status %+v %v; want complete with the tool's result", status, statusErr)
	}
	if stopErr != nil || stateErr != nil || state.Running || state.ExitCode != 0 {
		t.Fatalf("stop %v, state %+v %v; want the engine exited 0\n%s", stopErr, state, stateErr, out)
	}
}
