package tacklr

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/model"
	"github.com/ryanaldo34/tacklr/openai/openaitest"
	"github.com/ryanaldo34/tacklr/session"
)

// asked is what an agent host of hooks answers the host hook request e.
func asked(t *testing.T, hooks map[string]hookFunc, e agenthost.Envelope) agenthost.Envelope {
	t.Helper()
	host, engine := streamPipe()
	served := make(chan struct{})
	go func() {
		defer close(served)
		serveHost(t.Context(), hooks, host)
	}()
	engine.send(e)
	got, err := engine.recv()
	_ = engine.w.Close()
	<-served
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// TestServeHost_answersTheHostHooksItImplementsAndViolatesTheRest: an
// agent host with Authorize answers authorize with its decision, and a
// request of a hook it does not implement is a protocol violation; its
// manifest names the hooks it implements.
func TestServeHost_answersTheHostHooksItImplementsAndViolatesTheRest(t *testing.T) {
	t.Parallel()
	// Arrange
	b := AgentHost{Authorize: func(_ context.Context, a Authorization) (Decision, error) {
		return Decision{Allow: a.Caller.Subject == "spiffe://acme/ops" && a.Action == "prompt", Reason: "ops prompts " + a.Session}, nil
	}}
	hooks := b.hostHooks(nil)
	authorize := agenthost.New(agenthost.TypeAuthorize, nil, agenthost.Authorize{Caller: agenthost.Caller{Subject: "spiffe://acme/ops"}, Action: "prompt", Session: "s1", Root: "s1"})
	authorize.ID = 1

	// Act
	decided := asked(t, hooks, authorize)
	scope := asked(t, hooks, agenthost.New(agenthost.TypeScope, nil, agenthost.ScopeRequest{Session: "s1"}))

	// Assert
	var d agenthost.Decision
	if err := decided.Decode(&d); err != nil || decided.Type != agenthost.TypeResult || decided.Re != 1 || d != (agenthost.Decision{Allow: true, Reason: "ops prompts s1"}) {
		t.Fatalf("authorize answered %+v %v; want ops allowed to prompt s1", decided, err)
	}
	if scope.Type != agenthost.TypeViolation || implemented(hooks) != (agenthost.HostHooks{Authorize: true}) {
		t.Fatalf("scope answered %q, the manifest names %+v; want a violation, and authorize alone", scope.Type, implemented(hooks))
	}
}

// TestCredentialHook_anAgentHostWithoutItHasEveryCredentialExpired: a
// credential of an agent host with no credentials hook is expired.
func TestCredentialHook_anAgentHostWithoutItHasEveryCredentialExpired(t *testing.T) {
	t.Parallel()
	// Act
	err := credentialHook(t.Context(), &registry.Registration{}, agenthost.TypeCredentialsGet, agenthost.CredentialsGet{Root: "s1", Name: "mcp:kb"}, new(agenthost.Credential))

	// Assert
	if !errors.Is(err, credential.ErrExpired) {
		t.Fatalf("a read %v; want it expired", err)
	}
}

// registeredHost is b's registration as the engine has it, the agent
// host's models m.
func registeredHost(t *testing.T, b AgentHost, m map[string]model.Model) *Registered {
	t.Helper()
	man, s, _, err := b.manifest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return &Registered{Registration: &registry.Registration{Manifest: man, Secrets: s}, Models: m}
}

// TestHostedServers_anAgentsServersHaveTheirSecretHeadersAndRetry: the MCP
// servers an agent lists are its agent host's, with their static headers,
// which travel as the agent host's secrets, and how each one's calls run
// again.
func TestHostedServers_anAgentsServersHaveTheirSecretHeadersAndRetry(t *testing.T) {
	t.Parallel()
	// Arrange
	kb := session.MCPServer{Name: "kb", Type: session.MCPHTTP, URL: "http://kb/mcp", Headers: []session.MCPHeader{{Name: "X-Tenant", Value: "acme"}}}
	r := registeredHost(t, AgentHost{
		Name: "acme", Models: []ModelProfile{{Name: "main", Kind: "openai", Model: "gpt"}},
		MCP:    []HostedMCP{{Server: kb, Retry: &Retry{Attempts: 2}}, {Server: session.MCPServer{Name: "crm", Type: session.MCPHTTP, URL: "http://crm/mcp"}}},
		Agents: []HostedAgent{{Name: "support", Default: true, Model: "main", MCP: []string{"kb"}}},
	}, nil)

	// Act
	servers, retries := hostedServers(r.Registration, r.Manifest.Agents[0])

	// Assert
	if !reflect.DeepEqual(servers, []session.MCPServer{kb}) || len(retries) != 1 || retries["kb"].Attempts != 2 {
		t.Fatalf("servers %+v, retries %+v; want kb with its tenant header, run again twice", servers, retries)
	}
}

// TestRegistered_aModelProfilesRetryIsHowItsRequestsRunAgain: a model
// profile that allows one attempt fails its request with the provider's
// first failure, which the default would have run again.
func TestRegistered_aModelProfilesRetryIsHowItsRequestsRunAgain(t *testing.T) {
	t.Parallel()
	// Arrange
	var requests atomic.Int32
	m := openaitest.HTTPModel(t, func(_ context.Context, _ []*message.Message, _ []string, ch chan<- openaitest.Chunk) {
		requests.Add(1)
		ch <- openaitest.Fail(http.StatusBadGateway, "upstream down")
	})
	r := registeredHost(t, AgentHost{
		Name: "acme", Models: []ModelProfile{{Name: "main", Kind: "openai", Model: "gpt", Window: 8192, Retry: &Retry{Attempts: 1}}},
		Agents: []HostedAgent{{Name: "support", Default: true, Model: "main"}},
	}, map[string]model.Model{"main": m})
	h, err := r.Harness(t.Context(), Turn{ID: "s"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	st, _, err := h.Commit(t.Context(), State{}, CommitIn{Users: []*message.Message{{Role: message.RoleUser, Content: "go"}}}, func(session.Event) {})
	if err != nil {
		t.Fatal(err)
	}

	// Act
	round, _, _, err := h.Infer(t.Context(), st, func(session.Event) {})

	// Assert
	if err == nil || !strings.Contains(err.Error(), "upstream down") || requests.Load() != 1 {
		t.Fatalf("infer %+v %v after %d requests; want the first failure", round, err, requests.Load())
	}
}
