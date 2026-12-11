package tacklr

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/harness"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// asked is what an agent host of hooks answers the host hook request e.
func asked(t *testing.T, hooks map[string]hookFunc, e agenthost.Envelope) agenthost.Envelope {
	t.Helper()
	toHost, fromEngine := io.Pipe()
	toEngine, fromHost := io.Pipe()
	served := make(chan struct{})
	go func() {
		defer close(served)
		serveHost(t.Context(), hooks, &hostStream{send: fromHost, body: toHost})
	}()
	_ = agenthost.Write(fromEngine, e)
	got, err := agenthost.Read(toEngine)
	_ = fromEngine.Close()
	<-served
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// TestServeHost_answersTheHostHooksItImplementsAndViolatesTheRest: an
// agent host with Authorize answers authorize with its decision, and a
// request it cannot decode with an error; a request of a hook it does not
// implement is a protocol violation; its manifest names the hooks it
// implements.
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
	garbled := asked(t, hooks, agenthost.New(agenthost.TypeAuthorize, nil, "not an authorize"))

	// Assert
	var d agenthost.Decision
	if err := decided.Decode(&d); err != nil || decided.Type != agenthost.TypeResult || decided.Re != 1 || d != (agenthost.Decision{Allow: true, Reason: "ops prompts s1"}) {
		t.Fatalf("authorize answered %+v %v; want ops allowed to prompt s1", decided, err)
	}
	if garbled.Type != agenthost.TypeError {
		t.Fatalf("a garbled authorize answered %q; want an error", garbled.Type)
	}
	if scope.Type != agenthost.TypeViolation || implemented(hooks) != (agenthost.HostHooks{Authorize: true}) {
		t.Fatalf("scope answered %q, the manifest names %+v; want a violation, and authorize alone", scope.Type, implemented(hooks))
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
	h := Linked(t, AgentHost{
		Models: []ModelProfile{{Name: "main", Kind: "openai", Model: "gpt", Window: 8192, Retry: &Retry{Attempts: 1}}},
		Agents: []HostedAgent{{Name: "support", Default: true, Model: "main"}},
	}, Linking{Model: m, Turn: harness.Turn{ID: "s"}})
	st, _, err := h.Commit(t.Context(), harness.State{}, harness.CommitIn{Users: []*message.Message{{Role: message.RoleUser, Content: "go"}}}, func(session.Event) {})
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
