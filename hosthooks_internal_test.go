package tacklr

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/credstest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
)

// asked is what an agent host of hooks answers the host hook request e.
func asked(t *testing.T, hooks map[string]hookFunc, e agenthost.Envelope) agenthost.Envelope {
	t.Helper()
	toHost, fromEngine := io.Pipe()
	toEngine, fromHost := io.Pipe()
	served := make(chan struct{})
	go func() {
		defer close(served)
		serveHost(t.Context(), hooks, newHostStream(fromHost, toHost))
	}()
	_ = agenthost.Write(agenthost.NewWriter(fromEngine), e)
	got, err := agenthost.Read(agenthost.NewReader(toEngine))
	_ = fromEngine.Close()
	<-served
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// TestServeHost_answersEachHostHookWithWhatTheAgentHostGives: credentials
// get and refresh are the user's credential of the session tree's root,
// or the source's error, an expiry as auth_expired; scope is the
// session's knowledge scope; authorize is the decision; a request that
// does not decode, and a hook that panics, is an error.
func TestServeHost_answersEachHostHookWithWhatTheAgentHostGives(t *testing.T) {
	t.Parallel()
	crm := func() *credstest.Store {
		creds := credstest.New(credential.Credential{Name: "crm", Token: "tok"})
		creds.Renews(credential.Credential{Name: "crm", Token: "tok2"})
		return creds
	}
	down := credstest.New()
	down.Fail(errors.New("vault down"))
	b := AgentHost{
		Scope: func(_ context.Context, s ScopeRequest) (KnowledgeScope, error) {
			if s.Root == "" {
				panic("no root")
			}
			return KnowledgeScope{Namespace: Namespace{{Name: "org", Value: s.Root}}, Principals: []string{s.Agent}}, nil
		},
		Authorize: func(_ context.Context, a Authorization) (Decision, error) {
			return Decision{Allow: a.Caller.Subject == "spiffe://acme/ops" && a.Action == "prompt", Reason: "ops prompts " + a.Session}, nil
		},
	}
	for name, tc := range map[string]struct {
		creds   credential.Credentials
		request agenthost.Envelope
		typ     string
		body    string
	}{
		"credentials.get": {crm(), agenthost.New(agenthost.TypeCredentialsGet, nil, agenthost.CredentialsGet{Root: "root", Name: "crm"}),
			agenthost.TypeResult, `{"name":"crm","token":"tok"}`},
		"credentials.refresh": {crm(), agenthost.New(agenthost.TypeCredentialsRefresh, nil, agenthost.CredentialsRefresh{Root: "root", Stale: agenthost.Credential{Name: "crm", Token: "tok"}}),
			agenthost.TypeResult, `{"name":"crm","token":"tok2"}`},
		"credentials.get of a credential the user has none of": {crm(), agenthost.New(agenthost.TypeCredentialsGet, nil, agenthost.CredentialsGet{Root: "root", Name: "drive"}),
			agenthost.TypeError, `{"kind":"auth_expired","text":"credential expired"}`},
		"credentials.get of a source that is down": {down, agenthost.New(agenthost.TypeCredentialsGet, nil, agenthost.CredentialsGet{Root: "root", Name: "crm"}),
			agenthost.TypeError, `{"kind":"other","text":"vault down"}`},
		"scope": {nil, agenthost.New(agenthost.TypeScope, nil, agenthost.ScopeRequest{Session: "s1", Root: "acme", Agent: "support"}),
			agenthost.TypeResult, `{"namespace":[{"name":"org","value":"acme"}],"principals":["support"]}`},
		"scope that panics": {nil, agenthost.New(agenthost.TypeScope, nil, agenthost.ScopeRequest{Session: "s1"}),
			agenthost.TypeError, `{"kind":"failed","text":"failed: panicked: no root"}`},
		"authorize": {nil, agenthost.New(agenthost.TypeAuthorize, nil, agenthost.Authorize{Caller: agenthost.Caller{Subject: "spiffe://acme/ops"}, Action: "prompt", Session: "s1", Root: "s1"}),
			agenthost.TypeResult, `{"allow":true,"reason":"ops prompts s1"}`},
		"an authorize that does not decode": {nil, agenthost.New(agenthost.TypeAuthorize, nil, "not an authorize"),
			agenthost.TypeError, ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tc.request.ID = 1

			got := asked(t, b.hostHooks(traced(tc.creds)), tc.request)

			if got.Type != tc.typ || got.Re != 1 || tc.body != "" && string(got.Body) != tc.body {
				t.Fatalf("%s answered %s %s to %d; want %s %s to 1", name, got.Type, got.Body, got.Re, tc.typ, tc.body)
			}
		})
	}
}

// TestServeHost_aHookTheAgentHostDoesNotImplementIsAViolation: the
// manifest names the hooks an agent host implements, and a request of
// another is a protocol violation.
func TestServeHost_aHookTheAgentHostDoesNotImplementIsAViolation(t *testing.T) {
	t.Parallel()
	// Arrange
	b := AgentHost{Authorize: func(context.Context, Authorization) (Decision, error) { return Decision{}, nil }}
	hooks := b.hostHooks(nil)

	// Act
	scope := asked(t, hooks, agenthost.New(agenthost.TypeScope, nil, agenthost.ScopeRequest{Session: "s1"}))
	m, _, _, err := b.manifest(t.Context())

	// Assert
	if scope.Type != agenthost.TypeViolation || m.HostHooks != (agenthost.HostHooks{Authorize: true}) {
		t.Fatalf("scope answered %q, the manifest names %+v (%v); want a violation, and authorize alone", scope.Type, m.HostHooks, err)
	}
}
