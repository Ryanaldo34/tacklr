package engine

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/model"
	"github.com/ryanaldo34/tacklr/internal/testtls"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/message"
)

// knowing is a registration whose knowledge is notes in a memory store,
// embedded by the API at url with key.
func knowing(url, key string) *registry.Registration {
	return &registry.Registration{
		Manifest: agenthost.Manifest{Knowledge: &agenthost.Knowledge{
			Store: agenthost.Backend{Kind: "memory"}, Embedder: &agenthost.Embedder{Model: "embed", Dimensions: 4},
			Namespace: knowledge.Namespace{{Name: "org", Value: "acme"}}, Kinds: knowledge.KindCatalog{"note": {Kind: "note"}},
		}},
		Secrets: agenthost.Secrets{Brain: &agenthost.BrainSecrets{Embedder: &agenthost.EmbedderSecrets{Endpoint: url, APIKey: key}}},
	}
}

// TestNeeds_aRegistrationSharesTheBrainOfAnEqualConfigAndNotOfAChangedOne:
// two registrations of the same knowledge config need the same brain, so
// a re-registration keeps what its sessions saved; one whose embeddings
// API changed needs a brain of its own.
func TestNeeds_aRegistrationSharesTheBrainOfAnEqualConfigAndNotOfAChangedOne(t *testing.T) {
	t.Parallel()
	// Arrange
	l := newLive(nil, nil)
	brainKey := func(reg *registry.Registration) string { return l.needs(reg, nil)[0].key }

	// Act
	first, again, changed := brainKey(knowing("http://embed-a", "k")), brainKey(knowing("http://embed-a", "k")), brainKey(knowing("http://embed-b", "k"))

	// Assert
	if first != again || first == changed {
		t.Fatalf("keys %q, %q, %q; want the equal config shared and the changed one apart", first, again, changed)
	}
}

// TestRegistered_whatARegistrationCannotBuildNamesItsSettingAndNoSecret:
// a brain or sandbox client a registration cannot build fails naming
// the setting that is wrong, never a secret's value.
func TestRegistered_whatARegistrationCannotBuildNamesItsSettingAndNoSecret(t *testing.T) {
	t.Parallel()
	ca := testtls.NewAuthority(t)
	cert, key := ca.ClientPEM(t)
	sandboxed := func(sup agenthost.Supervisor) *registry.Registration {
		return &registry.Registration{Manifest: agenthost.Manifest{Sandbox: true}, Secrets: agenthost.Secrets{Sandbox: &agenthost.SandboxSecrets{Supervisors: []agenthost.Supervisor{sup}}}}
	}
	cases := map[string]struct {
		secret string
		reg    func(secret string) *registry.Registration
		want   string
	}{
		"a store it cannot reach": {"pg-secret-reach", func(secret string) *registry.Registration {
			reg := knowing("http://embed", "k")
			reg.Manifest.Knowledge.Store.Kind, reg.Secrets.Brain.Store.DSN = "postgres", "postgres://tacklr:"+secret+"@127.0.0.1:1/brain?connect_timeout=1"
			return reg
		}, "secrets.brain.store.dsn"},
		"a store DSN that does not parse": {"pg-secret-parse", func(secret string) *registry.Registration {
			reg := knowing("http://embed", "k")
			reg.Manifest.Knowledge.Store.Kind, reg.Secrets.Brain.Store.DSN = "postgres", "postgres://tacklr:"+secret+"@127.0.0.1:port/brain"
			return reg
		}, "secrets.brain.store.dsn"},
		"a graph DSN that does not parse": {"helix-secret-parse", func(secret string) *registry.Registration {
			reg := knowing("http://embed", "k")
			reg.Manifest.Knowledge.Graph, reg.Secrets.Brain.Graph = &agenthost.Backend{Kind: "helixgraph"}, &agenthost.DSN{DSN: "helix:" + secret}
			return reg
		}, "secrets.brain.graph.dsn"},
		"a kind the brain refuses": {"sk-embed-secret-kind", func(secret string) *registry.Registration {
			reg := knowing("http://embed", secret)
			reg.Manifest.Knowledge.Kinds = knowledge.KindCatalog{"note": {Fields: []knowledge.FieldSpec{{Name: "title", Type: "string"}}}}
			return reg
		}, "knowledge.kinds"},
		"a client certificate that does not parse": {"pem-secret-key", func(secret string) *registry.Registration {
			return sandboxed(agenthost.Supervisor{Address: "127.0.0.1:1", CA: ca.PEM(), Cert: cert, Key: secret})
		}, "secrets.sandbox.supervisors[0].cert and key"},
		"a CA that holds no certificate": {"pem-secret-ca", func(secret string) *registry.Registration {
			return sandboxed(agenthost.Supervisor{Address: "127.0.0.1:1", CA: secret, Cert: cert, Key: key})
		}, "secrets.sandbox.supervisors[0].ca"},
	}
	for name, c := range cases {
		// Act
		_, err := newLive(nil, nil).registered(t.Context(), c.reg(c.secret))

		// Assert
		if err == nil || !strings.Contains(err.Error(), c.want) || strings.Contains(err.Error(), c.secret) {
			t.Errorf("%s: %v; want it naming %s and not the secret", name, err, c.want)
		}
	}
}

// TestBrainOf_aMemoryGraphLinksTheRecordsOfItsRelations: knowledge on a
// memory store and a memory graph opens a brain that links records by the
// relations the knowledge names.
func TestBrainOf_aMemoryGraphLinksTheRecordsOfItsRelations(t *testing.T) {
	t.Parallel()
	// Arrange
	scope := brain.Scope{Namespace: knowledge.Namespace{{Name: "org", Value: "acme"}}}
	k := agenthost.Knowledge{
		Store: agenthost.Backend{Kind: "memory"}, Graph: &agenthost.Backend{Kind: "memory"}, Namespace: scope.Namespace,
		Kinds: knowledge.KindCatalog{"note": {Kind: "note"}}, Relations: []agenthost.Relation{{Relation: "about"}},
	}
	opened, closeBrain, err := brainOf(t.Context(), k, agenthost.BrainSecrets{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeBrain)
	mind := opened.(*brain.Engine)
	var notes [2]brain.Object
	for i, title := range []string{"Alpha", "Bravo"} {
		if notes[i], err = mind.Save(t.Context(), scope, brain.Object{Kind: "note", Title: title}); err != nil {
			t.Fatal(err)
		}
	}

	// Act
	err = mind.Link(t.Context(), scope, brain.LinkRequest{From: notes[0].ID, To: notes[1].ID, Relation: "about"})

	// Assert
	if err != nil {
		t.Fatalf("a link of Alpha about Bravo %v; want it linked", err)
	}
}

// TestBrainOf_aHelixGraphOpensOnTheHelixItsDSNNames: knowledge on a
// helixgraph graph opens a brain whose graph builds its indexes on the
// Helix at the DSN of its secrets.
func TestBrainOf_aHelixGraphOpensOnTheHelixItsDSNNames(t *testing.T) {
	t.Parallel()
	// Arrange
	var mu sync.Mutex
	var asked []string
	helix := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			QueryName string `json:"query_name"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		asked = append(asked, req.QueryName)
		mu.Unlock()
		_, _ = io.WriteString(w, "{}")
	}))
	t.Cleanup(helix.Close)
	k := agenthost.Knowledge{
		Store: agenthost.Backend{Kind: "memory"}, Graph: &agenthost.Backend{Kind: "helixgraph"},
		Namespace: knowledge.Namespace{{Name: "org", Value: "acme"}}, Kinds: knowledge.KindCatalog{"note": {Kind: "note"}},
	}

	// Act
	opened, closeBrain, err := brainOf(t.Context(), k, agenthost.BrainSecrets{Graph: &agenthost.DSN{DSN: helix.URL}})

	// Assert
	if err != nil || opened == nil {
		t.Fatalf("brain %v %v; want it opened on the Helix", opened, err)
	}
	closeBrain()
	mu.Lock()
	defer mu.Unlock()
	if !slices.Contains(asked, "brain_create_indexes") {
		t.Fatalf("the Helix was asked %q; want the graph's indexes built", asked)
	}
}

// TestModelOf_aProfilesSettingsReachItsProvidersRequests: the reasoning
// level of an openai model profile, and the effort of an anthropic one,
// are in their requests to the provider's endpoint.
func TestModelOf_aProfilesSettingsReachItsProvidersRequests(t *testing.T) {
	t.Parallel()
	// Arrange
	var mu sync.Mutex
	var sent string
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		sent = string(body)
		mu.Unlock()
		http.Error(w, "refused", http.StatusBadRequest)
	}))
	t.Cleanup(provider.Close)
	send := func(m model.Model) string {
		_, _ = m.Invoke(t.Context(), model.Request{Messages: []*message.Message{{Role: message.RoleUser, Content: "go"}}}, func(model.Delta) {})
		mu.Lock()
		defer mu.Unlock()
		return sent
	}

	// Act
	openaiSent := send(modelOf(agenthost.Model{Model: "gpt-5", Settings: agenthost.Settings{ReasoningLevel: "high"}}, agenthost.Provider{Kind: "openai", Endpoint: provider.URL, APIKey: "sk"}))
	anthropicSent := send(modelOf(agenthost.Model{Model: "claude-opus-4-5", Settings: agenthost.Settings{Effort: "high"}}, agenthost.Provider{Kind: "anthropic", Endpoint: provider.URL, APIKey: "sk"}))

	// Assert
	if !strings.Contains(openaiSent, `"reasoning":{"effort":"high","summary":"auto"}`) || !strings.Contains(anthropicSent, `"effort":"high"`) {
		t.Fatalf("the provider got %s, then %s; want each request at high effort", openaiSent, anthropicSent)
	}
}
