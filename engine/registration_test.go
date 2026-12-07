package engine_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/internal/helixtest"
	"github.com/ryanaldo34/tacklr/internal/pgtest"
	"github.com/ryanaldo34/tacklr/internal/testtls"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/openai/openaitest"
	"github.com/ryanaldo34/tacklr/session"
)

// embeddings is an OpenAI-compatible embeddings API whose vectors have 4
// values, and the count of the requests it served.
func embeddings(t *testing.T) (string, *atomic.Int32) {
	t.Helper()
	var served atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		served.Add(1)
		var req struct {
			Input []string `json:"input"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		data := make([]map[string]any, len(req.Input))
		for i, text := range req.Input {
			data[i] = map[string]any{"embedding": []float32{float32(len(text)), 1, 0, 0}}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	t.Cleanup(srv.Close)
	return srv.URL, &served
}

// librarian is a provider whose model saves the note a prompt "save X"
// names, searches for the text a prompt "find X" names, and answers
// "done" once the call ended.
func librarian(t *testing.T) string {
	t.Helper()
	return openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		last := openaitest.LastMessage(msgs)
		id := fmt.Sprintf("c%d", len(msgs))
		switch verb, arg, _ := strings.Cut(last.Content, " "); {
		case last.Role == message.RoleTool:
			return openaitest.Text("done")
		case verb == "save":
			return openaitest.Calls(openaitest.Call(id, "save", fmt.Sprintf(`{"kind":"note","title":%q,"content":%q}`, arg, arg+" launch")))
		case verb == "find":
			return openaitest.Calls(openaitest.Call(id, "search", fmt.Sprintf(`{"query":%q}`, arg)))
		}
		return openaitest.Text("hi")
	})
}

// librarians is an agent host's agents: support, which saves without a
// plan.
var librarians = []tacklr.HostedAgent{{Name: "support", Default: true, Model: "main", BuiltinsDisabled: []string{"plan"}}}

// notes is knowledge of notes in a memory store, embedded by the API at
// url.
func notes(url string) *tacklr.Knowledge {
	return &tacklr.Knowledge{
		Store:     tacklr.KnowledgeBackend{Kind: "memory"},
		Embedder:  &tacklr.KnowledgeEmbedder{Model: "embed", Dimensions: 4, Endpoint: url, APIKey: "sk-embed"},
		Namespace: brain.Namespace{{Name: "org", Value: "acme"}},
		Kinds:     brain.KindCatalog{"note": {Kind: "note"}}, WriteKinds: []string{"note"},
	}
}

// TestEngine_anAgentHostsBrainIsBuiltFromItsSecrets: an agent host whose
// knowledge names a Postgres store, a Helix graph and an embeddings API
// gets a brain on them, from the DSNs and the key of its secrets: its
// agent saves notes, links them, finds them and follows the link.
func TestEngine_anAgentHostsBrainIsBuiltFromItsSecrets(t *testing.T) {
	t.Parallel()
	// Arrange
	url, embedded := embeddings(t)
	k := notes(url)
	k.Store = tacklr.KnowledgeBackend{Kind: "postgres", DSN: pgtest.Conn(t)}
	k.Graph = &tacklr.KnowledgeBackend{Kind: "helixgraph", DSN: helixtest.Start(t)}
	k.Relations = []brain.RelationSpec{{Relation: "about", From: []string{"note"}, To: []string{"note"}}}
	m := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		results := openaitest.ToolResults(msgs)
		switch len(results) {
		case 0:
			return openaitest.Calls(
				openaitest.Call("s1", "save", `{"kind":"note","title":"Alpha","content":"alpha launch"}`),
				openaitest.Call("s2", "save", `{"kind":"note","title":"Bravo","content":"bravo launch"}`))
		case 2:
			return openaitest.Calls(openaitest.Call("l1", "link", fmt.Sprintf(`{"from":%q,"to":%q,"relation":"about"}`, idOf(t, results[0]), idOf(t, results[1]))))
		case 3:
			return openaitest.Calls(
				openaitest.Call("q1", "search", `{"query":"alpha launch"}`),
				openaitest.Call("r1", "related", fmt.Sprintf(`{"ref":%q}`, idOf(t, results[0]))))
		}
		return openaitest.Text("done")
	})
	e, _ := hosted(t, m, tacklr.AgentHost{Agents: librarians, Knowledge: k})
	id := create(t, e, engine.CreateSession{})

	// Act
	got := results(prompt(t, e, id, "go"))

	// Assert
	all := strings.Join(got, "\n")
	if len(got) != 5 || !strings.Contains(all, `"linked": true`) || !strings.Contains(all, `"type": "about"`) || !strings.Contains(all, `"score"`) || embedded.Load() == 0 {
		t.Fatalf("results %q, %d embeddings; want Alpha found and Bravo related, embedded by the API", got, embedded.Load())
	}
}

// TestEngine_aReRegistrationKeepsTheBrainItsConfigSharesAndReplacesOneItChanges:
// an agent host that registers again with the same knowledge config finds
// what its sessions saved in the brain they used; one whose embeddings
// API changed gets a new brain, which embeds with the new API.
func TestEngine_aReRegistrationKeepsTheBrainItsConfigSharesAndReplacesOneItChanges(t *testing.T) {
	t.Parallel()
	// Arrange
	first, _ := embeddings(t)
	second, served := embeddings(t)
	provider := librarian(t)
	l := link(t)
	l.serve(t, provider, tacklr.AgentHost{Agents: librarians, Knowledge: notes(first)})
	e := start(t, engine.Config{Ledger: memory.New(), Registry: l.registry, Addr: "proc"})
	id := create(t, e, engine.CreateSession{})
	prompt(t, e, id, "save alpha")

	// Act
	l.serve(t, provider, tacklr.AgentHost{Agents: librarians, Knowledge: notes(first)})
	kept := results(prompt(t, e, id, "find alpha"))
	l.serve(t, provider, tacklr.AgentHost{Agents: librarians, Knowledge: notes(second)})
	replaced := results(prompt(t, e, id, "find alpha"))

	// Assert
	if len(kept) != 1 || !strings.Contains(kept[0], `"title": "alpha"`) {
		t.Fatalf("a search after an equal registration = %q, want the saved note", kept)
	}
	if len(replaced) != 1 || strings.Contains(replaced[0], `"title": "alpha"`) || served.Load() == 0 {
		t.Fatalf("a search after a changed registration = %q, %d embeddings; want a new brain on the new API", replaced, served.Load())
	}
}

// TestEngine_aStepWaitsForAnAgentHost: a turn prompted while no agent host
// is registered runs once one registers; a create meanwhile is refused as
// unavailable.
func TestEngine_aStepWaitsForAnAgentHost(t *testing.T) {
	t.Parallel()
	// Arrange
	provider := openaitest.ScriptedURL(t, nil)
	l := link(t)
	hangUp := l.serve(t, provider, tacklr.AgentHost{})
	e := start(t, engine.Config{Ledger: memory.New(), Registry: l.registry, Addr: "proc"})
	id := create(t, e, engine.CreateSession{})
	prompt(t, e, id, "hi")
	reg := l.registry.Active()
	hangUp()
	<-reg.Done()
	_, unavailable := e.CreateSession(t.Context(), engine.CreateSession{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(t.Context(), id, engine.Prompt{Text: "again"}); err != nil {
		t.Fatal(err)
	}

	// Act
	l.serve(t, provider, tacklr.AgentHost{})
	end := last(untilEnd(t, sub))

	// Assert
	if end.Type != session.EventComplete || !errors.Is(unavailable, engine.ErrUnavailable) {
		t.Fatalf("the turn ended %+v, a create %v; want it answered once the agent host registered, and the create refused before", end, unavailable)
	}
}

// TestEngine_aStepWhoseRegistrationCannotBeBuiltWaitsForOneThatCanAndNoSecretLeaks:
// a step of an agent host whose brain or sandbox client cannot be built
// runs again, logging which setting is wrong, until one registers whose
// can; no secret of either reaches the ledger, a log or a span.
func TestEngine_aStepWhoseRegistrationCannotBeBuiltWaitsForOneThatCanAndNoSecretLeaks(t *testing.T) {
	t.Parallel()
	ca := testtls.NewAuthority(t)
	cert, key := ca.ClientPEM(t)
	for name, c := range map[string]struct {
		secret string
		broken func(b *tacklr.AgentHost, secret string)
		want   string
	}{
		"a store it cannot reach": {"pg-secret-reach", func(b *tacklr.AgentHost, secret string) {
			b.Knowledge.Store = tacklr.KnowledgeBackend{Kind: "postgres", DSN: "postgres://tacklr:" + secret + "@127.0.0.1:1/brain?connect_timeout=1"}
		}, "secrets.brain.store.dsn"},
		"a store DSN that does not parse": {"pg-secret-parse", func(b *tacklr.AgentHost, secret string) {
			b.Knowledge.Store = tacklr.KnowledgeBackend{Kind: "postgres", DSN: "postgres://tacklr:" + secret + "@127.0.0.1:port/brain"}
		}, "secrets.brain.store.dsn"},
		"a graph DSN that does not parse": {"helix-secret-parse", func(b *tacklr.AgentHost, secret string) {
			b.Knowledge.Graph = &tacklr.KnowledgeBackend{Kind: "helixgraph", DSN: "helix:" + secret}
		}, "secrets.brain.graph.dsn"},
		"a kind the brain refuses": {"sk-embed-secret-kind", func(b *tacklr.AgentHost, secret string) {
			b.Knowledge.Embedder.APIKey = secret
			b.Knowledge.Kinds = brain.KindCatalog{"note": {Fields: []brain.FieldSpec{{Name: "title", Type: "string"}}}}
		}, "knowledge.kinds"},
		"a client certificate that does not parse": {"pem-secret-key", func(b *tacklr.AgentHost, secret string) {
			b.Sandbox = &tacklr.Sandbox{Supervisors: []tacklr.SandboxSupervisor{{Address: "127.0.0.1:1", CA: ca.PEM(), Cert: cert, Key: secret}}}
		}, "secrets.sandbox.supervisors[0].cert and key"},
		"a CA that holds no certificate": {"pem-secret-ca", func(b *tacklr.AgentHost, secret string) {
			b.Sandbox = &tacklr.Sandbox{Supervisors: []tacklr.SandboxSupervisor{{Address: "127.0.0.1:1", CA: secret, Cert: cert, Key: key}}}
		}, "secrets.sandbox.supervisors[0].ca"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			const keySecret = "sk-provider-secret-6f1d"
			url, _ := embeddings(t)
			provider := librarian(t)
			host := func() tacklr.AgentHost {
				return tacklr.AgentHost{Agents: librarians, Knowledge: notes(url), Models: []tacklr.ModelProfile{
					{Name: "main", Kind: "openai", Endpoint: provider, APIKey: keySecret, Model: "gpt-4o", Window: 8192},
					{Name: "claude", Kind: "anthropic", Endpoint: "http://127.0.0.1:1", APIKey: keySecret, Model: "claude-opus-4-5", Window: 8192},
					{Name: "claude-cloud", Kind: "anthropic", APIKey: keySecret, Model: "claude-opus-4-5", Window: 8192},
					{Name: "openai-cloud", Kind: "openai", APIKey: keySecret, Model: "gpt-4o", Window: 8192},
				}}
			}
			broken := host()
			c.broken(&broken, c.secret)
			L := memory.New()
			l := link(t)
			l.serve(t, provider, broken)
			e := start(t, engine.Config{Ledger: L, Registry: l.registry, Addr: "proc"})
			id := create(t, e, engine.CreateSession{})
			sub := subscribe(t, e, id)
			if err := e.Prompt(t.Context(), id, engine.Prompt{Text: "save alpha"}); err != nil {
				t.Fatal(err)
			}
			<-logs.logged(fmt.Sprintf("session=%s reason=build", id))

			// Act
			l.serve(t, provider, host())
			end := last(untilEnd(t, sub))

			// Assert
			if end.Type != session.EventComplete || !strings.Contains(logs.String(), fmt.Sprintf("session=%s reason=build error=", id)) {
				t.Fatalf("the turn ended %+v; want it answered once a registration could be built", end)
			}
			if line := logLine(fmt.Sprintf("session=%s reason=build", id)); !strings.Contains(line, c.want) {
				t.Fatalf("the failure logged %q, want it naming %s", line, c.want)
			}
			entries, err := L.Read(t.Context(), id, 0, 1<<30)
			if err != nil {
				t.Fatal(err)
			}
			ledger, _ := json.Marshal(entries)
			var spans strings.Builder
			for _, s := range recorded.Ended() {
				fmt.Fprintln(&spans, s.Name(), s.Attributes(), s.Events(), s.Status(), s.Links())
			}
			for where, out := range map[string]string{"the ledger": string(ledger), "the log": logs.String(), "the spans": spans.String()} {
				for _, secret := range []string{c.secret, keySecret} {
					if strings.Contains(out, secret) {
						t.Errorf("%s holds the secret %q", where, secret)
					}
				}
			}
		})
	}
}

// logLine is the first line logged that holds text.
func logLine(text string) string {
	for line := range strings.Lines(logs.String()) {
		if strings.Contains(line, text) {
			return line
		}
	}
	return ""
}

// TestEngine_aSessionOfAnAgentItsAgentHostDroppedFailsItsTurnUntilOneHasIt:
// a turn of a session whose agent the active registration does not have
// fails as not found, naming the agent host; the session stays open, and
// answers again once a registration has the agent.
func TestEngine_aSessionOfAnAgentItsAgentHostDroppedFailsItsTurnUntilOneHasIt(t *testing.T) {
	t.Parallel()
	// Arrange
	provider := openaitest.ScriptedURL(t, nil)
	support := tacklr.HostedAgent{Name: "support", Default: true, Model: "main"}
	billing := tacklr.HostedAgent{Name: "billing", Model: "main"}
	with := tacklr.AgentHost{Version: "1", Agents: []tacklr.HostedAgent{support, billing}}
	without := tacklr.AgentHost{Version: "2", Agents: []tacklr.HostedAgent{support}}
	l := link(t)
	l.serve(t, provider, with)
	e := start(t, engine.Config{Ledger: memory.New(), Registry: l.registry, Addr: "proc"})
	id := create(t, e, engine.CreateSession{Agent: "billing"})

	// Act
	l.serve(t, provider, without)
	dropped := last(prompt(t, e, id, "hi"))
	l.serve(t, provider, with)
	back := last(prompt(t, e, id, "hi"))

	// Assert
	if failKind(dropped) != session.FailNotFound || !strings.Contains(dropped.Content, "agent billing is not in agent host acme 2") {
		t.Fatalf("the turn without the agent ended %+v, want it not found naming the agent host", dropped)
	}
	if back.Type != session.EventComplete {
		t.Fatalf("the turn once the agent is back ended %+v, want it answered", back)
	}
}

// TestEngine_aModelProfilesRetryIsHowItsRequestsRunAgain: a model profile
// that allows one attempt fails its turn with the provider's first
// failure, which the default would have run again.
func TestEngine_aModelProfilesRetryIsHowItsRequestsRunAgain(t *testing.T) {
	t.Parallel()
	// Arrange
	var requests atomic.Int32
	provider := openaitest.ScriptedURL(t, func([]*message.Message) openaitest.Chunk {
		if requests.Add(1) == 1 {
			return openaitest.Fail(http.StatusBadGateway, "upstream down")
		}
		return openaitest.Text("hi")
	})
	e, _ := hosted(t, "", tacklr.AgentHost{Models: []tacklr.ModelProfile{
		{Name: "main", Kind: "openai", Endpoint: provider, APIKey: "sk-test", Model: "gpt-4o", Window: 8192, Retry: &tacklr.Retry{Attempts: 1}},
	}})
	id := create(t, e, engine.CreateSession{})

	// Act
	end := last(prompt(t, e, id, "go"))

	// Assert
	if end.Type != session.EventError || !strings.Contains(end.Content, "upstream down") || requests.Load() != 1 {
		t.Fatalf("the turn ended %+v after %d requests; want it failed with the first failure", end, requests.Load())
	}
}

// TestEngine_aModelProfilesSettingsReachItsProvidersRequests: the
// reasoning level of a model profile is in each request to its provider.
func TestEngine_aModelProfilesSettingsReachItsProvidersRequests(t *testing.T) {
	t.Parallel()
	// Arrange
	upstream := openaitest.ScriptedURL(t, func([]*message.Message) openaitest.Chunk { return openaitest.Text("hi") })
	var mu sync.Mutex
	var sent []string
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.HasSuffix(r.URL.Path, "/responses") {
			mu.Lock()
			sent = append(sent, string(body))
			mu.Unlock()
		}
		resp, err := http.Post(upstream+r.URL.Path, r.Header.Get("Content-Type"), bytes.NewReader(body))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	t.Cleanup(provider.Close)
	e, _ := hosted(t, "", tacklr.AgentHost{Models: []tacklr.ModelProfile{
		{Name: "main", Kind: "openai", Endpoint: provider.URL, APIKey: "sk-test", Model: "gpt-5", Window: 8192, ReasoningLevel: "high"},
	}})
	id := create(t, e, engine.CreateSession{})

	// Act
	end := last(prompt(t, e, id, "go"))

	// Assert
	mu.Lock()
	defer mu.Unlock()
	if end.Type != session.EventComplete || len(sent) != 1 || !strings.Contains(sent[0], `"reasoning":{"effort":"high","summary":"auto"}`) {
		t.Fatalf("the turn ended %+v after requests %q; want its request to reason at high effort", end, sent)
	}
}

// TestEngine_aBuildThatHangsEndsOnceANewerRegistrationReplacesIts: a step
// whose agent host's graph never answers gives up on it once a newer
// registration replaces it, and runs on the newer one.
func TestEngine_aBuildThatHangsEndsOnceANewerRegistrationReplacesIts(t *testing.T) {
	t.Parallel()
	// Arrange
	asked := make(chan struct{})
	var once sync.Once
	ended := t.Context()
	graph := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		once.Do(func() { close(asked) })
		select {
		case <-r.Context().Done():
		case <-ended.Done():
		}
	}))
	t.Cleanup(graph.Close)
	url, _ := embeddings(t)
	provider := librarian(t)
	hanging := notes(url)
	hanging.Graph = &tacklr.KnowledgeBackend{Kind: "helixgraph", DSN: graph.URL}
	l := link(t)
	l.serve(t, provider, tacklr.AgentHost{Agents: librarians, Knowledge: hanging})
	e := start(t, engine.Config{Ledger: memory.New(), Registry: l.registry, Addr: "proc"})
	id := create(t, e, engine.CreateSession{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(t.Context(), id, engine.Prompt{Text: "save alpha"}); err != nil {
		t.Fatal(err)
	}
	<-asked

	// Act
	l.serve(t, provider, tacklr.AgentHost{Agents: librarians, Knowledge: notes(url)})
	end := last(untilEnd(t, sub))

	// Assert
	if end.Type != session.EventComplete {
		t.Fatalf("the turn ended %+v, want it answered on the newer registration", end)
	}
}
