package engine_test

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// idOf is the id of the record a save result holds.
func idOf(t *testing.T, result string) string {
	var saved struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal([]byte(result), &saved); err != nil || saved.ID == "" {
		t.Errorf("save result %q holds no record: %v", result, err)
	}
	return saved.ID
}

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

// registered is an engine of cfg, over a memory ledger unless cfg has
// one, at proc unless cfg has an address, whose registry the test's
// agent host registered m with, with secrets s, serving the streams the
// engine opens with host.
func registered(t *testing.T, cfg engine.Config, m agenthost.Manifest, s agenthost.Secrets, host registrytest.Tools) *engine.Engine {
	t.Helper()
	reg := registry.New(registry.Config{})
	if _, err := registrytest.Register(t, reg, m, s, host.Serve); err != nil {
		t.Fatal(err)
	}
	if cfg.Ledger == nil {
		cfg.Ledger = memory.New()
	}
	cfg.Addr, cfg.Registry = cmp.Or(cfg.Addr, "proc"), reg
	return start(t, cfg)
}

// notes is knowledge of notes in a memory store, embedded by the API at
// url, and the brain secrets that name the API.
func notes(url string) (*agenthost.Knowledge, *agenthost.BrainSecrets) {
	k := &agenthost.Knowledge{
		Store:     agenthost.Backend{Kind: "memory"},
		Embedder:  &agenthost.Embedder{Model: "embed", Dimensions: 4},
		Namespace: knowledge.Namespace{{Name: "org", Value: "acme"}},
		Kinds:     knowledge.KindCatalog{"note": {Kind: "note"}}, WriteKinds: []string{"note"},
	}
	return k, &agenthost.BrainSecrets{Embedder: &agenthost.EmbedderSecrets{Endpoint: url, APIKey: "sk-embed"}}
}

// librarians is a manifest whose agent support calls the knowledge tools
// (knows), over k, and its secrets, its brain's brain, on the provider at
// the URL provider.
func librarians(provider string, k *agenthost.Knowledge, brain *agenthost.BrainSecrets) (agenthost.Manifest, agenthost.Secrets) {
	m := registrytest.Manifest(slices.Sorted(maps.Keys(knows()))...)
	m.Knowledge = k
	s := registrytest.Secrets(provider)
	s.Brain = brain
	return m, s
}

// knows are the agent host's knowledge tools: each sends its knowledge
// hook with the call's arguments, and ends its call with the hook's
// result, as indented JSON; save sends the record its arguments describe,
// and ends with the record it saved.
func knows() map[string]func(registrytest.Call) {
	return map[string]func(registrytest.Call){
		"save": asks(agenthost.TypeKnowledgeSave, func(args []byte) any {
			var a struct {
				Namespace            knowledge.Namespace
				Kind, Title, Content string
			}
			_ = json.Unmarshal(args, &a)
			return agenthost.Save{Namespace: a.Namespace, Object: agenthost.Object{Kind: a.Kind, Title: a.Title, Content: a.Content}}
		}, func(s agenthost.Saved) any { return s.Object }),
		"search":  asks(agenthost.TypeKnowledgeSearch, decoded[agenthost.Search], func(p agenthost.Page) any { return p.Page }),
		"related": asks(agenthost.TypeKnowledgeRelated, decoded[agenthost.Related], func(p agenthost.Page) any { return p.Page }),
		"open":    asks(agenthost.TypeKnowledgeOpen, decoded[agenthost.Ref], func(o agenthost.Opened) any { return o.Opened }),
		"link":    asks(agenthost.TypeKnowledgeLink, decoded[agenthost.Link], func(l agenthost.Linked) any { return l }),
	}
}

// asks is a tool of the agent host that sends the hook typ with the body
// of its call's arguments, and ends its call with out of the hook's
// result, as indented JSON, or with the hook's error.
func asks[R any](typ string, body func(args []byte) any, out func(R) any) func(registrytest.Call) {
	return func(c registrytest.Call) {
		var got R
		if _, err := c.Ask("", typ, body([]byte(c.Call.Arguments)), &got); err != nil {
			_, _ = c.End(agenthost.End{Error: agenthost.ErrorOf(err)})
			return
		}
		raw, _ := json.MarshalIndent(out(got), "", "  ")
		_, _ = c.End(agenthost.End{Output: string(raw)})
	}
}

// decoded is the B the call's arguments args hold.
func decoded[B any](args []byte) any {
	var b B
	_ = json.Unmarshal(args, &b)
	return b
}

// TestEngine_aStepWaitsForAnAgentHost: a turn prompted while no agent host
// is registered runs once one registers; a create meanwhile is refused as
// unavailable.
func TestEngine_aStepWaitsForAnAgentHost(t *testing.T) {
	t.Parallel()
	// Arrange
	provider := openaitest.ScriptedURL(t, nil)
	reg := registry.New(registry.Config{})
	register := func() *registrytest.Host {
		host, err := registrytest.Register(t, reg, registrytest.Manifest(), registrytest.Secrets(provider), registrytest.Tools{}.Serve)
		if err != nil {
			t.Fatal(err)
		}
		return host
	}
	host := register()
	e := start(t, engine.Config{Ledger: memory.New(), Registry: reg, Addr: "proc"})
	id := create(t, e, session.Create{})
	prompt(t, e, id, "hi")
	active := reg.Active()
	host.HangUp()
	<-active.Done()
	_, unavailable := e.CreateSession(t.Context(), session.Create{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(t.Context(), id, session.Prompt{Text: "again"}); err != nil {
		t.Fatal(err)
	}

	// Act
	register()
	end := last(untilEnd(t, sub))

	// Assert
	if end.Type != session.EventComplete || !errors.Is(unavailable, engine.ErrUnavailable) {
		t.Fatalf("the turn ended %+v, a create %v; want it answered once the agent host registered, and the create refused before", end, unavailable)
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
	host := registrytest.Tools{Tools: knows()}
	hanging, hangingBrain := notes(url)
	hanging.Graph = &agenthost.Backend{Kind: "helixgraph"}
	hangingBrain.Graph = &agenthost.DSN{DSN: graph.URL}
	reg := registry.New(registry.Config{})
	m, s := librarians(provider, hanging, hangingBrain)
	if _, err := registrytest.Register(t, reg, m, s, host.Serve); err != nil {
		t.Fatal(err)
	}
	e := start(t, engine.Config{Ledger: memory.New(), Registry: reg, Addr: "proc"})
	id := create(t, e, session.Create{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(t.Context(), id, session.Prompt{Text: "save alpha"}); err != nil {
		t.Fatal(err)
	}
	<-asked
	k, brain := notes(url)
	m, s = librarians(provider, k, brain)

	// Act
	_, registerErr := registrytest.Register(t, reg, m, s, host.Serve)
	end := last(untilEnd(t, sub))

	// Assert
	if registerErr != nil || end.Type != session.EventComplete {
		t.Fatalf("the newer registration %v, the turn ended %+v; want it answered on the newer registration", registerErr, end)
	}
}
