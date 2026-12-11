package engine_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/helixtest"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/pgtest"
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

// librarians is an agent host's agents: support, which saves without a
// plan.
var librarians = []tacklr.HostedAgent{{Name: "support", Default: true, Model: "main", BuiltinsDisabled: []string{"plan"}}}

// notes is knowledge of notes in a memory store, embedded by the API at
// url.
func notes(url string) *tacklr.Knowledge {
	return &tacklr.Knowledge{
		Store:     tacklr.KnowledgeBackend{Kind: "memory"},
		Embedder:  &tacklr.KnowledgeEmbedder{Model: "embed", Dimensions: 4, Endpoint: url, APIKey: "sk-embed"},
		Namespace: knowledge.Namespace{{Name: "org", Value: "acme"}},
		Kinds:     knowledge.KindCatalog{"note": {Kind: "note"}}, WriteKinds: []string{"note"},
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
	k.Relations = []knowledge.RelationSpec{{Relation: "about", From: []string{"note"}, To: []string{"note"}}}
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
	id := create(t, e, session.Create{})

	// Act
	got := results(prompt(t, e, id, "go"))

	// Assert
	all := strings.Join(got, "\n")
	if len(got) != 5 || !strings.Contains(all, `"linked": true`) || !strings.Contains(all, `"type": "about"`) || !strings.Contains(all, `"score"`) || embedded.Load() == 0 {
		t.Fatalf("results %q, %d embeddings; want Alpha found and Bravo related, embedded by the API", got, embedded.Load())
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
	id := create(t, e, session.Create{})
	prompt(t, e, id, "hi")
	reg := l.registry.Active()
	hangUp()
	<-reg.Done()
	_, unavailable := e.CreateSession(t.Context(), session.Create{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(t.Context(), id, session.Prompt{Text: "again"}); err != nil {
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
	id := create(t, e, session.Create{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(t.Context(), id, session.Prompt{Text: "save alpha"}); err != nil {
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
