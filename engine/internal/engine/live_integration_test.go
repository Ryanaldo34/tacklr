//go:build integration

package engine_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/engine"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/engine/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/engine/internal/pgtest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// TestEngine_anAgentHostsBrainIsBuiltFromItsSecrets: an agent host whose
// knowledge names a Postgres store, a graph and an embeddings API gets a
// brain on them, from the DSN and the key of its secrets: its agent saves
// notes, links them, finds them and follows the link.
func TestEngine_anAgentHostsBrainIsBuiltFromItsSecrets(t *testing.T) {
	t.Parallel()
	// Arrange
	url, embedded := embeddings(t)
	k, brain := notes(url)
	k.Store = agenthost.Backend{Kind: "postgres"}
	brain.Store = agenthost.DSN{DSN: pgtest.Conn(t)}
	k.Graph, brain.Graph = &agenthost.Backend{Kind: "memory"}, &agenthost.DSN{}
	k.Relations = []knowledge.RelationSpec{{Relation: "about", From: []string{"note"}, To: []string{"note"}}}
	model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		results := openaitest.ToolResults(msgs)
		switch len(results) {
		case 0:
			return openaitest.Calls(
				openaitest.Call("s1", "save", `{"kind":"note","title":"Alpha","content":"alpha launch"}`),
				openaitest.Call("s2", "save", `{"kind":"note","title":"Bravo","content":"bravo launches"}`))
		case 2:
			return openaitest.Calls(openaitest.Call("l1", "link", fmt.Sprintf(`{"from":%q,"to":%q,"relation":"about"}`, idOf(t, results[0]), idOf(t, results[1]))))
		case 3:
			return openaitest.Calls(
				openaitest.Call("q1", "search", `{"query":"alpha launch"}`),
				openaitest.Call("r1", "related", fmt.Sprintf(`{"ref":%q}`, idOf(t, results[0]))))
		}
		return openaitest.Text("done")
	})
	manifest, secrets := librarians(model, k, brain)
	e, _ := registered(t, engine.Config{}, manifest, secrets, registrytest.Tools{Tools: knows()})
	id := create(t, e, session.Create{})

	// Act
	got := results(prompt(t, e, id, "go"))

	// Assert
	all := strings.Join(got, "\n")
	if len(got) != 5 || !strings.Contains(all, `"type": "about"`) || !strings.Contains(all, `"score"`) || embedded.Load() == 0 {
		t.Fatalf("results %q, %d embeddings; want Alpha found and Bravo related, embedded by the API", got, embedded.Load())
	}
}
