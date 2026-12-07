package engine_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/openai/openaitest"
	"github.com/ryanaldo34/tacklr/session"
)

// TestEngine_whatAStepKeepsIsSavedOnceItIsLogged: the messages a step's
// handoff replaced, which it keeps, are saved in the agent's brain once
// its entry is logged, where a search of the session finds them.
func TestEngine_whatAStepKeepsIsSavedOnceItIsLogged(t *testing.T) {
	t.Parallel()
	// Arrange
	const token = "unique-handoff-token"
	knowledge, err := brain.NewEngine(brain.NewMemoryStore())
	if err != nil {
		t.Fatal(err)
	}
	ns := brain.Namespace{{Name: "org", Value: "acme"}}
	lookup := tacklr.NewTool(tacklr.ToolConfig{Name: "lookup", Handler: func(context.Context) (string, error) { return token, nil }})
	model := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		switch last := openaitest.LastMessage(msgs).Content; {
		case last == "go":
			return openaitest.Calls(openaitest.Call("p1", "create_plan", `{"plan":"ship","todos":[{"title":"A"},{"title":"B"}]}`))
		case strings.HasPrefix(last, "PROJECT PLAN"):
			return openaitest.Calls(openaitest.Call("l1", "lookup", `{}`))
		case last == token:
			return openaitest.Calls(openaitest.Call("c1", "complete_todo", `{"title":"A"}`))
		case strings.Contains(last, "produce a handoff"):
			return openaitest.Text("the handoff")
		}
		return openaitest.Text("done")
	})
	a := agent(model)
	a.Brain, a.SearchNamespace = knowledge, ns
	e, _ := hostedWith(t, engine.Config{Agent: a}, tacklr.AgentHost{Tools: []*tacklr.Tool{lookup}})
	id := create(t, e, engine.CreateSession{})

	// Act
	end := last(prompt(t, e, id, "go"))
	page, _, err := knowledge.Search(t.Context(), brain.Scope{Namespace: ns, SessionID: string(id)}, brain.SearchRequest{Query: token, Limit: 5})

	// Assert
	if end.Type != session.EventComplete || err != nil {
		t.Fatalf("end %+v, search %v; want the turn answered", end, err)
	}
	if hits := slices.Collect(page.Results.Objects()); len(hits) == 0 || hits[0].Kind != brain.KindSessionMessage {
		t.Fatalf("search the handed-off history = %+v, want its saved message", hits)
	}
}
