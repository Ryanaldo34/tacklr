package engine_test

import (
	"context"
	"fmt"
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
// handoff replaced, which it keeps, are saved in the agent host's brain
// once its entry is logged, where the session's later search finds them.
func TestEngine_whatAStepKeepsIsSavedOnceItIsLogged(t *testing.T) {
	t.Parallel()
	// Arrange
	const token = "unique-handoff-token"
	lookup := tacklr.NewTool(tacklr.ToolConfig{Name: "lookup", Handler: func(context.Context) (string, error) { return token, nil }})
	model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		switch last := openaitest.LastMessage(msgs).Content; {
		case last == "go":
			return openaitest.Calls(openaitest.Call("p1", "create_plan", `{"plan":"ship","todos":[{"title":"A"},{"title":"B"}]}`))
		case strings.HasPrefix(last, "PROJECT PLAN"):
			return openaitest.Calls(openaitest.Call("l1", "lookup", `{}`))
		case last == token:
			return openaitest.Calls(openaitest.Call("c1", "complete_todo", `{"title":"A"}`))
		case strings.Contains(last, "produce a handoff"):
			return openaitest.Text("the handoff")
		case last == "recall":
			return openaitest.Calls(openaitest.Call("s1", "search", fmt.Sprintf(`{"query":%q}`, token)))
		}
		return openaitest.Text("done")
	})
	e, _ := hosted(t, model, tacklr.AgentHost{Tools: []*tacklr.Tool{lookup}, Knowledge: &tacklr.Knowledge{
		Store: tacklr.KnowledgeBackend{Kind: "memory"}, Namespace: brain.Namespace{{Name: "org", Value: "acme"}},
	}})
	id := create(t, e, engine.CreateSession{})

	// Act
	end := last(prompt(t, e, id, "go"))
	found := results(prompt(t, e, id, "recall"))

	// Assert
	if end.Type != session.EventComplete || len(found) != 1 || !strings.Contains(found[0], token) {
		t.Fatalf("end %+v, the later search %q; want the turn answered and the handed-off history found", end, found)
	}
}
