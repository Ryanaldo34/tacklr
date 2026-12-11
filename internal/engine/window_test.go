package engine_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/message"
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
		Store: tacklr.KnowledgeBackend{Kind: "memory"}, Namespace: knowledge.Namespace{{Name: "org", Value: "acme"}},
	}})
	id := create(t, e, session.Create{})

	// Act
	end := last(prompt(t, e, id, "go"))
	found := results(prompt(t, e, id, "recall"))

	// Assert
	if end.Type != session.EventComplete || len(found) != 1 || !strings.Contains(found[0], token) {
		t.Fatalf("end %+v, the later search %q; want the turn answered and the handed-off history found", end, found)
	}
}

// TestEngine_aCloseForgetsWhatTheSessionKeptBeforeItIsTold: a close
// erases the messages the session's turns kept in the brain, under the
// scope its last turn logged, before its subscribers are told it closed
// and ended, so a session later made with its id finds none of them,
// where one made with the id of a session that was not closed finds its
// messages; a session closed before any turn closes too.
func TestEngine_aCloseForgetsWhatTheSessionKeptBeforeItIsTold(t *testing.T) {
	t.Parallel()
	// Arrange
	lookup := tacklr.NewTool(tacklr.ToolConfig{Name: "lookup", Handler: func(context.Context) (string, error) { return "looked up", nil }})
	model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		switch last := openaitest.LastMessage(msgs).Content; {
		case last == "go":
			return openaitest.Calls(openaitest.Call("p1", "create_plan", `{"plan":"ship","todos":[{"title":"A"},{"title":"B"}]}`))
		case strings.HasPrefix(last, "PROJECT PLAN"):
			return openaitest.Calls(openaitest.Call("l1", "lookup", `{}`))
		case last == "looked up":
			return openaitest.Calls(openaitest.Call("c1", "complete_todo", `{"title":"A"}`))
		case strings.Contains(last, "produce a handoff"):
			return openaitest.Text("the handoff")
		case last == "recall":
			return openaitest.Calls(openaitest.Call("s1", "search", `{"query":"looked up"}`))
		}
		return openaitest.Text("done")
	})
	url, _ := embeddings(t)
	e, _ := hosted(t, model, tacklr.AgentHost{Tools: []*tacklr.Tool{lookup}, Knowledge: notes(url)})
	ctx := t.Context()
	recalled := func(id session.ID) string {
		if err := e.Delete(ctx, id); err != nil {
			t.Fatal(err)
		}
		return strings.Join(results(prompt(t, e, create(t, e, session.Create{ID: id}), "recall")), "")
	}
	worked, kept, fresh := create(t, e, session.Create{ID: "worked"}), create(t, e, session.Create{ID: "kept"}), create(t, e, session.Create{})
	ends := []session.Event{last(prompt(t, e, worked, "go")), last(prompt(t, e, kept, "go"))}
	sub := subscribe(t, e, worked)

	// Act
	workedErr := e.Close(ctx, worked)
	until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventEnded })
	freshErr := e.Close(ctx, fresh)
	forgotten, remembered := recalled(worked), recalled(kept)

	// Assert
	if ends[0].Type != session.EventComplete || ends[1].Type != session.EventComplete || workedErr != nil || freshErr != nil {
		t.Fatalf("ends %+v, closes %v and %v; want both turns answered and both sessions closed", ends, workedErr, freshErr)
	}
	if strings.Contains(forgotten, "looked up") || !strings.Contains(remembered, "looked up") {
		t.Fatalf("the closed session's id recalls %q, the open one's %q; want only the open one's kept messages found", forgotten, remembered)
	}
}
