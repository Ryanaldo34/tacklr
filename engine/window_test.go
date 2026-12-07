package engine_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/internal/pgtest"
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

// TestEngine_aCloseForgetsWhatTheSessionKeptBeforeItIsTold: a close
// erases the messages the session's turns kept in the brain, under the
// scope its last turn logged, before its subscribers are told it closed
// and ended; a session closed before any turn closes too.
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
		}
		return openaitest.Text("done")
	})
	url, _ := embeddings(t)
	k := notes(url)
	k.Store = tacklr.KnowledgeBackend{Kind: "postgres", DSN: pgtest.Conn(t)}
	e, _ := hosted(t, model, tacklr.AgentHost{Tools: []*tacklr.Tool{lookup}, Knowledge: k})
	ctx := t.Context()
	kept := func(id session.ID) int {
		var n int
		if err := pgtest.Admin(t).QueryRow(ctx, `SELECT count(*) FROM tacklr.objects WHERE namespace @> jsonb_build_array(jsonb_build_object('name', 'session', 'value', $1::text))`, string(id)).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	closed := func(id session.ID) error {
		sub := subscribe(t, e, id)
		err := e.Close(ctx, id)
		until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventEnded })
		return err
	}
	worked := create(t, e, engine.CreateSession{})
	fresh := create(t, e, engine.CreateSession{})
	end := last(prompt(t, e, worked, "go"))
	before := kept(worked)

	// Act
	workedErr := closed(worked)
	freshErr := closed(fresh)

	// Assert
	if end.Type != session.EventComplete || before == 0 {
		t.Fatalf("end %+v, %d messages kept; want the turn's handoff kept in the brain", end, before)
	}
	if after := kept(worked); workedErr != nil || freshErr != nil || after != 0 {
		t.Fatalf("closes %v and %v, %d messages kept after; want both closed and the kept messages forgotten", workedErr, freshErr, after)
	}
}
