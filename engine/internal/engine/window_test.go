package engine_test

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/engine"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/engine/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// planning is a plan tool of the agent host that leaves the plan of todos
// and the document ship with effect, and ends its call with out.
func planning(effect, out string, todos ...agenthost.Todo) func(registrytest.Call) {
	return func(c registrytest.Call) {
		if _, err := c.Ask("", agenthost.TypePlanSet, agenthost.PlanSet{Plan: agenthost.Plan{Todos: todos, Document: "ship"}, Effect: effect}, new(struct{})); err != nil {
			_, _ = c.End(agenthost.End{Error: agenthost.ErrorOf(err)})
			return
		}
		_, _ = c.End(agenthost.End{Output: out})
	}
}

// handingOff is an agent host whose agent support looks up with lookup
// and calls the knowledge tools (knows), and whose create_plan installs
// the plan of todos A and B, and complete_todo completes A, which hands
// off to B.
func handingOff(lookup string, k *agenthost.Knowledge) (agenthost.Manifest, registrytest.Tools) {
	tools := knows()
	tools["lookup"] = func(c registrytest.Call) { _, _ = c.End(agenthost.End{Output: lookup}) }
	tools["create_plan"] = planning(agenthost.EffectInstall, "Plan created successfully",
		agenthost.Todo{Title: "A", Status: agenthost.TodoInProgress}, agenthost.Todo{Title: "B", Status: agenthost.TodoPending})
	tools["complete_todo"] = planning(agenthost.EffectHandoff, `Todo completed successfully, now starting "B"`,
		agenthost.Todo{Title: "A", Status: agenthost.TodoCompleted}, agenthost.Todo{Title: "B", Status: agenthost.TodoInProgress})
	m := registrytest.Manifest(slices.Sorted(maps.Keys(tools))...)
	m.Knowledge = k
	return m, registrytest.Tools{Tools: tools}
}

// TestEngine_whatAStepKeepsIsSavedOnceItIsLogged: the messages a step's
// handoff replaced, which it keeps, are saved in the agent host's brain
// once its entry is logged, where the session's later search finds them.
func TestEngine_whatAStepKeepsIsSavedOnceItIsLogged(t *testing.T) {
	t.Parallel()
	// Arrange
	const token = "unique-handoff-token"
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
	m, host := handingOff(token, &agenthost.Knowledge{Store: agenthost.Backend{Kind: "memory"}, Namespace: knowledge.Namespace{{Name: "org", Value: "acme"}}})
	s := registrytest.Secrets(model)
	s.Brain = &agenthost.BrainSecrets{}
	e, _ := registered(t, engine.Config{}, m, s, host)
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
	k, brain := notes(url)
	m, host := handingOff("looked up", k)
	s := registrytest.Secrets(model)
	s.Brain = brain
	e, _ := registered(t, engine.Config{}, m, s, host)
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
