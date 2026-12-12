package engine

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/session"
)

// asksUser is a tool of the agent host that asks its user the question its
// arguments give, and ends its call parked, or with the engine's error.
func asksUser(c registrytest.Call) {
	var q agenthost.Question
	_ = json.Unmarshal([]byte(c.Call.Arguments), &q)
	_, err := c.Ask("", agenthost.TypeAsk, q, new(struct{}))
	_, _ = c.End(agenthost.End{Error: endErr(err)})
}

// TestAsk_parksTheCallOnTheTrimmedQuestion: a call that asks parks on the
// question, trimmed, with its choices, by the call's id.
func TestAsk_parksTheCallOnTheTrimmedQuestion(t *testing.T) {
	t.Parallel()
	r := runner(t, map[string]func(registrytest.Call){"ask": asksUser})

	parked := ran(t, r, state{}, tc("q1", "ask", `{"text":" Which approach? ","choices":["Fast"," Careful "]}`))

	want := &session.Ask{CallID: "q1", Question: &session.QuestionAsk{Text: "Which approach?", Choices: []string{"Fast", "Careful"}}}
	if !reflect.DeepEqual(parked.Ask, want) {
		t.Fatalf("ask = %+v, want %+v", parked.Ask, want)
	}
}

// TestAsk_aBadQuestionIsTheModelsToCorrect: a question with no text, or
// with a repeated choice, is the call's result for the model to correct.
func TestAsk_aBadQuestionIsTheModelsToCorrect(t *testing.T) {
	t.Parallel()
	r := runner(t, map[string]func(registrytest.Call){"ask": asksUser})
	for args, want := range map[string]string{
		`{"text":" "}`:                      "ask: question is required",
		`{"text":"q","choices":["a"," a"]}`: `ask: choice "a" is empty or repeated`,
	} {
		out := ran(t, r, state{}, tc("q1", "ask", args))

		if out.Ask != nil || !strings.HasPrefix(text(out), want) {
			t.Errorf("ask %s = %+v, want %q", args, out, want)
		}
	}
}

// TestPlanLock_writeToolsRunOnceThePlanExists: before the agent's plan,
// a tool with write access is locked; once a plan is committed it runs.
func TestPlanLock_writeToolsRunOnceThePlanExists(t *testing.T) {
	t.Parallel()
	// Arrange
	m := registrytest.Manifest("mutate")
	m.Tools[0].Access = []string{agenthost.AccessWrite}
	m.Agents[0].PlanLock = true
	r := linked(t, agent{manifest: m, host: registrytest.Tools{Tools: map[string]func(registrytest.Call){
		"mutate": func(c registrytest.Call) { _, _ = c.End(agenthost.End{Output: "mutated"}) },
	}}}, turn{ID: "s"})

	// Act
	locked := text(ran(t, r, state{}, tc("w0", "mutate", "{}")))
	unlocked := text(ran(t, r, state{Todos: []agenthost.Todo{{Title: "a", Status: agenthost.TodoInProgress}}}, tc("w1", "mutate", "{}")))

	// Assert
	if !strings.Contains(locked, "write tools are locked until create_plan") || unlocked != "mutated" {
		t.Fatalf("before a plan %q, after %q; want the lock, then the tool run", locked, unlocked)
	}
}
