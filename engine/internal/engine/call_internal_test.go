package engine

import (
	"encoding/json"
	"maps"
	"reflect"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/message"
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

// answered is in with the user's answer to its ask.
func answered(in callIn, ans session.Answer) callIn {
	in.Answer = &ans
	return in
}

// asks sends each hook request on c, in order, and is the error of the
// first the engine refused.
func asks(c registrytest.Call, reqs ...hookReq) error {
	for _, r := range reqs {
		if _, err := c.Ask("", r.typ, r.body, new(json.RawMessage)); err != nil {
			return err
		}
	}
	return nil
}

// hookReq is one hook request of a call.
type hookReq struct {
	typ  string
	body any
}

// TestCallContext_aSecondAskInOneRunFailsTheCall: a call asks its user at
// most once per run; a second ask fails it, whatever the tool returns.
func TestCallContext_aSecondAskInOneRunFailsTheCall(t *testing.T) {
	t.Parallel()
	// Arrange
	r := runner(t, map[string]func(registrytest.Call){"twice": func(c registrytest.Call) {
		_ = asks(c, hookReq{agenthost.TypeAsk, agenthost.Question{Text: "First?"}}, hookReq{agenthost.TypeAsk, agenthost.Question{Text: "Second?"}})
		_, _ = c.End(agenthost.End{})
	}})

	// Act
	out := ran(t, r, state{}, callIn{Tool: call("t1", "twice", "{}")})

	// Assert
	if got := text(out); !strings.Contains(got, "asked its user twice in one run") {
		t.Fatalf("result %q; want the call failed for its second ask", got)
	}
}

// setsPlan is a tool of the agent host that leaves the plan its arguments
// give, a plan.set body, and ends its call with "planned", or with the
// engine's error.
func setsPlan(c registrytest.Call) {
	var p agenthost.PlanSet
	_ = json.Unmarshal([]byte(c.Call.Arguments), &p)
	_, err := c.Ask("", agenthost.TypePlanSet, p, new(struct{}))
	_, _ = c.End(agenthost.End{Output: "planned", Error: endErr(err)})
}

// planning is a call id of setsPlan, plan, leaving todos with the plan
// document doc and effect.
func planning(id string, effect, doc string, todos ...agenthost.Todo) message.ToolCall {
	args, _ := json.Marshal(agenthost.PlanSet{Plan: agenthost.Plan{Todos: todos, Document: doc}, Effect: effect})
	return call(id, "plan", string(args))
}

// planned is the harness of session id of a, whose agent host also has
// plan (setsPlan), and its State from st: a goal and its plan of todos,
// the document ship, installed by a call of plan.
func planned(t *testing.T, id string, a agent, st state, todos ...agenthost.Todo) (*harness, state) {
	t.Helper()
	tools := maps.Clone(a.host.Tools)
	if tools == nil {
		tools = map[string]func(registrytest.Call){}
	}
	tools["plan"] = setsPlan
	a.host.Tools = tools
	h := linked(t, a, turn{ID: id})
	st = prompt(t, h, st, "goal")
	st, _ = commit(t, h, st, commitIn{Round: roundOf(t, h, st, planning("plan", agenthost.EffectInstall, "ship", todos...))})
	return h, st
}

// TestSetPlan_aStatusOrAnEffectItDoesNotKnowIsTheModelsToCorrect: a plan
// whose todo has a status none of pending, in_progress and completed, and
// an effect none of none, handoff and install, fail their call with a
// correction.
func TestSetPlan_aStatusOrAnEffectItDoesNotKnowIsTheModelsToCorrect(t *testing.T) {
	t.Parallel()
	r := runner(t, map[string]func(registrytest.Call){"plan": setsPlan})

	status := result(t, r, state{}, planning("s1", agenthost.EffectNone, "", agenthost.Todo{Title: "a", Status: "blocked"}))
	effect := result(t, r, state{}, planning("e1", "3", "", agenthost.Todo{Title: "a", Status: agenthost.TodoPending}))

	if !strings.Contains(status, `todo "a" has status "blocked"`) || !strings.Contains(effect, `plan effect "3" is none of none, handoff, install`) {
		t.Fatalf("results %q, %q; want the status and the effect refused", status, effect)
	}
}
