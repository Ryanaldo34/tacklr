package engine

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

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

// TestCommit_anInstalledPlanFollowsTheGoalAndIsStreamed: a call's plan
// installed once its round commits is the session's plan, its document
// follows the goal in the window, and its todos stream to the
// subscribers.
func TestCommit_anInstalledPlanFollowsTheGoalAndIsStreamed(t *testing.T) {
	t.Parallel()
	model, _ := scripted(t)
	h := linked(t, agent{profile: modelSpec{Model: model}, host: registrytest.Tools{Tools: map[string]func(registrytest.Call){"plan": setsPlan}}}, turn{ID: "create"})
	st := prompt(t, h, state{}, "goal")
	out := newStream(t)
	todos := []agenthost.Todo{{Title: "done", Status: agenthost.TodoCompleted}, {Title: "next", Status: agenthost.TodoInProgress}, {Title: "later", Status: agenthost.TodoPending}}
	r := roundOf(t, h, st, planning("p2", agenthost.EffectInstall, "CoS: ship it", todos...))

	st, _, err := h.commit(t.Context(), st, commitIn{Round: r}, out.out)

	if window := st.Window; err != nil || text(r.Calls[0].Out) != "planned" || len(window) != 2 || !isPlan(window[1]) || !strings.HasSuffix(window[1].Content, "CoS: ship it") || !slices.Equal(st.Todos, todos) {
		t.Fatalf("plan = %v %q, window %q, todos %+v; want the plan after the goal", err, text(r.Calls[0].Out), contents(window), st.Todos)
	}
	var streamed []agenthost.Todo
	for _, ev := range out.events() {
		if ev.Type == session.EventPlanUpdate {
			_ = json.Unmarshal(ev.Data, &streamed)
		}
	}
	if !slices.Equal(streamed, todos) {
		t.Fatalf("plan update = %+v, want the committed todos", streamed)
	}
}

// TestCommit_aPlanHandedOffRebuildsTheWindowWithItsDocument: a plan
// handed off with a revised document rebuilds the window with the new
// document and the model's handoff.
func TestCommit_aPlanHandedOffRebuildsTheWindowWithItsDocument(t *testing.T) {
	t.Parallel()
	model, _ := scripted(t, []openaitest.Chunk{openaitest.Text("the handoff")})
	h, st := planned(t, "revise", agent{profile: modelSpec{Model: model}}, state{}, agenthost.Todo{Title: "a", Status: agenthost.TodoInProgress})
	revised := roundOf(t, h, st, planning("e3", agenthost.EffectHandoff, "new full plan", st.Todos...))

	st, _, err := h.commit(t.Context(), st, commitIn{Round: revised}, newStream(t).out)

	if window := st.Window; err != nil || len(window) != 4 || !strings.HasSuffix(window[1].Content, "new full plan") || window[2].Content != "the handoff" {
		t.Fatalf("revise = %v, window %q; want a handoff with the revised plan", err, contents(window))
	}
}

// TestInfer_aToolThatRunsAloneIsTheModelsToCorrectInAReplyWithOtherCalls:
// a call of a tool that does not run in parallel, in a reply with other
// calls, comes back as a correction.
func TestInfer_aToolThatRunsAloneIsTheModelsToCorrectInAReplyWithOtherCalls(t *testing.T) {
	t.Parallel()
	model, _ := scripted(t, []openaitest.Chunk{openaitest.Calls(planning("c1", agenthost.EffectNone, "ship"), call("l1", "look", "{}"))})
	m := registrytest.Manifest("plan", "look")
	m.Tools[0].Parallel = false
	h := linked(t, agent{profile: modelSpec{Model: model}, manifest: m}, turn{ID: "plan-alone"})
	st := prompt(t, h, state{}, "go")

	r, _, _, err := h.infer(t.Context(), st, newStream(t).out)

	if err != nil || !r.Calls[0].Out.done() || !strings.Contains(text(r.Calls[0].Out), "plan: cannot run in parallel with other calls") || r.Calls[1].Out.done() {
		t.Fatalf("round = %+v %v; want plan corrected and look left to run", r.Calls, err)
	}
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
