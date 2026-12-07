package tacklr_test

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/openai/openaitest"
	"github.com/ryanaldo34/tacklr/session"
)

// planned is the harness of session id of opts and its State: a goal and
// its plan of todos, committed as the model's create_plan.
func planned(t *testing.T, id string, opts tacklr.AgentOptions, todos ...tacklr.Todo) (*tacklr.Harness, tacklr.State) {
	t.Helper()
	h := harness(t, opts, tacklr.Turn{ID: id})
	st := prompt(t, h, tacklr.State{}, "goal")
	args, _ := json.Marshal(map[string]any{"plan": "ship", "todos": todos})
	st, _ = commit(t, h, st, tacklr.CommitIn{Round: round(t, h.ToolRunner, st, call("plan", "create_plan", string(args)))})
	return h, st
}

func titles(todos []tacklr.Todo) []string {
	var out []string
	for _, td := range todos {
		out = append(out, td.Title)
	}
	return out
}

// TestCreatePlan_installsThePlanAfterTheGoalAndStartsTheFirstOpenTodo:
// create_plan installs the plan document after the goal, starts the first
// open todo (leaving the rest pending) and streams the todos.
func TestCreatePlan_installsThePlanAfterTheGoalAndStartsTheFirstOpenTodo(t *testing.T) {
	t.Parallel()
	model, _ := scripted(t)
	h := harness(t, tacklr.AgentOptions{Model: model, MaxWindowSize: 8192}, tacklr.Turn{ID: "create"})
	st := prompt(t, h, tacklr.State{}, "goal")
	out := newStream(t)
	r := round(t, h.ToolRunner, st, call("p2", "create_plan", `{"plan":"CoS: ship it","todos":[{"title":"done","status":"completed"},{"title":"next"},{"title":"later"}]}`))

	st, _, err := h.Commit(t.Context(), st, tacklr.CommitIn{Round: r}, out.out)

	window, todos := st.Window, st.Todos
	var statuses []tacklr.TodoStatus
	for _, td := range todos {
		statuses = append(statuses, td.Status)
	}
	if err != nil || text(r.Calls[0].Out) != "Plan created successfully" || len(window) != 2 || !isPlan(window[1]) || !strings.HasSuffix(window[1].Content, "CoS: ship it") ||
		!slices.Equal(statuses, []tacklr.TodoStatus{tacklr.TodoStatusCompleted, tacklr.TodoStatusInProgress, tacklr.TodoStatusPending}) {
		t.Fatalf("create = %v %q, window %q, todos %+v; want the plan after the goal and the first open todo started", err, text(r.Calls[0].Out), contents(window), todos)
	}
	var streamed []tacklr.Todo
	for _, ev := range out.events() {
		if ev.Type == session.EventPlanUpdate {
			_ = json.Unmarshal(ev.Data, &streamed)
		}
	}
	if !slices.Equal(streamed, todos) {
		t.Fatalf("plan update = %+v, want the committed todos", streamed)
	}
}

// TestCreatePlan_unlocksWriteToolsAndThePlanList: before a plan, write
// tools are locked and list_plan has nothing to list; after it, both run,
// and a second create_plan is the model's to correct.
func TestCreatePlan_unlocksWriteToolsAndThePlanList(t *testing.T) {
	t.Parallel()
	model, _ := scripted(t)
	mutate := tacklr.NewTool(tacklr.ToolConfig{Name: "mutate", Access: tacklr.ToolWriteAccess, Handler: func(context.Context) (string, error) { return "mutated", nil }})
	h := harness(t, tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{mutate}}, tacklr.Turn{ID: "unlock"})
	goal := prompt(t, h, tacklr.State{}, "goal")
	locked, unlisted := result(t, h.ToolRunner, goal, call("w0", "mutate", "{}")), result(t, h.ToolRunner, goal, call("l0", "list_plan", "{}"))

	st, _ := commit(t, h, goal, tacklr.CommitIn{Round: round(t, h.ToolRunner, goal, call("p", "create_plan", `{"plan":"doc","todos":[{"title":"a"}]}`))})

	if !strings.Contains(locked, "write tools are locked until create_plan") || !strings.Contains(unlisted, "no plan exists") {
		t.Fatalf("before a plan = %q, %q; want the lock and nothing to list", locked, unlisted)
	}
	again := result(t, h.ToolRunner, st, call("p2", "create_plan", `{"plan":"doc","todos":[{"title":"b"}]}`))
	if listed := result(t, h.ToolRunner, st, call("l1", "list_plan", "{}")); result(t, h.ToolRunner, st, call("w1", "mutate", "{}")) != "mutated" || !strings.HasPrefix(listed, "Active plan (1 todos):") || !strings.Contains(again, "active plan already exists") {
		t.Fatalf("after the plan: list %q, again %q; want write tools unlocked, the plan listed and a second plan refused", listed, again)
	}
}

// TestEditPlan_addsAndDeletesTodos: edit_plan inserts a todo at its order,
// pending when it has no status, and deletes another, keeping the document.
func TestEditPlan_addsAndDeletesTodos(t *testing.T) {
	t.Parallel()
	model, _ := scripted(t)
	h, st := planned(t, "edit", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192}, tacklr.Todo{Title: "a"}, tacklr.Todo{Title: "b", Status: tacklr.TodoStatusCompleted})
	edited := round(t, h.ToolRunner, st, call("e2", "edit_plan", `{"toAdd":[{"todo":{"title":"c"},"order":1}],"toDelete":["a"]}`))

	st, _, err := h.Commit(t.Context(), st, tacklr.CommitIn{Round: edited}, newStream(t).out)

	if err != nil || text(edited.Calls[0].Out) != "Plan edited successfully" || !slices.Equal(titles(st.Todos), []string{"c", "b"}) || st.Todos[0].Status != tacklr.TodoStatusPending || st.Document != "ship" {
		t.Fatalf("edit = %v %q with todos %v, want c added pending and a deleted", err, text(edited.Calls[0].Out), st.Todos)
	}
}

// TestEditPlan_aRevisedDocumentHandsOffWithIt: an edit with a revised
// document hands off the window with the new document.
func TestEditPlan_aRevisedDocumentHandsOffWithIt(t *testing.T) {
	t.Parallel()
	model, _ := scripted(t, []openaitest.Chunk{openaitest.Text("the handoff")})
	h, st := planned(t, "revise", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192}, tacklr.Todo{Title: "a"})
	revised := round(t, h.ToolRunner, st, call("e3", "edit_plan", `{"plan":"new full plan"}`))

	st, _, err := h.Commit(t.Context(), st, tacklr.CommitIn{Round: revised}, newStream(t).out)

	if window := st.Window; err != nil || text(revised.Calls[0].Out) != "Plan edited successfully" || len(window) != 4 || !strings.HasSuffix(window[1].Content, "new full plan") || window[2].Content != "the handoff" {
		t.Fatalf("revise = %v, window %q; want a handoff with the revised plan", err, contents(window))
	}
}

// TestPlanTools_inAReplyWithOtherCallsAreTheModelsToCorrect: a plan
// tool's call in a reply with other calls comes back as a correction.
func TestPlanTools_inAReplyWithOtherCallsAreTheModelsToCorrect(t *testing.T) {
	t.Parallel()
	model, _ := scripted(t, []openaitest.Chunk{openaitest.Calls(call("c1", "complete_todo", `{"title":"a"}`), call("l1", "list_plan", "{}"))})
	h, st := planned(t, "plan-alone", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192}, tacklr.Todo{Title: "a"})

	r, _, _, err := h.Infer(t.Context(), st, newStream(t).out)

	if err != nil || !r.Calls[0].Out.Done() || !strings.Contains(text(r.Calls[0].Out), "complete_todo: cannot run in parallel with other calls") {
		t.Fatalf("round = %+v %v; want complete_todo corrected", r.Calls, err)
	}
}

// TestSetPlan_aStatusOrAnEffectItDoesNotKnowIsTheModelsToCorrect: a plan
// whose todo has a status none of pending, in_progress and completed, and
// an effect none of PlanEffect's, fail their call with a correction.
func TestSetPlan_aStatusOrAnEffectItDoesNotKnowIsTheModelsToCorrect(t *testing.T) {
	t.Parallel()
	set := func(name string, status tacklr.TodoStatus, effect tacklr.PlanEffect) *tacklr.Tool {
		return tacklr.NewTool(tacklr.ToolConfig{Name: name, Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
			return "set", cc.SetPlan(tacklr.Plan{Todos: []tacklr.Todo{{Title: "a", Status: status}}}, effect)
		}})
	}
	r := runner(t, set("status", "blocked", tacklr.PlanEffectNone), set("effect", tacklr.TodoStatusPending, tacklr.PlanEffectInstall+1))

	status, effect := result(t, r, tacklr.State{}, call("s1", "status", "{}")), result(t, r, tacklr.State{}, call("e1", "effect", "{}"))

	if !strings.Contains(status, `todo "a" has status "blocked"`) || !strings.Contains(effect, "plan effect 3 is none of none, handoff, install") {
		t.Fatalf("results %q, %q; want the status and the effect refused", status, effect)
	}
}
