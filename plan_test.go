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
	h := newHarness(t, "create", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192})
	prompt(t, h, "goal")
	out := newStream(t)
	r := round(call("p2", "create_plan", `{"plan":"CoS: ship it","todos":[{"title":"done","status":"completed"},{"title":"next"},{"title":"later"}]}`))
	var err error
	if r.Calls[0].Out, err = h.RunCall(t.Context(), r.Calls[0].In, out.out); err != nil {
		t.Fatal(err)
	}

	err = h.Commit(t.Context(), tacklr.CommitIn{Round: r}, out.out)

	window, todos := h.st.Window, h.st.Todos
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
	h := newHarness(t, "unlock", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{mutate}})
	prompt(t, h, "goal")
	locked, unlisted := result(t, h, call("w0", "mutate", "{}")), result(t, h, call("l0", "list_plan", "{}"))

	_, err := runRound(t, h, call("p", "create_plan", `{"plan":"doc","todos":[{"title":"a"}]}`))

	if !strings.Contains(locked, "write tools are locked until create_plan") || !strings.Contains(unlisted, "no plan exists") {
		t.Fatalf("before a plan = %q, %q; want the lock and nothing to list", locked, unlisted)
	}
	again := result(t, h, call("p2", "create_plan", `{"plan":"doc","todos":[{"title":"b"}]}`))
	if listed := result(t, h, call("l1", "list_plan", "{}")); err != nil || result(t, h, call("w1", "mutate", "{}")) != "mutated" || !strings.HasPrefix(listed, "Active plan (1 todos):") || !strings.Contains(again, "active plan already exists") {
		t.Fatalf("after the plan = %v, list %q, again %q; want write tools unlocked, the plan listed and a second plan refused", err, listed, again)
	}
}

// TestEditPlan_addsAndDeletesTodos: edit_plan inserts a todo at its order
// and deletes another, keeping the document.
func TestEditPlan_addsAndDeletesTodos(t *testing.T) {
	t.Parallel()
	model, _ := scripted(t)
	h := planned(t, "edit", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192}, tacklr.Todo{Title: "a"}, tacklr.Todo{Title: "b", Status: tacklr.TodoStatusCompleted})

	edited, err := runRound(t, h, call("e2", "edit_plan", `{"toAdd":[{"todo":{"title":"c","status":"pending"},"order":1}],"toDelete":["a"]}`))

	if err != nil || text(edited.Calls[0].Out) != "Plan edited successfully" || !slices.Equal(titles(h.st.Todos), []string{"c", "b"}) || h.st.Document != "ship" {
		t.Fatalf("edit = %v %q with todos %v, want c added and a deleted", err, text(edited.Calls[0].Out), titles(h.st.Todos))
	}
}

// TestEditPlan_aRevisedDocumentHandsOffWithIt: an edit with a revised
// document hands off the window with the new document.
func TestEditPlan_aRevisedDocumentHandsOffWithIt(t *testing.T) {
	t.Parallel()
	model, _ := scripted(t, []openaitest.Chunk{openaitest.Text("the handoff")})
	h := planned(t, "revise", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192}, tacklr.Todo{Title: "a"})

	revised, err := runRound(t, h, call("e3", "edit_plan", `{"plan":"new full plan"}`))

	if window := h.st.Window; err != nil || text(revised.Calls[0].Out) != "Plan edited successfully" || len(window) != 4 || !strings.HasSuffix(window[1].Content, "new full plan") || window[2].Content != "the handoff" {
		t.Fatalf("revise = %v, window %q; want a handoff with the revised plan", err, contents(window))
	}
}

// TestPlanTools_inAReplyWithOtherCallsAreTheModelsToCorrect: a plan
// tool's call in a reply with other calls comes back as a correction
// without running; the other calls of the reply run.
func TestPlanTools_inAReplyWithOtherCallsAreTheModelsToCorrect(t *testing.T) {
	t.Parallel()
	model, _ := scripted(t, []openaitest.Chunk{openaitest.Calls(call("c1", "complete_todo", `{"title":"a"}`), call("l1", "list_plan", "{}"))})
	h := planned(t, "plan-alone", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192}, tacklr.Todo{Title: "a"})

	r, err := h.Infer(t.Context(), newStream(t).out)

	if err != nil || !r.Calls[0].Out.Done() || !strings.Contains(text(r.Calls[0].Out), "complete_todo: cannot run in parallel with other calls") || r.Calls[1].Out.Done() {
		t.Fatalf("round = %+v %v; want complete_todo corrected and list_plan left to run", r.Calls, err)
	}
}
