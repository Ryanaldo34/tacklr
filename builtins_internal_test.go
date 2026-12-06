package tacklr

import (
	"reflect"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// ask is the outcome of an ask_user call with args, answered by answer.
func ask(t *testing.T, args string, answer *session.Answer) CallOut {
	t.Helper()
	r := NewToolRunner(Turn{ID: "s"}, "", []*Tool{askUserTool()})
	out, _, err := r.RunCall(t.Context(), State{}, nil, CallIn{Tool: message.ToolCall{ID: "q1", Name: "ask_user", Arguments: args}, Answer: answer}, Effects{}, func(session.Event) {})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// TestAskUser_parksTheCallOnTheQuestion: ask_user parks its call on the
// question, trimmed, with its choices, by the call's id.
func TestAskUser_parksTheCallOnTheQuestion(t *testing.T) {
	t.Parallel()

	parked := ask(t, `{"question":" Which approach? ","choices":["Fast"," Careful "]}`, nil)

	want := &session.Ask{CallID: "q1", Question: &session.QuestionAsk{Text: "Which approach?", Choices: []string{"Fast", "Careful"}}}
	if !reflect.DeepEqual(parked.Ask, want) {
		t.Fatalf("ask = %+v, want %+v", parked.Ask, want)
	}
}

// TestAskUser_aBadQuestionIsTheModelsToCorrect: a question ask_user
// cannot ask is the call's result for the model to correct.
func TestAskUser_aBadQuestionIsTheModelsToCorrect(t *testing.T) {
	t.Parallel()
	for args, want := range map[string]string{
		`{"question":" "}`:                        "ask_user: question is required",
		`{"question":"q","choices":["a"," a"]}`:   `ask_user: choice "a" is empty or repeated`,
		`{"question":"q","choices":["a",""]}`:     `ask_user: choice "" is empty or repeated`,
		`{"question":"q","choices":"not a list"}`: "ask_user: the arguments do not fit the tool's schema",
	} {
		t.Run(want, func(t *testing.T) {
			t.Parallel()

			out := ask(t, args, nil)

			if out.Result == nil || !strings.HasPrefix(out.Result.Content, want) {
				t.Fatalf("ask = %+v, want %q", out, want)
			}
		})
	}
}

// TestAskUser_theAnswerIsTheCallsResult: the user's choice, or their own
// text, is the call's result.
func TestAskUser_theAnswerIsTheCallsResult(t *testing.T) {
	t.Parallel()
	for want, ans := range map[string]session.Answer{
		`The user chose "Careful"`:         {Choice: new(1)},
		"The user answered: neither, ship": {Text: "neither, ship"},
	} {
		t.Run(want, func(t *testing.T) {
			t.Parallel()

			chosen := ask(t, `{"question":"Which?","choices":["Fast","Careful"]}`, &ans)

			if chosen.Result == nil || chosen.Result.Content != want {
				t.Fatalf("answered = %+v, want %q", chosen, want)
			}
		})
	}
}

// TestCreatePlanChange_refusesAPlanItCannotInstall: a plan with no
// document, with no todos, or over an active plan names what is wrong.
func TestCreatePlanChange_refusesAPlanItCannotInstall(t *testing.T) {
	t.Parallel()
	for want, tc := range map[string]struct {
		existing []Todo
		args     createTodosArgs
	}{
		"plan document text is required": {nil, createTodosArgs{Plan: "  ", Todos: []Todo{{Title: "a"}}}},
		"at least one todo":              {nil, createTodosArgs{Plan: "valid"}},
		"active plan already exists":     {[]Todo{{Title: "a"}}, createTodosArgs{Plan: "valid", Todos: []Todo{{Title: "b"}}}},
	} {
		t.Run(want, func(t *testing.T) {
			t.Parallel()

			_, _, _, _, err := createPlanChange(tc.args)(tc.existing, "")

			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("create = %v, want %q", err, want)
			}
		})
	}
}

// TestEditPlanChange_refusesAnEditThatDoesNotApply: an edit with no plan,
// an unchanged document, an order out of bounds, a title not in the plan,
// or a completed todo to delete names what is wrong.
func TestEditPlanChange_refusesAnEditThatDoesNotApply(t *testing.T) {
	t.Parallel()
	plan := []Todo{{Title: "a"}, {Title: "b", Status: TodoStatusCompleted}}
	for want, tc := range map[string]struct {
		plan []Todo
		args editTodosArgs
	}{
		"no plan exists":                    {nil, editTodosArgs{ToDelete: []string{"a"}}},
		"plan document is unchanged":        {plan, editTodosArgs{Plan: " doc "}},
		"order 3 is out of bounds":          {plan, editTodosArgs{ToAdd: []todoEdit{{Todo: Todo{Title: "x"}, Order: 3}}}},
		`todo "x" not found`:                {plan, editTodosArgs{ToDelete: []string{"x"}}},
		`cannot delete completed todo: "b"`: {plan, editTodosArgs{ToDelete: []string{"a", "b"}}},
	} {
		t.Run(want, func(t *testing.T) {
			t.Parallel()

			_, _, _, _, err := editPlanChange(tc.args)(append([]Todo(nil), tc.plan...), "doc")

			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("edit = %v, want %q", err, want)
			}
		})
	}
}

// TestCompleteTodoChange_refusesATodoItCannotComplete: a completion with
// no plan, of a title not in it, or of a completed todo names what is
// wrong.
func TestCompleteTodoChange_refusesATodoItCannotComplete(t *testing.T) {
	t.Parallel()
	plan := []Todo{{Title: "A"}, {Title: "B", Status: TodoStatusCompleted}}
	for want, tc := range map[string]struct {
		plan  []Todo
		title string
	}{
		"no plan exists":                {nil, "A"},
		`todo "Z" not found`:            {plan, "Z"},
		`todo "B" is already completed`: {plan, "B"},
	} {
		t.Run(want, func(t *testing.T) {
			t.Parallel()

			_, _, _, _, err := completeTodoChange(completeTodoArgs{Title: tc.title})(append([]Todo(nil), tc.plan...), "doc")

			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("complete = %v, want %q", err, want)
			}
		})
	}
}

// TestFormatPlan_listsEachTodoWithItsStatusAndDescription: list_plan
// numbers the todos, each with its status, and a description under a todo
// that has one.
func TestFormatPlan_listsEachTodoWithItsStatusAndDescription(t *testing.T) {
	t.Parallel()

	got := formatPlan([]Todo{{Title: "next", Status: TodoStatusInProgress, Description: "go"}, {Title: "later", Status: TodoStatusPending}})

	if want := "Active plan (2 todos):\n1. [in_progress] next\n   Description: go\n2. [pending] later"; got != want {
		t.Fatalf("formatPlan = %q, want %q", got, want)
	}
}
