package tacklr

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/internal/builtins"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/skills"
)

// ask is the outcome of an ask_user call with args, answered by answer.
func ask(t *testing.T, args string, answer *session.Answer) CallOut {
	t.Helper()
	r := NewToolRunner(Turn{ID: "s"}, "", []*Tool{askUserTool(builtins.Load())})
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
		`{"question":" "}`:                      "ask_user: question is required",
		`{"question":"q","choices":["a"," a"]}`: `ask_user: choice "a" is empty or repeated`,
		`{"question":"q","choices":["a",""]}`:   `ask_user: choice "" is empty or repeated`,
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
// document or with no todos names what is wrong.
func TestCreatePlanChange_refusesAPlanItCannotInstall(t *testing.T) {
	t.Parallel()
	for want, tc := range map[string]struct {
		existing []Todo
		args     createTodosArgs
	}{
		"plan document text is required": {nil, createTodosArgs{Plan: "  ", Todos: []Todo{{Title: "a"}}}},
		"at least one todo":              {nil, createTodosArgs{Plan: "valid"}},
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

			_, _, _, _, err := editPlanChange(tc.args)(slices.Clone(tc.plan), "doc")

			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("edit = %v, want %q", err, want)
			}
		})
	}
}

// TestCompleteTodoChange_refusesATodoItCannotComplete: a completion of a
// title not in the plan, or of a completed todo, names what is wrong.
func TestCompleteTodoChange_refusesATodoItCannotComplete(t *testing.T) {
	t.Parallel()
	plan := []Todo{{Title: "A"}, {Title: "B", Status: TodoStatusCompleted}}
	for want, tc := range map[string]struct {
		plan  []Todo
		title string
	}{
		`todo "Z" not found`:            {plan, "Z"},
		`todo "B" is already completed`: {plan, "B"},
	} {
		t.Run(want, func(t *testing.T) {
			t.Parallel()

			_, _, _, _, err := completeTodoChange(completeTodoArgs{Title: tc.title})(slices.Clone(tc.plan), "doc")

			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("complete = %v, want %q", err, want)
			}
		})
	}
}

// called is the outcome of a call of tool with args, in process.
func called(t *testing.T, tool *Tool, args string) CallOut {
	t.Helper()
	r := NewToolRunner(Turn{ID: "s"}, "", []*Tool{tool})
	effects := Effects{Record: func(context.Context, Effect) error { return nil }}
	out, _, err := r.RunCall(t.Context(), State{}, nil, CallIn{Tool: message.ToolCall{ID: "c1", Name: tool.name, Arguments: args}}, effects, func(session.Event) {})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// TestBuiltins_aCallTheyCannotServeIsTheModelsToCorrect: a built-in's
// arguments that do not decode, run_command without a command, save
// without a title, and a hook outside an agent host's run name what is
// wrong.
func TestBuiltins_aCallTheyCannotServeIsTheModelsToCorrect(t *testing.T) {
	t.Parallel()
	d := builtins.Load()
	k := &Knowledge{Kinds: brain.KindCatalog{"note": {Kind: "note"}}, WriteKinds: []string{"note"}}
	for want, tc := range map[string]struct {
		tool *Tool
		args string
	}{
		"ask_user: the arguments do not fit the tool's schema":    {askUserTool(d), `{"question":3}`},
		"run_command: command is required":                        {runCommandTool(d), `{"command":" "}`},
		"run_command: invalid: sandbox.run is a hook of an agent": {runCommandTool(d), `{"command":"ls"}`},
		"save: title is required":                                 {saveTool(d, k), `{"kind":"note","title":" "}`},
	} {
		t.Run(want, func(t *testing.T) {
			t.Parallel()

			out := called(t, tc.tool, tc.args)

			if out.Result == nil || !strings.HasPrefix(out.Result.Content, want) {
				t.Fatalf("call = %+v, want %q", out.Result, want)
			}
		})
	}
}

// TestReadSkill_readsTheSkillsInstructions: read_skill is the
// instructions of the skill it names.
func TestReadSkill_readsTheSkillsInstructions(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "research"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "research", "SKILL.md"), []byte("---\nname: research\ndescription: Research carefully\n---\n\nVerify claims.\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	out := called(t, readSkillTool(builtins.Load(), skills.Dir{Root: root}), `{"name":"research"}`)

	if out.Result == nil || !strings.Contains(out.Result.Content, "Verify claims.") {
		t.Fatalf("read_skill = %+v, want the instructions", out.Result)
	}
}
