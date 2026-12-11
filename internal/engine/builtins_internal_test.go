package engine

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr"

	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// ask is the outcome of an ask_user call with args, answered by answer.
func ask(t *testing.T, args string, answer *session.Answer) callOut {
	t.Helper()
	h := linkedHarness(t, tacklr.AgentHost{Agents: []tacklr.HostedAgent{{Name: "support", Default: true, Model: "main", BuiltinsDisabled: []string{"plan", "children"}}}}, linking{turn: turn{ID: "s"}})
	out, _, err := ranOn(t.Context(), h, recording(t), state{}, callIn{Tool: message.ToolCall{ID: "q1", Name: "ask_user", Arguments: args}, Answer: answer}, func(session.Event) {})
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

// TestPlanLock_writeToolsRunOnceThePlanExists: before the agent's plan,
// a tool with write access is locked and list_plan has nothing to list;
// after create_plan both run, and a second create_plan is the model's to
// correct.
func TestPlanLock_writeToolsRunOnceThePlanExists(t *testing.T) {
	t.Parallel()
	// Arrange
	mutate := tacklr.NewTool(tacklr.ToolConfig{Name: "mutate", Access: tacklr.ToolWriteAccess, Handler: func(context.Context) (string, error) { return "mutated", nil }})
	r := linkedHarness(t, tacklr.AgentHost{Tools: []*tacklr.Tool{mutate}, Agents: []tacklr.HostedAgent{{Name: "support", Default: true, Model: "main", Tools: []string{"mutate"}, BuiltinsDisabled: []string{"ask", "children"}}}}, linking{turn: turn{ID: "s"}})
	results := map[string]string{}
	st := state{}
	run := func(id, tool, args string) {
		in := tc(id, tool, args)
		out, _, content, err := runIn(t, r, st, in, recording(t))
		if err != nil {
			t.Fatal(err)
		}
		results[id], st = content, committed(t, r, st, in, out)
	}

	// Act
	run("w0", "mutate", "{}")
	run("l0", "list_plan", "{}")
	run("p1", "create_plan", `{"plan":"doc","todos":[{"title":"a"}]}`)
	run("w1", "mutate", "{}")
	run("l1", "list_plan", "{}")
	run("p2", "create_plan", `{"plan":"doc","todos":[{"title":"b"}]}`)

	// Assert
	if !strings.Contains(results["w0"], "write tools are locked until create_plan") || !strings.Contains(results["l0"], "no plan exists") {
		t.Fatalf("before a plan = %q, %q; want the lock and nothing to list", results["w0"], results["l0"])
	}
	if results["w1"] != "mutated" || !strings.HasPrefix(results["l1"], "Active plan (1 todos):") || !strings.Contains(results["p2"], "active plan already exists") {
		t.Fatalf("after the plan: %q, list %q, again %q; want write tools unlocked, the plan listed and a second plan refused", results["w1"], results["l1"], results["p2"])
	}
}
