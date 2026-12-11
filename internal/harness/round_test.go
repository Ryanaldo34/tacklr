package harness_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/harness"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

func call(id, name, args string) message.ToolCall {
	return message.ToolCall{ID: id, Name: name, Arguments: args}
}

// TestRound_anAnswerMustAnswerAnOpenAsk: an answer is the open ask's of its
// call: one to no call that asks, of the other kind of ask, with neither a
// choice nor text, a choice out of range, or no permission option is
// ErrInvalid.
func TestRound_anAnswerMustAnswerAnOpenAsk(t *testing.T) {
	t.Parallel()
	r := &harness.Round{Calls: []harness.Call{
		{In: harness.CallIn{Tool: call("q", "ask_user", "{}")}, Out: harness.CallOut{Ask: &session.Ask{CallID: "q", Question: &session.QuestionAsk{Text: "?", Choices: []string{"a"}}}}},
		{In: harness.CallIn{Tool: call("p", "gate", "{}")}, Out: harness.CallOut{Ask: &session.Ask{CallID: "p", Permission: &session.PermissionAsk{Tool: "gate"}}}},
		{In: harness.CallIn{Tool: call("d", "gate", "{}")}, Out: harness.CallOut{Result: &message.Message{Content: "done"}}},
	}}
	var none *harness.Round
	for name, c := range map[string]struct {
		r   *harness.Round
		id  string
		ans session.Answer
	}{
		"no open round":            {none, "q", session.Answer{Text: "x"}},
		"a call that does not ask": {r, "d", session.Answer{Text: "x"}},
		"an option for a question": {r, "q", session.Answer{Option: session.AllowOnce}},
		"no choice and no text":    {r, "q", session.Answer{Text: " "}},
		"a choice out of range":    {r, "q", session.Answer{Choice: new(1)}},
		"no permission option":     {r, "p", session.Answer{Option: "maybe"}},
	} {
		_, err := c.r.Asked(c.id, c.ans)

		if !errors.Is(err, fault.ErrInvalid) {
			t.Errorf("%s: %v, want ErrInvalid", name, err)
		}
	}
	question, qErr := r.Asked("q", session.Answer{Choice: new(0)})
	permission, pErr := r.Asked("p", session.Answer{Option: session.RejectOnce, Text: "no"})
	if question != 0 || permission != 1 || errors.Join(qErr, pErr) != nil {
		t.Fatalf("answers = %d, %d (%v, %v); want each call's index", question, permission, qErr, pErr)
	}
}

// TestRound_anAskIsAnsweredOnceItsUserAnswered: the ask of a call is
// answered once the user's answer is on it, and not before.
func TestRound_anAskIsAnsweredOnceItsUserAnswered(t *testing.T) {
	t.Parallel()
	// Arrange
	r := &harness.Round{Calls: []harness.Call{
		{In: harness.CallIn{Tool: call("q", "ask_user", "{}")}, Out: harness.CallOut{Ask: &session.Ask{CallID: "q", Question: &session.QuestionAsk{Text: "?", Choices: []string{"a"}}}}},
		{In: harness.CallIn{Tool: call("p", "gate", "{}")}, Out: harness.CallOut{Ask: &session.Ask{CallID: "p", Permission: &session.PermissionAsk{Tool: "gate"}}}},
	}}

	// Act
	err := r.Answer("q", session.Answer{Choice: new(0)})

	// Assert
	var none *harness.Round
	got := []bool{r.Answered("q"), r.Answered("p"), r.Answered(""), none.Answered("q")}
	if err != nil || !slices.Equal(got, []bool{true, false, false, false}) {
		t.Fatalf("answered q, p, no call, no round = %v (%v); want only q", got, err)
	}
}

func userMsg(content string) *message.Message {
	return &message.Message{Role: message.RoleUser, Content: content}
}
