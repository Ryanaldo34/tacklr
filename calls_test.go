package tacklr_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// answered is in with the user's answer to its ask.
func answered(in tacklr.CallIn, ans session.Answer) tacklr.CallIn {
	in.Answer = &ans
	return in
}

// TestCallContext_aStateValueJSONCannotHoldIsTheToolsError: a state value
// that JSON cannot hold fails the tool, naming the key.
func TestCallContext_aStateValueJSONCannotHoldIsTheToolsError(t *testing.T) {
	t.Parallel()
	keep := tacklr.NewTool(tacklr.ToolConfig{Name: "keep", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		return "kept", cc.StateSet("fn", func() {})
	}})
	r := runner(t, keep)

	got := text(run(t, r, tacklr.State{}, tacklr.CallIn{Tool: call("c1", "keep", "{}")}))

	if !strings.Contains(got, `state "fn"`) {
		t.Fatalf("keep = %q, want the value's key named", got)
	}
}

// TestRunCall_callsOfOneReplyRunAtOnceOnOneRunner: two calls of one
// reply run at the same time on one runner, and each sees only its own
// state writes.
func TestRunCall_callsOfOneReplyRunAtOnceOnOneRunner(t *testing.T) {
	t.Parallel()
	var both sync.WaitGroup
	both.Add(2)
	set := tacklr.NewTool(tacklr.ToolConfig{Name: "set", Handler: func(_ context.Context, args struct {
		Value string `json:"value"`
	}, cc *tacklr.CallContext) (string, error) {
		if err := cc.StateSet("k", args.Value); err != nil {
			return "", err
		}
		both.Done()
		both.Wait()
		seen, _ := cc.StateGet("k")
		return seen.(string), nil
	}})
	r := runner(t, set)
	calls := []message.ToolCall{call("a", "set", `{"value":"a"}`), call("b", "set", `{"value":"b"}`)}

	got := make([]string, len(calls))
	var runs sync.WaitGroup
	for i, tc := range calls {
		runs.Go(func() { got[i] = text(run(t, r, tacklr.State{}, tacklr.CallIn{Tool: tc})) })
	}
	runs.Wait()

	if !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("results %q, want each call to see only its own write", got)
	}
}

// TestRound_anAnswerMustAnswerAnOpenAsk: an answer is the open ask's of its
// call: one to no call that asks, of the other kind of ask, with neither a
// choice nor text, a choice out of range, or no permission option is
// ErrInvalid.
func TestRound_anAnswerMustAnswerAnOpenAsk(t *testing.T) {
	t.Parallel()
	r := &tacklr.Round{Calls: []tacklr.Call{
		{In: tacklr.CallIn{Tool: call("q", "ask_user", "{}")}, Out: tacklr.CallOut{Ask: &session.Ask{CallID: "q", Question: &session.QuestionAsk{Text: "?", Choices: []string{"a"}}}}},
		{In: tacklr.CallIn{Tool: call("p", "gate", "{}")}, Out: tacklr.CallOut{Ask: &session.Ask{CallID: "p", Permission: &session.PermissionAsk{Tool: "gate"}}}},
		{In: tacklr.CallIn{Tool: call("d", "gate", "{}")}, Out: tacklr.CallOut{Result: &message.Message{Content: "done"}}},
	}}
	var none *tacklr.Round
	for name, c := range map[string]struct {
		r   *tacklr.Round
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

		if !errors.Is(err, tacklr.ErrInvalid) {
			t.Errorf("%s: %v, want ErrInvalid", name, err)
		}
	}
	question, qErr := r.Asked("q", session.Answer{Choice: new(0)})
	permission, pErr := r.Asked("p", session.Answer{Option: session.RejectOnce, Text: "no"})
	if question != 0 || permission != 1 || errors.Join(qErr, pErr) != nil {
		t.Fatalf("answers = %d, %d (%v, %v); want each call's index", question, permission, qErr, pErr)
	}
}
