package tacklr_test

import (
	"context"
	"errors"
	"reflect"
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

// run is one run of in on h; a failed run fails the test.
func run(t *testing.T, h *harness, in tacklr.CallIn) tacklr.CallOut {
	t.Helper()
	out, err := h.RunCall(t.Context(), in, newStream(t).out)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// TestCallContext_aStateValueJSONCannotHoldIsTheToolsError: a state value
// that JSON cannot hold fails the tool, naming the key.
func TestCallContext_aStateValueJSONCannotHoldIsTheToolsError(t *testing.T) {
	t.Parallel()
	keep := tacklr.NewTool(tacklr.ToolConfig{Name: "keep", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		return "kept", cc.StateSet("fn", func() {})
	}})
	model, _ := scripted(t)
	h := newHarness(t, "unkept", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{keep}})

	got := result(t, h, call("c1", "keep", "{}"))

	if !strings.Contains(got, `state "fn"`) {
		t.Fatalf("keep = %q, want the value's key named", got)
	}
}

// TestRunCall_callsOfOneReplyRunAtOnceOnOneHarness: two calls of one reply
// run at the same time on one harness; each sees only its own state writes,
// and both land at commit in call order.
func TestRunCall_callsOfOneReplyRunAtOnceOnOneHarness(t *testing.T) {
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
	model, _ := scripted(t)
	h := newHarness(t, "at-once", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{set}})
	prompt(t, h, "go")
	out := newStream(t).out
	r := round(call("a", "set", `{"value":"a"}`), call("b", "set", `{"value":"b"}`))

	var runs sync.WaitGroup
	errs := make([]error, len(r.Calls))
	for i := range r.Calls {
		runs.Go(func() { r.Calls[i].Out, errs[i] = h.RunCall(t.Context(), r.Calls[i].In, out) })
	}
	runs.Wait()
	commitErr := h.Commit(t.Context(), tacklr.CommitIn{Round: r}, out)

	if err := errors.Join(errs[0], errs[1], commitErr); err != nil {
		t.Fatal(err)
	}
	window, k := h.st.Window, values(t, h)["k"]
	if got := contents(window[len(window)-2:]); !slices.Equal(got, []string{"a", "b"}) || k != "b" {
		t.Fatalf("results %q, committed k = %v; want each call to see only its own write, applied in call order", got, k)
	}
}

// asked is a harness and the input of an ask_user call with args.
func asked(t *testing.T, args string) (*harness, tacklr.CallIn) {
	t.Helper()
	model, _ := scripted(t)
	return newHarness(t, "ask", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192}), tacklr.CallIn{Tool: call("q1", "ask_user", args)}
}

// TestAskUser_parksTheCallOnTheQuestion: ask_user parks its call on the
// question, trimmed, with its choices, by the call's id.
func TestAskUser_parksTheCallOnTheQuestion(t *testing.T) {
	t.Parallel()
	h, in := asked(t, `{"question":" Which approach? ","choices":["Fast"," Careful "]}`)

	parked := run(t, h, in)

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
		`{"question":" "}`:                        "question is required",
		`{"question":"q","choices":["a"," a"]}`:   `choice "a" is empty or repeated`,
		`{"question":"q","choices":["a",""]}`:     `choice "" is empty or repeated`,
		`{"question":"q","choices":"not a list"}`: "do not fit the tool's schema",
	} {
		t.Run(want, func(t *testing.T) {
			t.Parallel()
			h, in := asked(t, args)

			out := run(t, h, in)

			if !strings.Contains(out.Text(), want) {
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
			h, in := asked(t, `{"question":"Which?","choices":["Fast","Careful"]}`)

			chosen := run(t, h, answered(in, ans))

			if chosen.Text() != want {
				t.Fatalf("answered = %q, want %q", chosen.Text(), want)
			}
		})
	}
}

// TestRound_anAnswerMustAnswerAnOpenAsk: an answer is the open ask's of its
// call: one to no call that asks, of the other kind of ask, with neither a
// choice nor text, a choice out of range, or no permission option is
// ErrInvalid.
func TestRound_anAnswerMustAnswerAnOpenAsk(t *testing.T) {
	t.Parallel()
	r := round(call("q", "ask_user", "{}"), call("p", "gate", "{}"), call("d", "gate", "{}"))
	r.Calls[0].Out.Ask = &session.Ask{CallID: "q", Question: &session.QuestionAsk{Text: "?", Choices: []string{"a"}}}
	r.Calls[1].Out.Ask = &session.Ask{CallID: "p", Permission: &session.PermissionAsk{Tool: "gate"}}
	r.Calls[2].Out.Result = &message.Message{Content: "done"}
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
