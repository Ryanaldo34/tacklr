package tacklr_test

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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

// TestCommit_aFailedCallChangesNothingButItsUsersAlwaysAnswer: a round
// commits each done call's writes, its deletes too, and runs its jobs; of
// a call that fails it commits only the always-answer its user gave, and
// none of its jobs run.
func TestCommit_aFailedCallChangesNothingButItsUsersAlwaysAnswer(t *testing.T) {
	t.Parallel()
	// Arrange
	edit := tacklr.NewTool(tacklr.ToolConfig{Name: "edit", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		cc.StateDelete("old")
		if _, err := cc.Queue("index", func(context.Context, *tacklr.JobContext) (string, error) { return "", nil }); err != nil {
			return "", err
		}
		return "edited", cc.StateSet("new", 1)
	}})
	doomed := tacklr.NewTool(tacklr.ToolConfig{Name: "doomed", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		if err := cc.StateSet("lost", 1); err != nil {
			return "", err
		}
		if _, err := cc.Queue("job", func(context.Context, *tacklr.JobContext) (string, error) { return "", nil }); err != nil {
			return "", err
		}
		return "", errors.New("broke")
	}})
	model, _ := scripted(t)
	h := harness(t, agent{profile: tacklr.Profile{Model: model, Window: 8192}, tools: []*tacklr.Tool{edit, doomed}}, tacklr.Turn{ID: "s"})
	st := prompt(t, h, tacklr.State{Values: map[string]json.RawMessage{"old": json.RawMessage(`1`)}}, "go")
	edits, doom := tacklr.CallIn{Tool: call("e", "edit", "{}")}, answered(tacklr.CallIn{Tool: call("d", "doomed", "{}")}, session.Answer{Option: session.AllowAlways})

	// Act
	done, doneLogged, doneErr := h.RunCall(t.Context(), st, nil, edits, (&effectLog{}).effects(), newStream(t).out)
	failed, failedLogged, err := h.RunCall(t.Context(), st, nil, doom, (&effectLog{}).effects(), newStream(t).out)
	doneRuns, failedRuns := doneLogged(true), failedLogged(true)
	next, _ := commit(t, h, st, tacklr.CommitIn{Round: &tacklr.Round{
		Messages: []*message.Message{{Role: message.RoleAssistant, ToolCalls: []message.ToolCall{edits.Tool, doom.Tool}}},
		Calls:    []tacklr.Call{{In: edits, Out: done}, {In: doom, Out: failed}},
	}})

	// Assert
	if err != nil || doneErr != nil || text(failed) != "doomed: broke" {
		t.Fatalf("failed call %q %v (%v); want it failed", text(failed), err, doneErr)
	}
	queued, runs := slices.Concat(done.Queued, failed.Queued), slices.Concat(slices.Collect(maps.Keys(doneRuns)), slices.Collect(maps.Keys(failedRuns)))
	if !slices.Equal(queued, []tacklr.Job{{ID: "s/e/index", Name: "index"}}) || !slices.Equal(runs, []string{"s/e/index"}) {
		t.Fatalf("queued %+v with runs %v; want only the done call's job", queued, runs)
	}
	if !maps.EqualFunc(next.Values, map[string]json.RawMessage{"new": json.RawMessage(`1`)}, slices.Equal) || !maps.Equal(next.Permissions, map[string]session.PermissionOption{"doomed": session.AllowAlways}) {
		t.Fatalf("state %s, permissions %v; want the done call's writes and the user's answer", next.Values, next.Permissions)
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

// TestRound_anAskIsAnsweredOnceItsUserAnswered: the ask of a call is
// answered once the user's answer is on it, and not before.
func TestRound_anAskIsAnsweredOnceItsUserAnswered(t *testing.T) {
	t.Parallel()
	// Arrange
	r := &tacklr.Round{Calls: []tacklr.Call{
		{In: tacklr.CallIn{Tool: call("q", "ask_user", "{}")}, Out: tacklr.CallOut{Ask: &session.Ask{CallID: "q", Question: &session.QuestionAsk{Text: "?", Choices: []string{"a"}}}}},
		{In: tacklr.CallIn{Tool: call("p", "gate", "{}")}, Out: tacklr.CallOut{Ask: &session.Ask{CallID: "p", Permission: &session.PermissionAsk{Tool: "gate"}}}},
	}}

	// Act
	err := r.Answer("q", session.Answer{Choice: new(0)})

	// Assert
	var none *tacklr.Round
	got := []bool{r.Answered("q"), r.Answered("p"), r.Answered(""), none.Answered("q")}
	if err != nil || !slices.Equal(got, []bool{true, false, false, false}) {
		t.Fatalf("answered q, p, no call, no round = %v (%v); want only q", got, err)
	}
}

// TestRunCall_aCallTheUserInterruptedFailsInterruptedAndKeepsNoWrites: a
// call whose context the user interrupts as it runs, or before it ran,
// fails with the interrupted result the model sees, its state writes
// dropped; one interrupted before it ran does not run.
func TestRunCall_aCallTheUserInterruptedFailsInterruptedAndKeepsNoWrites(t *testing.T) {
	t.Parallel()
	for name, before := range map[string]bool{"as it runs": false, "before it ran": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			ctx, interrupt := context.WithCancelCause(t.Context())
			var runs atomic.Int32
			set := tacklr.NewTool(tacklr.ToolConfig{Name: "set", Handler: func(ctx context.Context, cc *tacklr.CallContext) (string, error) {
				runs.Add(1)
				if err := cc.StateSet("k", "v"); err != nil {
					return "", err
				}
				interrupt(tacklr.ErrInterrupted)
				<-ctx.Done()
				return "set", nil
			}})
			if before {
				interrupt(tacklr.ErrInterrupted)
			}

			// Act
			out, _, err := runner(t, set).RunCall(ctx, tacklr.State{}, nil, tacklr.CallIn{Tool: call("s1", "set", "{}")}, (&effectLog{}).effects(), func(session.Event) {})

			// Assert
			if err != nil || text(out) != "set: interrupted by the user" || len(out.Writes.State) != 0 || runs.Load() != map[bool]int32{false: 1, true: 0}[before] {
				t.Fatalf("outcome %+v %v after %d runs; want the call interrupted with no writes", out, err, runs.Load())
			}
		})
	}
}

// TestCallContext_aSecondAskInOneRunFailsTheCall: a call asks its user at
// most once per run; a second ask fails it, whatever the tool returns.
func TestCallContext_aSecondAskInOneRunFailsTheCall(t *testing.T) {
	t.Parallel()
	twice := tacklr.NewTool(tacklr.ToolConfig{Name: "twice", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		_, _ = cc.Ask(session.QuestionAsk{Text: "First?"})
		_, _ = cc.Ask(session.QuestionAsk{Text: "Second?"})
		return "", tacklr.ErrAsking
	}})

	out := run(t, runner(t, twice), tacklr.State{}, tacklr.CallIn{Tool: call("t1", "twice", "{}")})

	if got := text(out); !strings.Contains(got, "asked its user twice in one run") {
		t.Fatalf("result %q; want the call failed for its second ask", got)
	}
}
