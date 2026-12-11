package engine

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
func answered(in callIn, ans session.Answer) callIn {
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

	got := text(ran(t, r, state{}, callIn{Tool: call("c1", "keep", "{}")}))

	if !strings.Contains(got, `state "fn"`) {
		t.Fatalf("keep = %q, want the value's key named", got)
	}
}

// TestCommit_aFailedCallChangesNothingButItsUsersAlwaysAnswer: a round
// commits each done call's writes, its deletes too, and queues its jobs;
// of a call that fails it commits only the always-answer its user gave,
// and queues none of its jobs.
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
	h := linked(t, agent{profile: modelSpec{Model: model, Window: 8192}, tools: []*tacklr.Tool{edit, doomed}}, turn{ID: "s"})
	st := prompt(t, h, state{Values: map[string]json.RawMessage{"old": json.RawMessage(`1`)}}, "go")
	edits, doom := callIn{Tool: call("e", "edit", "{}")}, answered(callIn{Tool: call("d", "doomed", "{}")}, session.Answer{Option: session.AllowAlways})

	// Act
	done, _, doneErr := ranOn(t.Context(), h, recording(t), st, edits, newStream(t).out)
	failed, _, err := ranOn(t.Context(), h, recording(t), st, doom, newStream(t).out)
	next, _ := commit(t, h, st, commitIn{Round: &round{
		Messages: []*message.Message{{Role: message.RoleAssistant, ToolCalls: []message.ToolCall{edits.Tool, doom.Tool}}},
		Calls:    []roundCall{{In: edits, Out: done}, {In: doom, Out: failed}},
	}})

	// Assert
	if err != nil || doneErr != nil || text(failed) != "doomed: broke" {
		t.Fatalf("failed call %q %v (%v); want it failed", text(failed), err, doneErr)
	}
	if queued := slices.Concat(done.Queued, failed.Queued); !slices.Equal(queued, []Job{{ID: "s/e/index", Name: "index"}}) {
		t.Fatalf("queued %+v; want only the done call's job", queued)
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
		runs.Go(func() { got[i] = text(ran(t, r, state{}, callIn{Tool: tc})) })
	}
	runs.Wait()

	if !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("results %q, want each call to see only its own write", got)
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
				interrupt(errInterrupted)
				<-ctx.Done()
				return "set", nil
			}})
			if before {
				interrupt(errInterrupted)
			}

			// Act
			out, _, err := ranOn(ctx, runner(t, set), recording(t), state{}, callIn{Tool: call("s1", "set", "{}")}, func(session.Event) {})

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

	out := ran(t, runner(t, twice), state{}, callIn{Tool: call("t1", "twice", "{}")})

	if got := text(out); !strings.Contains(got, "asked its user twice in one run") {
		t.Fatalf("result %q; want the call failed for its second ask", got)
	}
}
