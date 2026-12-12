package engine

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// answered is in with the user's answer to its ask.
func answered(in callIn, ans session.Answer) callIn {
	in.Answer = &ans
	return in
}

// asks sends each hook request on c, in order, and is the error of the
// first the engine refused.
func asks(c registrytest.Call, reqs ...hookReq) error {
	for _, r := range reqs {
		if _, err := c.Ask("", r.typ, r.body, new(json.RawMessage)); err != nil {
			return err
		}
	}
	return nil
}

// hookReq is one hook request of a call.
type hookReq struct {
	typ  string
	body any
}

// TestCommit_aFailedCallChangesNothingButItsUsersAlwaysAnswer: a round
// commits each done call's writes, its deletes too, and queues its jobs;
// of a call that fails it commits only the always-answer its user gave,
// and queues none of its jobs.
func TestCommit_aFailedCallChangesNothingButItsUsersAlwaysAnswer(t *testing.T) {
	t.Parallel()
	// Arrange
	h := linked(t, agent{host: registrytest.Tools{Tools: map[string]func(registrytest.Call){
		"edit": func(c registrytest.Call) {
			_ = asks(c, hookReq{agenthost.TypeStateDelete, agenthost.Key{Key: "old"}}, hookReq{agenthost.TypeJobQueue, agenthost.Key{Key: "index"}},
				hookReq{agenthost.TypeStateSet, agenthost.StateSet{Key: "new", Value: json.RawMessage(`1`)}})
			_, _ = c.End(agenthost.End{Output: "edited"})
		},
		"doomed": func(c registrytest.Call) {
			_ = asks(c, hookReq{agenthost.TypeStateSet, agenthost.StateSet{Key: "lost", Value: json.RawMessage(`1`)}}, hookReq{agenthost.TypeJobQueue, agenthost.Key{Key: "job"}})
			_, _ = c.End(agenthost.End{Error: &agenthost.Error{Kind: "failed", Text: "broke"}})
		},
	}}}, turn{ID: "s"})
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
	// Arrange
	var both sync.WaitGroup
	both.Add(2)
	r := runner(t, map[string]func(registrytest.Call){"set": func(c registrytest.Call) {
		var args struct {
			Value string `json:"value"`
		}
		_ = json.Unmarshal([]byte(c.Call.Arguments), &args)
		raw, _ := json.Marshal(args.Value)
		_ = asks(c, hookReq{agenthost.TypeStateSet, agenthost.StateSet{Key: "k", Value: raw}})
		both.Done()
		both.Wait()
		var seen agenthost.Value
		_, _ = c.Ask("", agenthost.TypeStateGet, agenthost.Key{Key: "k"}, &seen)
		var v string
		_ = json.Unmarshal(seen.Value, &v)
		_, _ = c.End(agenthost.End{Output: v})
	}})
	calls := []message.ToolCall{call("a", "set", `{"value":"a"}`), call("b", "set", `{"value":"b"}`)}

	// Act
	got := make([]string, len(calls))
	var runs sync.WaitGroup
	for i, tc := range calls {
		runs.Go(func() { got[i] = text(ran(t, r, state{}, callIn{Tool: tc})) })
	}
	runs.Wait()

	// Assert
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
			r := runner(t, map[string]func(registrytest.Call){"set": func(c registrytest.Call) {
				runs.Add(1)
				_ = asks(c, hookReq{agenthost.TypeStateSet, agenthost.StateSet{Key: "k", Value: json.RawMessage(`"v"`)}})
				interrupt(errInterrupted)
				for {
					if _, err := c.Recv(); err != nil {
						return
					}
				}
			}})
			if before {
				interrupt(errInterrupted)
			}

			// Act
			out, _, err := ranOn(ctx, r, recording(t), state{}, callIn{Tool: call("s1", "set", "{}")}, func(session.Event) {})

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
	// Arrange
	r := runner(t, map[string]func(registrytest.Call){"twice": func(c registrytest.Call) {
		_ = asks(c, hookReq{agenthost.TypeAsk, agenthost.Question{Text: "First?"}}, hookReq{agenthost.TypeAsk, agenthost.Question{Text: "Second?"}})
		_, _ = c.End(agenthost.End{})
	}})

	// Act
	out := ran(t, r, state{}, callIn{Tool: call("t1", "twice", "{}")})

	// Assert
	if got := text(out); !strings.Contains(got, "asked its user twice in one run") {
		t.Fatalf("result %q; want the call failed for its second ask", got)
	}
}
