package engine

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// ends is a tool of the agent host that ends its call with end.
func ends(end agenthost.End) func(registrytest.Call) {
	return func(c registrytest.Call) { _, _ = c.End(end) }
}

// hangs is a tool of the agent host that calls running once it runs, and
// runs until the engine ends its stream.
func hangs(running func()) func(registrytest.Call) {
	return func(c registrytest.Call) {
		running()
		for {
			if _, err := c.Recv(); err != nil {
				return
			}
		}
	}
}

// TestRunCall_aToolsOutcomeIsItsCallsResult: a tool's output, its
// failure, a tool that is not registered, a call past its tool's timeout
// and a call whose step ended are each the call's result, named by the
// call's tool; a tool that ended with the user's credentials expired
// fails its run with them, and has no outcome. A tool's progress updates
// name the call.
func TestRunCall_aToolsOutcomeIsItsCallsResult(t *testing.T) {
	t.Parallel()
	timedOut, timeOut := context.WithCancelCause(t.Context())
	stepEnded, endStep := context.WithCancel(t.Context())
	m := registrytest.Manifest("text", "boom", "expired", "progress", "slow", "waits")
	m.Tools[4].TimeoutMS = 60_000
	r := linked(t, agent{manifest: m, host: registrytest.Tools{Tools: map[string]func(registrytest.Call){
		"text":    ends(agenthost.End{Output: "hello"}),
		"boom":    ends(agenthost.End{Error: &agenthost.Error{Kind: "failed", Text: "the search provider failed"}}),
		"expired": ends(agenthost.End{Error: &agenthost.Error{Kind: "auth_expired", Text: "read report.txt", Expired: []string{"drive"}}}),
		"progress": func(c registrytest.Call) {
			_ = c.Notify("", agenthost.TypeUpdate, agenthost.Update{Message: "half way"})
			_, _ = c.End(agenthost.End{Output: "done"})
		},
		"slow":  hangs(func() { timeOut(errTimedOut) }),
		"waits": hangs(endStep),
	}}}, turn{ID: "s"})
	updates := newStream(t)

	_, _, progressErr := ranOn(t.Context(), r, recording(t), state{}, callIn{Tool: call("p1", "progress", "{}")}, updates.out)
	output := ran(t, r, state{}, callIn{Tool: call("t1", "text", "{}")})
	failed := ran(t, r, state{}, callIn{Tool: call("b1", "boom", "{}")})
	missing := ran(t, r, state{}, callIn{Tool: message.ToolCall{ID: "x1", Name: "missing", Namespace: "ns"}})
	slow, _, slowErr := ranOn(timedOut, r, recording(t), state{}, callIn{Tool: call("s1", "slow", "{}")}, func(session.Event) {})
	waits, _, waitsErr := ranOn(stepEnded, r, recording(t), state{}, callIn{Tool: call("w1", "waits", "{}")}, func(session.Event) {})
	_, _, expiredErr := ranOn(t.Context(), r, recording(t), state{}, callIn{Tool: call("e1", "expired", "{}")}, func(session.Event) {})

	if evs := updates.events(); progressErr != nil || len(evs) != 2 || evs[0].Type != session.EventToolUpdate || evs[0].Content != "half way" || evs[0].MessageID != "p1" ||
		evs[1].Type != session.EventToolResult || evs[1].Content != "done" || evs[1].ToolCalls[0].Failed {
		t.Fatalf("events = %+v (%v), want the update named by the call, then the result", evs, progressErr)
	}
	if text(output) != "hello" || text(failed) != "boom: the search provider failed" || !strings.HasPrefix(text(missing), "ns__missing: not found. That is not a registered tool") {
		t.Fatalf("results %q, %q and %q, want the output, and the failure and the unknown tool named by their tool", text(output), text(failed), text(missing))
	}
	if slowErr != nil || waitsErr != nil || text(slow) != "slow: timed out after 1m0s. Retry with a smaller request" || text(waits) != "waits: context canceled" {
		t.Fatalf("results %q (%v) and %q (%v), want the timeout and the step's end named by their tool", text(slow), slowErr, text(waits), waitsErr)
	}
	if exp, ok := errors.AsType[*fault.Expired](expiredErr); !ok || !errors.Is(expiredErr, fault.ErrAuthExpired) || exp.Credentials[0] != "drive" {
		t.Fatalf("expired = %v, want the expired credentials", expiredErr)
	}
}

// TestRunCall_aCallWhoseStreamIsResetRunsAgainWithItsRecords: a call
// whose agent host stream is reset fails lost, with no outcome; its next
// run, on a new stream, gets the record of the side effect it ran.
func TestRunCall_aCallWhoseStreamIsResetRunsAgainWithItsRecords(t *testing.T) {
	t.Parallel()
	// Arrange
	var runs, prepared atomic.Int32
	r := runner(t, map[string]func(registrytest.Call){"build": func(c registrytest.Call) {
		if start, _ := effectBegin(c, "", "prepare", agenthost.Retry{}); start.Go != nil {
			prepared.Add(1)
			_ = effectEnded(c, "", "prepare", "prepared")
		}
		if runs.Add(1) == 1 {
			c.Reset()
			return
		}
		_, _ = c.End(agenthost.End{Output: "built"})
	}})
	s := recording(t)
	in := callIn{Tool: call("b1", "build", "{}")}

	// Act
	lost, _, lostErr := ranOn(t.Context(), r, s, state{}, in, func(session.Event) {})
	again, _, err := ranOn(t.Context(), r, s, state{}, in, func(session.Event) {})

	// Assert
	if !errors.Is(lostErr, registry.ErrLost) || lost.Result != nil {
		t.Fatalf("the reset call %+v %v; want it lost, with no outcome", lost, lostErr)
	}
	if err != nil || text(again) != "built" || prepared.Load() != 1 {
		t.Fatalf("again %q %v after %d prepares; want it built from the side effect's record", text(again), err, prepared.Load())
	}
}

// runner is the harness of session "s" whose agent host runs tools, by
// name, and which runs no step.
func runner(t *testing.T, tools map[string]func(registrytest.Call)) *harness {
	t.Helper()
	return linked(t, agent{host: registrytest.Tools{Tools: tools}}, turn{ID: "s"})
}

// recording is session s, on a memory ledger, which logs and keeps the
// records of its calls' and jobs' side effects.
func recording(t *testing.T) *sess {
	t.Helper()
	L := memory.New()
	if _, err := L.Append(t.Context(), ledger.Write{ID: "s", Create: &ledger.Session{Root: "s"}}); err != nil {
		t.Fatal(err)
	}
	return &sess{e: &Engine{cfg: Config{Ledger: L}, ctx: t.Context()}, id: "s", records: effectRecords{}}
}

// ranOn runs the call in on h with st, in ctx, on session s, which keeps
// the records of its side effects, and is its outcome and its agent host
// stream.
func ranOn(ctx context.Context, h *harness, s *sess, st state, in callIn, emit func(session.Event)) (callOut, *callStream, error) {
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	return h.runCall(ctx, s, stop, st, nil, in, emit)
}

// ran runs the call in on h with st, no bindings and a session of its
// own, and is its outcome.
func ran(t *testing.T, h *harness, st state, in callIn) callOut {
	t.Helper()
	out, _, err := ranOn(t.Context(), h, recording(t), st, in, func(session.Event) {})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// result is the result text of one run of tc by h on st.
func result(t *testing.T, h *harness, st state, tc message.ToolCall) string {
	t.Helper()
	return text(ran(t, h, st, callIn{Tool: tc}))
}

// text is the result text of a done call, else empty.
func text(out callOut) string {
	if out.Result == nil {
		return ""
	}
	return out.Result.Content
}

// TestPlanLock_writeToolsRunOnceThePlanExists: before the agent's plan,
// a tool with write access is locked; once a plan is committed it runs.
func TestPlanLock_writeToolsRunOnceThePlanExists(t *testing.T) {
	t.Parallel()
	// Arrange
	m := registrytest.Manifest("mutate")
	m.Tools[0].Access = []string{agenthost.AccessWrite}
	m.Agents[0].PlanLock = true
	r := linked(t, agent{manifest: m, host: registrytest.Tools{Tools: map[string]func(registrytest.Call){
		"mutate": func(c registrytest.Call) { _, _ = c.End(agenthost.End{Output: "mutated"}) },
	}}}, turn{ID: "s"})

	// Act
	locked := text(ran(t, r, state{}, tc("w0", "mutate", "{}")))
	unlocked := text(ran(t, r, state{Todos: []agenthost.Todo{{Title: "a", Status: agenthost.TodoInProgress}}}, tc("w1", "mutate", "{}")))

	// Assert
	if !strings.Contains(locked, "write tools wait until one is set") || unlocked != "mutated" {
		t.Fatalf("before a plan %q, after %q; want the lock, then the tool run", locked, unlocked)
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
