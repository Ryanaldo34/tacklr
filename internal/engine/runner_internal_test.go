package engine

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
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
	if slowErr != nil || waitsErr != nil || text(slow) != "slow: timed out after 1m0s. Retry with a smaller request, fewer URLs, or a narrower search" || text(waits) != "waits: context canceled" {
		t.Fatalf("results %q (%v) and %q (%v), want the timeout and the step's end named by their tool", text(slow), slowErr, text(waits), waitsErr)
	}
	if exp, ok := errors.AsType[*credential.Expired](expiredErr); !ok || !errors.Is(expiredErr, credential.ErrExpired) || exp.Credentials[0] != "drive" {
		t.Fatalf("expired = %v, want the expired credentials", expiredErr)
	}
}
